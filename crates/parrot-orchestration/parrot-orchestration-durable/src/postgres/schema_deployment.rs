//! Signed, tenant-scoped schema promotion. Authorities are provisioned by
//! administrators. Only the trusted deployment service may write snapshots.
//! Readers need SELECT on both tables and an independently provisioned floor.
use super::*;
use parrot_orchestration_core::{SchemaDescriptor, SchemaError, SchemaRegistry, SchemaValidator};
use ring::signature::{UnparsedPublicKey, ED25519};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
mod grant;
pub use grant::{SchemaAuthorityGrant, SchemaTrustRoot};

/// An offline issuer signs exactly the bytes produced by `signing_bytes`.
/// The snapshot digest includes the registry scope and schema revision.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SchemaRelease {
    pub application: String,
    pub runtime: String,
    pub tenant: String,
    pub scope: String,
    pub epoch: u64,
    pub revision: u64,
    pub digest: [u8; 32],
}

/// Trusted bootstrap configuration. Never infer this from the snapshot
/// transport or from the database being recovered.
#[derive(Clone, Copy, Debug)]
pub struct SchemaTrust {
    pub epoch: u64,
    pub public_key: [u8; 32],
    pub minimum_revision: u64,
}

fn positive(value: u64) -> Result<i64, DurableError> {
    if value == 0 {
        return Err(DurableError::Conflict);
    }
    i64::try_from(value).map_err(|_| DurableError::Conflict)
}

fn valid(name: &str) -> bool {
    !name.trim().is_empty() && name.len() <= 512 && !name.chars().any(char::is_control)
}

impl SchemaRelease {
    pub fn signing_bytes(&self) -> Result<Vec<u8>, DurableError> {
        positive(self.epoch)?;
        positive(self.revision)?;
        if ![&self.application, &self.runtime, &self.tenant, &self.scope]
            .into_iter()
            .all(|v| valid(v))
        {
            return Err(DurableError::Conflict);
        }
        serde_json::to_vec(&("parrot.schema-release.v1", self)).map_err(json_error)
    }

    fn rebuild(
        &self,
        trust: SchemaTrust,
        signature: &[u8],
        bytes: &[u8],
        compile: impl FnMut(&SchemaDescriptor) -> Result<Arc<dyn SchemaValidator>, SchemaError>,
    ) -> Result<SchemaRegistry, DurableError> {
        positive(trust.minimum_revision)?;
        if self.epoch != trust.epoch || self.revision < trust.minimum_revision {
            return Err(DurableError::Fenced);
        }
        UnparsedPublicKey::new(&ED25519, trust.public_key)
            .verify(&self.signing_bytes()?, signature)
            .map_err(|_| DurableError::Conflict)?;
        SchemaRegistry::restore_snapshot(bytes, self.digest, &self.scope, self.revision, compile)
            .map_err(|_| DurableError::Conflict)
    }
}

/// One registry shared by the runs of one application, runtime and tenant.
pub struct PostgresSchemaDeployments<'a> {
    db: &'a PostgresAtomicDurableStore,
    scope: &'a str,
}

impl<'a> PostgresSchemaDeployments<'a> {
    pub fn new(db: &'a PostgresAtomicDurableStore, scope: &'a str) -> Result<Self, DurableError> {
        let n = db.namespace();
        if ![&n.application_id, &n.runtime_id, &n.tenant_id, scope]
            .into_iter()
            .all(valid)
        {
            return Err(DurableError::Conflict);
        }
        Ok(Self { db, scope })
    }

    pub fn release(&self, epoch: u64, revision: u64, digest: [u8; 32]) -> SchemaRelease {
        let n = self.db.namespace();
        SchemaRelease {
            application: n.application_id.clone(),
            runtime: n.runtime_id.clone(),
            tenant: n.tenant_id.clone(),
            scope: self.scope.to_owned(),
            epoch,
            revision,
            digest,
        }
    }

    // Separate lock namespace. Both writers acquire this before reading either
    // head, including first installation when there is no row to lock.
    async fn begin(&self) -> Result<Transaction<'_, Postgres>, DurableError> {
        let n = self.db.namespace();
        let identity = serde_json::to_string(&(
            "parrot.schema-release.v1",
            &n.application_id,
            &n.runtime_id,
            &n.tenant_id,
            self.scope,
        ))
        .map_err(json_error)?;
        let mut tx = self.db.pool.begin().await.map_err(sql_error)?;
        sqlx::query("set transaction isolation level read committed")
            .execute(&mut *tx)
            .await
            .map_err(sql_error)?;
        sqlx::query("select pg_advisory_xact_lock(hashtextextended($1, 57))")
            .bind(identity)
            .execute(&mut *tx)
            .await
            .map_err(sql_error)?;
        Ok(tx)
    }

    /// Administrative CAS. None revokes approval immediately for new reads.
    /// Even reissuing the same public key requires a new signature.
    pub async fn revise_authority(
        &self,
        expected: u64,
        key: Option<[u8; 32]>,
    ) -> Result<u64, DurableError> {
        let next = expected.checked_add(1).ok_or(DurableError::Conflict)?;
        let mut tx = self.begin().await?;
        self.change_authority(&mut tx, next, key).await?;
        self.db
            .finish_write(tx, "schema-authority", self.scope, next)
            .await?;
        Ok(next)
    }

    async fn change_authority(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        next: u64,
        key: Option<[u8; 32]>,
    ) -> Result<(), DurableError> {
        let epoch = positive(next)?;
        let n = self.db.namespace();
        let sql = if next == 1 {
            "insert into orchestration_schema_authorities
             (application_id,runtime_id,tenant_id,scope,epoch,public_key)
             values ($1,$2,$3,$4,$5,$6) on conflict do nothing"
        } else {
            "update orchestration_schema_authorities set epoch=$5, public_key=$6
             where application_id=$1 and runtime_id=$2 and tenant_id=$3 and scope=$4 and epoch=$5-1"
        };
        let change = sqlx::query(sql)
            .bind(&n.application_id)
            .bind(&n.runtime_id)
            .bind(&n.tenant_id)
            .bind(self.scope)
            .bind(epoch)
            .bind(key.as_ref().map(|k| k.as_slice()))
            .execute(&mut **tx)
            .await
            .map_err(sql_error)?;
        if change.rows_affected() != 1 {
            return Err(DurableError::Conflict);
        }
        Ok(())
    }

    /// Read back the last administrative decision after a lost commit reply.
    pub async fn authority(&self) -> Result<Option<(u64, Option<[u8; 32]>)>, DurableError> {
        let n = self.db.namespace();
        let row: Option<(i64, Option<Vec<u8>>)> = sqlx::query_as(
            "select epoch, public_key from orchestration_schema_authorities
             where application_id=$1 and runtime_id=$2 and tenant_id=$3 and scope=$4",
        )
        .bind(&n.application_id)
        .bind(&n.runtime_id)
        .bind(&n.tenant_id)
        .bind(self.scope)
        .fetch_optional(self.db.pool())
        .await
        .map_err(sql_error)?;
        row.map(|(epoch, key)| {
            Ok((
                db_u64(epoch, "schema authority")?,
                key.map(|v| v.try_into().map_err(|_| DurableError::Conflict))
                    .transpose()?,
            ))
        })
        .transpose()
    }

    /// Verify and compile before taking the writer lock. Under the lock,
    /// recheck the live authority and preserve the highest accepted revision.
    pub async fn install(
        &self,
        trust: SchemaTrust,
        release: &SchemaRelease,
        signature: &[u8],
        snapshot: &[u8],
        compile: impl FnMut(&SchemaDescriptor) -> Result<Arc<dyn SchemaValidator>, SchemaError>,
    ) -> Result<(), DurableError> {
        if *release != self.release(release.epoch, release.revision, release.digest) {
            return Err(DurableError::Conflict);
        }
        if self.authority().await? != Some((trust.epoch, Some(trust.public_key))) {
            return Err(DurableError::Fenced);
        }
        release.rebuild(trust, signature, snapshot, compile)?;
        self.write_release(trust, release, signature, snapshot, None)
            .await
    }

    /// Validate the signed delegation before compiling, then recheck it
    /// under the administrative writer lock before committing the snapshot.
    pub async fn install_authorized(
        &self,
        root: SchemaTrustRoot,
        release: &SchemaRelease,
        signature: &[u8],
        snapshot: &[u8],
        compile: impl FnMut(&SchemaDescriptor) -> Result<Arc<dyn SchemaValidator>, SchemaError>,
    ) -> Result<(), DurableError> {
        if *release != self.release(release.epoch, release.revision, release.digest) {
            return Err(DurableError::Conflict);
        }
        let trust = self.publisher_trust(root).await?;
        release.rebuild(trust, signature, snapshot, compile)?;
        self.write_release(trust, release, signature, snapshot, Some(root))
            .await
    }

    async fn write_release(
        &self,
        trust: SchemaTrust,
        release: &SchemaRelease,
        signature: &[u8],
        snapshot: &[u8],
        root: Option<SchemaTrustRoot>,
    ) -> Result<(), DurableError> {
        let n = self.db.namespace();
        let mut tx = self.begin().await?;
        let allowed: bool = sqlx::query_scalar(
            "select exists(select from orchestration_schema_authorities
             where application_id=$1 and runtime_id=$2 and tenant_id=$3 and scope=$4
             and epoch=$5 and public_key=$6)",
        )
        .bind(&n.application_id)
        .bind(&n.runtime_id)
        .bind(&n.tenant_id)
        .bind(self.scope)
        .bind(positive(trust.epoch)?)
        .bind(trust.public_key.as_slice())
        .fetch_one(&mut *tx)
        .await
        .map_err(sql_error)?;
        if !allowed {
            return Err(DurableError::Fenced);
        }
        let write = sqlx::query(
            "insert into orchestration_schema_deployments as d
             (application_id,runtime_id,tenant_id,scope,epoch,revision,digest,signature,snapshot)
             values ($1,$2,$3,$4,$5,$6,$7,$8,$9)
             on conflict (application_id,runtime_id,tenant_id,scope) do update
             set epoch=excluded.epoch, revision=excluded.revision, digest=excluded.digest,
                 signature=excluded.signature, snapshot=excluded.snapshot
             where d.epoch<=excluded.epoch and (d.revision<excluded.revision
                 or (d.revision=excluded.revision and d.digest=excluded.digest))",
        )
        .bind(&n.application_id)
        .bind(&n.runtime_id)
        .bind(&n.tenant_id)
        .bind(self.scope)
        .bind(positive(release.epoch)?)
        .bind(positive(release.revision)?)
        .bind(release.digest.as_slice())
        .bind(signature)
        .bind(snapshot)
        .execute(&mut *tx)
        .await
        .map_err(sql_error)?;
        if write.rows_affected() != 1 {
            return Err(DurableError::Conflict);
        }
        if let Some(root) = root {
            let grant = self.grant_in(root, &mut tx).await?;
            if grant.epoch != trust.epoch
                || grant.issuer != Some(trust.public_key)
                || grant.minimum_revision > release.revision
            {
                return Err(DurableError::Fenced);
            }
        }
        let identity = serde_json::to_string(&(self.scope, release.epoch, release.digest))
            .map_err(json_error)?;
        self.db
            .finish_write(tx, "schema-install", &identity, release.revision)
            .await
    }

    /// Check again before admitting new work on a cached registry. This
    /// point-in-time check cannot revoke work already handed to a remote host.
    pub async fn require_current(
        &self,
        trust: SchemaTrust,
        release: &SchemaRelease,
    ) -> Result<(), DurableError> {
        positive(trust.minimum_revision)?;
        if *release != self.release(trust.epoch, release.revision, release.digest)
            || release.revision < trust.minimum_revision
        {
            return Err(DurableError::Fenced);
        }
        let n = self.db.namespace();
        let active: bool = sqlx::query_scalar(
            "select exists(select from orchestration_schema_deployments d
             join orchestration_schema_authorities a using(application_id,runtime_id,tenant_id,scope,epoch)
             where d.application_id=$1 and d.runtime_id=$2 and d.tenant_id=$3 and d.scope=$4
             and d.epoch=$5 and a.public_key=$6 and d.revision=$7 and d.digest=$8)")
            .bind(&n.application_id).bind(&n.runtime_id).bind(&n.tenant_id).bind(self.scope)
            .bind(positive(trust.epoch)?).bind(trust.public_key.as_slice())
            .bind(positive(release.revision)?).bind(release.digest.as_slice())
            .fetch_one(self.db.pool()).await.map_err(sql_error)?;
        if !active {
            return Err(DurableError::Fenced);
        }
        Ok(())
    }

    /// Rebuild from committed bytes with a trusted local compiler. Neither
    /// the transport nor the deployment database supplies an executable.
    pub async fn restore(
        &self,
        trust: SchemaTrust,
        compile: impl FnMut(&SchemaDescriptor) -> Result<Arc<dyn SchemaValidator>, SchemaError>,
    ) -> Result<(SchemaRelease, SchemaRegistry), DurableError> {
        let n = self.db.namespace();
        let row = sqlx::query(
            "select d.revision,d.digest,d.signature,d.snapshot from orchestration_schema_deployments d
             join orchestration_schema_authorities a using(application_id,runtime_id,tenant_id,scope,epoch)
             where d.application_id=$1 and d.runtime_id=$2 and d.tenant_id=$3 and d.scope=$4
             and d.epoch=$5 and a.public_key=$6 and d.revision >= $7")
            .bind(&n.application_id).bind(&n.runtime_id).bind(&n.tenant_id).bind(self.scope)
            .bind(positive(trust.epoch)?).bind(trust.public_key.as_slice())
            .bind(positive(trust.minimum_revision)?)
            .fetch_optional(self.db.pool()).await.map_err(sql_error)?.ok_or(DurableError::Fenced)?;
        let digest: &[u8] = row.try_get("digest").map_err(sql_error)?;
        let release = self.release(
            trust.epoch,
            db_u64(
                row.try_get("revision").map_err(sql_error)?,
                "schema revision",
            )?,
            digest.try_into().map_err(|_| DurableError::Conflict)?,
        );
        let registry = release.rebuild(
            trust,
            row.try_get("signature").map_err(sql_error)?,
            row.try_get("snapshot").map_err(sql_error)?,
            compile,
        )?;
        self.require_current(trust, &release).await?;
        Ok((release, registry))
    }
}
