//! Root-authorized distribution of scoped release keys.
use super::*;
use std::time::{SystemTime, UNIX_EPOCH};

/// Provision independently of the recovered database. Keep these floors
/// outside the backup domain and advance them when retiring old snapshots.
#[derive(Clone, Copy, Debug)]
pub struct SchemaTrustRoot {
    pub public_key: [u8; 32],
    pub minimum_epoch: u64,
    pub minimum_revision: u64,
}

/// Each epoch has one decision. A null issuer is an explicit revocation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SchemaAuthorityGrant {
    pub application: String,
    pub runtime: String,
    pub tenant: String,
    pub scope: String,
    pub epoch: u64,
    pub issuer: Option<[u8; 32]>,
    pub minimum_revision: u64,
    pub valid_from_ms: u64,
    pub valid_until_ms: u64,
}

impl SchemaAuthorityGrant {
    pub fn signing_bytes(&self) -> Result<Vec<u8>, DurableError> {
        positive(self.epoch)?;
        positive(self.minimum_revision)?;
        positive(self.valid_from_ms)?;
        positive(self.valid_until_ms)?;
        if self.valid_until_ms <= self.valid_from_ms
            || self.issuer == Some([0; 32])
            || ![&self.application, &self.runtime, &self.tenant, &self.scope]
                .into_iter()
                .all(|s| valid(s))
        {
            return Err(DurableError::Conflict);
        }
        serde_json::to_vec(&("parrot.schema-authority.v1", self)).map_err(json_error)
    }

    fn check(&self, root: SchemaTrustRoot, signature: &[u8]) -> Result<(), DurableError> {
        positive(root.minimum_epoch)?;
        positive(root.minimum_revision)?;
        if root.public_key == [0; 32] || self.issuer == Some(root.public_key) {
            return Err(DurableError::Conflict);
        }
        UnparsedPublicKey::new(&ED25519, root.public_key)
            .verify(&self.signing_bytes()?, signature)
            .map_err(|_| DurableError::Conflict)?;
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| DurableError::Fenced)?
            .as_millis();
        if self.epoch < root.minimum_epoch
            || now < u128::from(self.valid_from_ms)
            || now >= u128::from(self.valid_until_ms)
        {
            return Err(DurableError::Fenced);
        }
        Ok(())
    }
}

impl PostgresSchemaDeployments<'_> {
    /// Publish the next signed decision under the same CAS as legacy key
    /// rotation. Never retry an uncertain commit without reading the head.
    pub async fn publish_grant(
        &self,
        root: SchemaTrustRoot,
        grant: &SchemaAuthorityGrant,
        signature: &[u8],
    ) -> Result<(), DurableError> {
        let n = self.db.namespace();
        if grant.application != n.application_id
            || grant.runtime != n.runtime_id
            || grant.tenant != n.tenant_id
            || grant.scope != self.scope
        {
            return Err(DurableError::Fenced);
        }
        grant.check(root, signature)?;
        let mut tx = self.begin().await?;
        self.change_authority(&mut tx, grant.epoch, grant.issuer)
            .await?;
        let result=sqlx::query("insert into orchestration_schema_grants as g
            (application_id,runtime_id,tenant_id,scope,epoch,minimum_revision,valid_from_ms,valid_until_ms,signature)
            values ($1,$2,$3,$4,$5,$6,$7,$8,$9)
            on conflict (application_id,runtime_id,tenant_id,scope) do update set
            epoch=excluded.epoch,minimum_revision=excluded.minimum_revision,
            valid_from_ms=excluded.valid_from_ms,valid_until_ms=excluded.valid_until_ms,signature=excluded.signature
            where g.epoch<excluded.epoch and g.minimum_revision<=excluded.minimum_revision")
            .bind(&grant.application).bind(&grant.runtime).bind(&grant.tenant).bind(&grant.scope)
            .bind(positive(grant.epoch)?).bind(positive(grant.minimum_revision)?)
            .bind(positive(grant.valid_from_ms)?).bind(positive(grant.valid_until_ms)?)
            .bind(signature).execute(&mut *tx).await.map_err(sql_error)?;
        if result.rows_affected() != 1 {
            return Err(DurableError::Conflict);
        }
        grant.check(root, signature)?;
        self.db
            .finish_write(tx, "schema-grant", self.scope, grant.epoch)
            .await
    }

    /// Read a verified head, including explicit revocation. A legacy key
    /// update without a matching signed decision cannot authorize a reader.
    pub async fn verified_grant(
        &self,
        root: SchemaTrustRoot,
    ) -> Result<SchemaAuthorityGrant, DurableError> {
        let mut conn = self.db.pool().acquire().await.map_err(sql_error)?;
        self.grant_in(root, &mut conn).await
    }

    pub(super) async fn grant_in(
        &self,
        root: SchemaTrustRoot,
        conn: &mut sqlx::PgConnection,
    ) -> Result<SchemaAuthorityGrant, DurableError> {
        let n = self.db.namespace();
        let row=sqlx::query("select a.epoch,a.public_key,g.minimum_revision,g.valid_from_ms,g.valid_until_ms,g.signature
            from orchestration_schema_authorities a join orchestration_schema_grants g
            using(application_id,runtime_id,tenant_id,scope,epoch)
            where application_id=$1 and runtime_id=$2 and tenant_id=$3 and scope=$4")
            .bind(&n.application_id).bind(&n.runtime_id).bind(&n.tenant_id).bind(self.scope)
            .fetch_optional(conn).await.map_err(sql_error)?.ok_or(DurableError::Fenced)?;
        let issuer: Option<&[u8]> = row.try_get("public_key").map_err(sql_error)?;
        let read = |field: &str| db_u64(row.try_get(field).map_err(sql_error)?, field);
        let grant = SchemaAuthorityGrant {
            application: n.application_id.clone(),
            runtime: n.runtime_id.clone(),
            tenant: n.tenant_id.clone(),
            scope: self.scope.into(),
            epoch: read("epoch")?,
            issuer: issuer
                .map(|v| v.try_into().map_err(|_| DurableError::Conflict))
                .transpose()?,
            minimum_revision: read("minimum_revision")?,
            valid_from_ms: read("valid_from_ms")?,
            valid_until_ms: read("valid_until_ms")?,
        };
        grant.check(root, row.try_get("signature").map_err(sql_error)?)?;
        Ok(grant)
    }

    /// Obtain a point-in-time release key for a publisher.
    pub async fn publisher_trust(
        &self,
        root: SchemaTrustRoot,
    ) -> Result<SchemaTrust, DurableError> {
        let grant = self.verified_grant(root).await?;
        Ok(SchemaTrust {
            epoch: grant.epoch,
            public_key: grant.issuer.ok_or(DurableError::Fenced)?,
            minimum_revision: root.minimum_revision.max(grant.minimum_revision),
        })
    }

    /// Recheck the signed decision before using a cached deployment.
    pub async fn require_authorized(
        &self,
        root: SchemaTrustRoot,
        release: &SchemaRelease,
    ) -> Result<(), DurableError> {
        let trust = self.publisher_trust(root).await?;
        self.require_current(trust, release).await?;
        let latest = self.publisher_trust(root).await?;
        if latest.epoch != trust.epoch
            || latest.public_key != trust.public_key
            || release.revision < latest.minimum_revision
        {
            return Err(DurableError::Fenced);
        }
        Ok(())
    }

    /// Verify the grant before compiling and again after rebuilding the registry.
    pub async fn restore_authorized(
        &self,
        root: SchemaTrustRoot,
        compile: impl FnMut(&SchemaDescriptor) -> Result<Arc<dyn SchemaValidator>, SchemaError>,
    ) -> Result<(SchemaRelease, SchemaRegistry), DurableError> {
        let trust = self.publisher_trust(root).await?;
        let (release, registry) = self.restore(trust, compile).await?;
        self.require_authorized(root, &release).await?;
        Ok((release, registry))
    }
}
