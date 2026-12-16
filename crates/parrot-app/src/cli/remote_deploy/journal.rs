// SPDX-License-Identifier: AGPL-3.0-only
use super::Error;
use crate::orchestrator::file_state::{regular, Access, Owner};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::io::Write;
use std::sync::Arc;
use std::{collections::BTreeMap, fs::File, io::Read, path::PathBuf};

type Generations = BTreeMap<String, [u8; 16]>;
const MAX_BYTES: u64 = 8 * 1024 * 1024;

// Never let a second spelling of a decoded key replace an ownership receipt.
#[derive(Deserialize)]
#[serde(transparent, bound(deserialize = "V: Deserialize<'de>"))]
struct Entries<V>(#[serde(deserialize_with = "unique_map")] BTreeMap<String, V>);

pub(super) fn unique_map<'de, V: Deserialize<'de>, D: serde::Deserializer<'de>>(
    decoder: D,
) -> Result<BTreeMap<String, V>, D::Error> {
    struct Visitor<V>(std::marker::PhantomData<V>);
    impl<'de, V: Deserialize<'de>> serde::de::Visitor<'de> for Visitor<V> {
        type Value = BTreeMap<String, V>;
        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("unique deployment journal entries")
        }
        fn visit_map<A: serde::de::MapAccess<'de>>(
            self,
            mut input: A,
        ) -> Result<Self::Value, A::Error> {
            let mut entries = BTreeMap::new();
            while let Some(name) = input.next_key::<String>()? {
                let std::collections::btree_map::Entry::Vacant(entry) = entries.entry(name) else {
                    return Err(serde::de::Error::custom(
                        "duplicate deployment journal entry",
                    ));
                };
                entry.insert(input.next_value()?);
            }
            Ok(entries)
        }
    }
    decoder.deserialize_map(Visitor(std::marker::PhantomData))
}

fn generations<'de, D: serde::Deserializer<'de>>(
    decoder: D,
) -> Result<Option<Generations>, D::Error> {
    Ok(Option::<Entries<[u8; 16]>>::deserialize(decoder)?.map(|m| m.0))
}

fn sources<'de, D: serde::Deserializer<'de>>(decoder: D) -> Result<BTreeSet<String>, D::Error> {
    let mut result = BTreeSet::new();
    for name in Vec::<String>::deserialize(decoder)? {
        if !result.insert(name) {
            return Err(serde::de::Error::custom("duplicate activation source"));
        }
    }
    Ok(result)
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Record {
    plan: [u8; 32],
    attempt: [u8; 16],
    // Explicit null is a pending stage. A missing field is a damaged journal.
    #[serde(deserialize_with = "generations")]
    generations: Option<Generations>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    activation: Option<Decision>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    activation_sequence: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    retiring: Option<bool>,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Decision {
    id: [u8; 16],
    digest: [u8; 32],
    #[serde(deserialize_with = "sources")]
    sources: BTreeSet<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    routes: Option<Box<super::RouteIntent>>,
}

impl Record {
    fn validate(&self, components: &BTreeSet<String>) -> Result<(), Error> {
        let Some(generations) = &self.generations else {
            // Only a pending stage can create components on retry.
            if self.activation.is_some()
                || self.activation_sequence.is_some()
                || self.retiring == Some(true)
            {
                return Err(
                    "unconfirmed candidate cannot have activation or retirement state".into(),
                );
            }
            return Ok(());
        };
        if !generations.keys().eq(components.iter()) {
            return Err("candidate journal component set differs from manifest".into());
        }
        if self.activation_sequence == Some(0) {
            return Err("invalid activation sequence".into());
        }
        if let Some(decision) = &self.activation {
            if self.retiring == Some(true) {
                return Err("retiring candidate has a pending activation".into());
            }
            // Early file journals used a random UUID without a sequence.
            if let Some(sequence) = self.activation_sequence {
                if decision.id[..8] != sequence.to_be_bytes() {
                    return Err("activation sequence differs from pending decision".into());
                }
            }
            if !decision.sources.is_subset(components) {
                return Err("unknown activation source in candidate journal".into());
            }
        }
        Ok(())
    }
}

pub(super) struct Journal {
    record: Record,
    storage: Storage,
    requested_routes: Option<Box<super::RouteIntent>>,
}

enum Storage {
    File {
        directory: PathBuf,
        owner: Arc<Owner>,
    },
    Directory(Box<super::super::inbox_authority::ElectedRegister>),
}

impl Journal {
    pub fn open(
        directory: PathBuf,
        plan: [u8; 32],
        staging: bool,
        components: &BTreeSet<String>,
    ) -> Result<Self, Error> {
        let directory = directory.canonicalize()?;
        let lock = regular(&directory.join("stage.lock"), Access::Lock)?;
        let owner = Owner::acquire(lock).map_err(|e| format!("candidate journal lock: {e}"))?;
        let path = directory.join("stage.json");
        let record = match std::fs::symlink_metadata(&path) {
            Ok(_) => {
                let file = regular(&path, Access::Read)?;
                if file.metadata()?.len() > MAX_BYTES {
                    return Err("oversized candidate journal".into());
                }
                serde_json::from_reader(file.take(MAX_BYTES))?
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound && staging => Record {
                plan,
                attempt: *uuid::Uuid::new_v4().as_bytes(),
                generations: None,
                activation: None,
                activation_sequence: None,
                retiring: None,
            },
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                return Err("missing candidate journal".into());
            }
            Err(e) => return Err(e.into()),
        };
        if record.plan != plan {
            return Err("candidate journal belongs to a different deployment plan".into());
        }
        record.validate(components)?;
        if staging {
            Self::write_file(&directory, &record)?;
            File::open(
                directory
                    .parent()
                    .ok_or("journal requires a parent directory")?,
            )?
            .sync_all()?;
        }
        let journal = Self {
            record,
            storage: Storage::File {
                directory,
                owner: Arc::new(owner),
            },
            requested_routes: None,
        };
        if !staging {
            journal.confirmed_generations()?;
        }
        Ok(journal)
    }

    pub(super) async fn replicated(
        register: super::super::inbox_authority::ElectedRegister,
        bytes: Option<Vec<u8>>,
        plan: [u8; 32],
        manifest: &crate::AppManifest,
        command: &super::Command,
    ) -> Result<Self, Error> {
        let staging = matches!(command, super::Command::Stage);
        let record = match bytes {
            Some(data) => serde_json::from_slice::<Record>(&data)?,
            None if staging => Record {
                plan,
                attempt: *uuid::Uuid::new_v4().as_bytes(),
                generations: None,
                activation: None,
                activation_sequence: None,
                retiring: None,
            },
            None => return Err("missing candidate journal in Directory".into()),
        };
        if record.plan != plan {
            return Err("Directory journal belongs to a different deployment plan".into());
        }
        record.validate(&manifest.components.iter().map(|c| c.name.clone()).collect())?;
        if record.retiring == Some(true) && !matches!(command, super::Command::Retire) {
            return Err("Directory release is retiring".into());
        }
        let mut journal = Self {
            record,
            storage: Storage::Directory(Box::new(register)),
            requested_routes: None,
        };
        if staging {
            // Bound the largest future JSON record before creating any remote component.
            let generations = manifest
                .components
                .iter()
                .map(|c| (c.name.clone(), [255; 16]))
                .collect();
            let largest = Record {
                plan: [255; 32],
                attempt: [255; 16],
                generations: Some(generations),
                retiring: Some(true),
                activation_sequence: Some(u64::MAX),
                activation: Some(Decision {
                    id: [255; 16],
                    digest: [255; 32],
                    sources: manifest.components.iter().map(|c| c.name.clone()).collect(),
                    routes: None,
                }),
            };
            if serde_json::to_vec(&largest)?.len()
                > parrot_remote::roles::directory::ownership::MAX_VALUE_BYTES
            {
                return Err("release exceeds Directory journal capacity".into());
            }
            journal.persist().await?;
        } else {
            journal.confirmed_generations()?;
        }
        Ok(journal)
    }

    pub async fn begin_retirement(&mut self) -> Result<(), Error> {
        if self.has_pending_activation() {
            return Err("finish the pending activation before retiring this release".into());
        }
        if matches!(self.storage, Storage::Directory(_)) && self.record.retiring != Some(true) {
            self.record.retiring = Some(true);
            self.persist().await?;
        }
        Ok(())
    }

    pub fn attempt(&self) -> ([u8; 16], bool) {
        (self.record.attempt, self.record.generations.is_some())
    }

    pub fn confirmed_generations(&self) -> Result<&Generations, Error> {
        self.record
            .generations
            .as_ref()
            .ok_or_else(|| "candidate journal has not been confirmed".into())
    }

    pub fn has_pending_activation(&self) -> bool {
        self.record.activation.is_some()
    }

    pub(super) fn select_routes(
        &mut self,
        requested: Option<super::RouteIntent>,
        resume: bool,
    ) -> Result<Option<super::RouteIntent>, Error> {
        let pending = self.record.activation.as_ref();
        if resume {
            let decision = pending.ok_or("no pending activation to resume")?;
            return Ok(decision.routes.as_deref().cloned());
        }
        if let Some(stored) = pending.and_then(|decision| decision.routes.as_deref()) {
            if requested.as_ref() != Some(stored) {
                return Err(
                    "release routes differ from the pending activation; use --resume".into(),
                );
            }
        }
        if pending.is_none() && matches!(self.storage, Storage::Directory(_)) {
            self.requested_routes = requested.clone().map(Box::new);
        }
        Ok(requested)
    }

    pub async fn confirm(&mut self, actual: Generations) -> Result<(), Error> {
        if let Some(expected) = &self.record.generations {
            if expected != &actual {
                return Err("confirmed candidate generations have changed".into());
            }
            return Ok(());
        }
        self.record.generations = Some(actual);
        self.persist().await
    }

    pub async fn finish_activation(&mut self) -> Result<(), Error> {
        if self.record.activation.take().is_some() {
            self.persist().await?;
        }
        Ok(())
    }

    async fn persist(&mut self) -> Result<(), Error> {
        match &mut self.storage {
            Storage::Directory(register) => {
                register.save(serde_json::to_vec(&self.record)?).await?;
                Ok(())
            }
            Storage::File { directory, owner } => {
                let directory = directory.clone();
                let record = self.record.clone();
                // A queued write outlives its cancelled async caller. Keep the
                // same file lock through rename and directory sync.
                let lock = Arc::clone(owner);
                tokio::task::spawn_blocking(move || {
                    let _guard = lock;
                    Self::write_file(&directory, &record)
                })
                .await?
            }
        }
    }

    fn write_file(directory: &std::path::Path, record: &Record) -> Result<(), Error> {
        let mut file = tempfile::NamedTempFile::new_in(directory)?;
        serde_json::to_writer(&mut file, record)?;
        if file.as_file().metadata()?.len() > MAX_BYTES {
            return Err("oversized candidate journal".into());
        }
        file.as_file().sync_all()?;
        file.persist(directory.join("stage.json"))?;
        File::open(directory)?.sync_all()?;
        Ok(())
    }
}

#[async_trait::async_trait]
impl crate::orchestrator::ActivationJournal for Journal {
    async fn wiring_permit(
        &self,
        peer: &parrot_remote::system::ComponentPeer,
    ) -> Result<Option<parrot_remote::admin_v2::WiringPermit>, String> {
        match &self.storage {
            Storage::Directory(register) => {
                let fence = parrot_remote::admin_v2::WiringFence {
                    attempt: self.record.attempt,
                    epoch: register.current_epoch()?,
                };
                let permit = peer
                    .request_wiring_permit(fence)
                    .await
                    .map_err(|e| e.to_string())?;
                // The participant's timer must already be running when we attest the lease.
                register.confirm_wiring_lease()?;
                Ok(Some(permit))
            }
            Storage::File { .. } => Ok(None),
        }
    }
    fn pending_source(&self, component: &str) -> bool {
        self.record
            .activation
            .as_ref()
            .is_some_and(|a| a.sources.contains(component))
    }
    fn ordered(&self) -> bool {
        matches!(self.storage, Storage::Directory(_))
            || self.record.activation_sequence.is_some()
            || self.record.activation.is_some()
    }
    async fn decide(
        &mut self,
        groups: &BTreeMap<&str, Vec<parrot_remote::component_instance::ComponentWiring>>,
    ) -> Result<[u8; 16], String> {
        use sha2::{Digest, Sha256};
        let mut hash = Sha256::new();
        serde_json::to_writer(&mut hash, &(self.record.plan, self.record.attempt, groups))
            .map_err(|e| e.to_string())?;
        let digest = hash.finalize().into();
        let sources = groups
            .values()
            .flatten()
            .map(|w| w.source.component.clone())
            .collect();
        if self.record.activation.is_none() {
            let sequence = self
                .record
                .activation_sequence
                .unwrap_or(0)
                .checked_add(1)
                .ok_or("activation sequence exhausted")?;
            let mut id = *uuid::Uuid::new_v4().as_bytes();
            id[..8].copy_from_slice(&sequence.to_be_bytes());
            self.record.activation_sequence = Some(sequence);
            self.record.activation = Some(Decision {
                id,
                digest,
                sources,
                routes: self.requested_routes.take(),
            });
        }
        let decision = self.record.activation.as_ref().expect("pending activation");
        if decision.digest != digest {
            return Err("resolved wiring differs from the pending activation decision".into());
        }
        let id = decision.id;
        self.persist().await.map_err(|e| e.to_string())?;
        Ok(id)
    }
    fn published(&self, node: &str) -> Result<(), String> {
        let mut out = std::io::stdout().lock();
        writeln!(out, "published activation wiring on {node}")
            .and_then(|()| out.flush())
            .map_err(|e| e.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recovery_distinguishes_pending_stages_from_confirmed_decisions() {
        let components = BTreeSet::from(["base".into(), "tail".into()]);
        let mut record = Record {
            plan: [7; 32],
            attempt: [2; 16],
            generations: None,
            activation: None,
            activation_sequence: None,
            retiring: None,
        };
        record.validate(&components).unwrap();
        record.retiring = Some(true);
        assert!(record.validate(&components).is_err());
        record.retiring = None;
        record.activation = Some(Decision {
            id: *uuid::Uuid::new_v4().as_bytes(),
            digest: [4; 32],
            sources: BTreeSet::from(["base".into()]),
            routes: None,
        });
        assert!(record.validate(&components).is_err());
        record.generations = Some(BTreeMap::from([("base".into(), [1; 16])]));
        assert!(record.validate(&components).is_err());
        record
            .generations
            .as_mut()
            .unwrap()
            .insert("tail".into(), [5; 16]);
        // Old file journals have a pending decision but no sequence field.
        record.validate(&components).unwrap();
        record.activation_sequence = Some(0);
        record.activation.as_mut().unwrap().id[..8].copy_from_slice(&0u64.to_be_bytes());
        assert!(record.validate(&components).is_err());
        record.activation_sequence = Some(27);
        record.activation.as_mut().unwrap().id[..8].copy_from_slice(&27u64.to_be_bytes());
        record.validate(&components).unwrap();
        record.retiring = Some(true);
        assert!(record.validate(&components).is_err());
        record.retiring = None;
        record
            .activation
            .as_mut()
            .unwrap()
            .sources
            .insert("other".into());
        assert!(record.validate(&components).is_err());
        record.activation = None;
        record.retiring = Some(true);
        record.validate(&components).unwrap();
    }

    #[test]
    fn cancelled_confirmation_keeps_the_journal_locked_until_write_finishes() {
        let dir = tempfile::tempdir().unwrap();
        let open = || {
            Journal::open(
                dir.path().to_owned(),
                [7; 32],
                true,
                &BTreeSet::from(["base".into()]),
            )
        };
        let mut journal = open().unwrap();
        // A child can inherit the file description until exec, even with CLOEXEC.
        let Storage::File { owner, .. } = &journal.storage else {
            unreachable!();
        };
        let inherited = owner.duplicate_descriptor();
        let rt = tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        let (release, wait) = std::sync::mpsc::channel::<()>();
        let (ready, blocked) = std::sync::mpsc::channel();
        rt.spawn_blocking(move || {
            ready.send(()).unwrap();
            let _ = wait.recv_timeout(std::time::Duration::from_secs(10));
        });
        blocked
            .recv_timeout(std::time::Duration::from_secs(5))
            .unwrap();
        let generations = BTreeMap::from([("base".to_owned(), [3; 16])]);
        rt.block_on(async {
            tokio::select! {
                biased;
                result=journal.confirm(generations.clone())=>panic!("write was not queued: {result:?}"),
                ()=std::future::ready(())=>{}
            }
        });
        drop(journal);
        let second = open().err().map(|e| e.to_string());
        release.send(()).unwrap();
        drop(rt);
        assert!(
            second.is_some_and(|e| e.contains("journal lock")),
            "another writer entered before the queued confirmation"
        );
        let recovered = open().expect("inherited descriptor delayed journal recovery");
        assert_eq!(recovered.confirmed_generations().unwrap(), &generations);
        drop(inherited);
        assert!(
            open().is_err(),
            "closing an old descriptor unlocked the successor"
        );
    }

    #[test]
    fn oversized_confirmation_preserves_the_previous_journal() {
        let root = tempfile::tempdir().unwrap();
        let mut journal =
            Journal::open(root.path().to_owned(), [7; 32], true, &BTreeSet::new()).unwrap();
        let path = root.path().join("stage.json");
        let original = std::fs::read(&path).unwrap();
        journal.record.generations =
            Some(BTreeMap::from([("x".repeat(MAX_BYTES as usize), [3; 16])]));
        assert!(Journal::write_file(root.path(), &journal.record)
            .unwrap_err()
            .to_string()
            .contains("oversized"));
        assert_eq!(std::fs::read(path).unwrap(), original);
    }

    #[test]
    fn pending_records_reject_ambiguous_sources_and_nested_maps() {
        let dir = tempfile::tempdir().unwrap();
        let journal =
            Journal::open(dir.path().to_owned(), [7; 32], true, &BTreeSet::new()).unwrap();
        let pending = std::fs::read(dir.path().join("stage.json")).unwrap();
        assert!(serde_json::from_slice::<Record>(&pending)
            .unwrap()
            .generations
            .is_none());
        let mut value = serde_json::to_value(&journal.record).unwrap();
        value["activation"] =
            serde_json::json!({"id":vec![1u8;16],"digest":vec![2u8;32],"sources":["tail","tail"]});
        let reason = serde_json::from_value::<Record>(value).err().unwrap();
        assert!(reason.to_string().contains("duplicate activation source"));
        for field in ["aliases", "generations", "inventory"] {
            let mut route = serde_json::json!({"manifest":"unused","inventory":{},"attempt":vec![3u8;16],"generations":{},"aliases":{}});
            let entry = match field {
                "aliases" => serde_json::json!("target"),
                "generations" => serde_json::to_value([5u8; 16]).unwrap(),
                _ => serde_json::json!({"engine":"parrot","role":"primary","realm":"","labels":[]}),
            };
            route[field]["base"] = entry.clone();
            let raw = route.to_string().replacen(
                r#""base":"#,
                &format!(r#""b\u0061se":{entry},"base":"#),
                1,
            );
            let reason = serde_json::from_str::<super::super::RouteIntent>(&raw)
                .err()
                .unwrap();
            assert!(
                reason
                    .to_string()
                    .contains("duplicate deployment journal entry"),
                "{field}: {reason}"
            );
        }
    }
}
