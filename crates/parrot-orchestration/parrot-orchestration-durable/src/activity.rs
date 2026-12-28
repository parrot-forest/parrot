use super::{encode_bytes, event_digest, now_unix_ms, FileStore};
use async_trait::async_trait;
use parrot_workflow_core::activity::{
    ActivityError, ActivityKey, ActivityRecord, ActivityStore, ActivityUpdate,
};
use std::path::PathBuf;

/// One atomically replaced record per workflow step. Use a trusted local directory.
#[derive(Clone)]
pub struct FileActivityStore(FileStore);

impl FileActivityStore {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self(FileStore::new(root))
    }

    fn identity(key: &ActivityKey) -> Result<String, ActivityError> {
        Ok(encode_bytes(
            &event_digest(key).map_err(|_| ActivityError::Invalid)?,
        ))
    }
}

#[async_trait]
impl ActivityStore for FileActivityStore {
    async fn load_activity(
        &self,
        key: &ActivityKey,
    ) -> Result<Option<ActivityRecord>, ActivityError> {
        let path = self.0.path("workflow-activities", &Self::identity(key)?);
        let value = self
            .0
            .read::<ActivityRecord>(&path)
            .await
            .map_err(|_| ActivityError::Storage)?;
        if let Some(record) = &value {
            record.validate(key)?;
        }
        Ok(value)
    }

    async fn update_activity(
        &self,
        key: &ActivityKey,
        expected: u64,
        update: ActivityUpdate,
    ) -> Result<ActivityRecord, ActivityError> {
        let id = Self::identity(key)?;
        let _guard = self
            .0
            .acquire_file_lock("workflow-activities", &id)
            .await
            .map_err(|_| ActivityError::Storage)?;
        let old = self.load_activity(key).await?;
        let next = ActivityRecord::transition(key, old, expected, update, now_unix_ms())?;
        self.0
            .write(&self.0.path("workflow-activities", &id), &next)
            .await
            .map_err(|_| ActivityError::Storage)?;
        Ok(next)
    }
}
