use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::{fs, path::PathBuf};

#[derive(Debug, Clone, Copy, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SubscriptionStartPreference {
    #[default]
    FromNow,
    FromBeginning,
}

#[derive(Debug, Clone, Default, Deserialize, Serialize)]
pub struct AppStateFile {
    pub feed_token: Option<Vec<u8>>,
    pub mail_store_token: Option<Vec<u8>>,
    pub receiver_handle_token: Option<Vec<u8>>,
    pub subscribed_at_unix: Option<i64>,
    #[serde(default)]
    pub include_attachments: bool,
    #[serde(default)]
    pub subscription_start: SubscriptionStartPreference,
    pub last_error: Option<String>,
}

#[derive(Debug, Clone)]
pub struct StateStore {
    path: PathBuf,
}

impl StateStore {
    pub fn new(path: PathBuf) -> Self {
        Self { path }
    }

    pub fn load(&self) -> Result<AppStateFile> {
        if !self.path.exists() {
            return Ok(AppStateFile::default());
        }
        let bytes =
            fs::read(&self.path).with_context(|| format!("read {}", self.path.display()))?;
        serde_json::from_slice(&bytes).with_context(|| format!("parse {}", self.path.display()))
    }

    pub fn save(&self, value: &AppStateFile) -> Result<()> {
        if let Some(parent) = self.path.parent() {
            fs::create_dir_all(parent).with_context(|| format!("create {}", parent.display()))?;
        }
        let tmp = self.path.with_extension("json.tmp");
        fs::write(&tmp, serde_json::to_vec_pretty(value)?)
            .with_context(|| format!("write {}", tmp.display()))?;
        fs::rename(&tmp, &self.path)
            .with_context(|| format!("rename {} to {}", tmp.display(), self.path.display()))?;
        Ok(())
    }
}
