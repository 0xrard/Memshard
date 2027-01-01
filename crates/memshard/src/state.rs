//! Local generation metadata. The cluster remains the source of truth for ids.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TenantRecord {
    pub name: String,
    pub machine_id: String,
    pub machine_name: String,
    pub network_id: String,
    pub boot_disk_id: String,
    pub generation: u32,
    pub ready: bool,
    #[serde(default)]
    pub hibernated: bool,
    #[serde(default)]
    pub last_query_unix: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GenerationState {
    pub run_id: String,
    pub generation: u32,
    pub point_id: String,
    pub point_name: String,
    pub dataset_bytes: u64,
    pub memory_gib: u64,
    pub cpus: u32,
    pub image: String,
    pub loaded_rss_kb: u64,
    /// Host RAM delta of the loader VM after the index was in RAM. Zero if unknown.
    #[serde(default)]
    pub loaded_vm_bytes: u64,
    pub index_disk_id: Option<String>,
    pub tenants: BTreeMap<String, TenantRecord>,
}

impl GenerationState {
    pub fn path(state_dir: &Path) -> PathBuf {
        state_dir.join("state.json")
    }

    pub fn load(state_dir: &Path) -> Result<Self> {
        let path = Self::path(state_dir);
        let bytes = fs::read(&path).with_context(|| {
            format!(
                "no MemShard state at {}; run `memshard index build` first",
                path.display()
            )
        })?;
        serde_json::from_slice(&bytes).context("parse state.json")
    }

    pub fn save(&self, state_dir: &Path) -> Result<()> {
        fs::create_dir_all(state_dir)
            .with_context(|| format!("create state dir {}", state_dir.display()))?;
        let path = Self::path(state_dir);
        let tmp = state_dir.join("state.json.tmp");
        fs::write(&tmp, serde_json::to_vec_pretty(self)?)?;
        fs::rename(&tmp, &path)?;
        Ok(())
    }
}

pub fn validate_tenant_name(name: &str) -> Result<String> {
    if name.is_empty() || name.len() > 24 {
        bail!("tenant name must be 1 to 24 characters");
    }
    if !name
        .chars()
        .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
    {
        bail!("tenant name may contain only lowercase ASCII letters, digits, and '-'");
    }
    Ok(name.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tenant_names_are_strict() {
        assert!(validate_tenant_name("acme").is_ok());
        assert!(validate_tenant_name("Acme").is_err());
        assert!(validate_tenant_name("a/b").is_err());
    }

    #[test]
    fn state_round_trip() {
        let dir = tempfile::tempdir().unwrap();
        let state = GenerationState {
            run_id: "testrun1".into(),
            generation: 1,
            point_id: "pt_1".into(),
            point_name: "ms-testrun1-point-g1".into(),
            dataset_bytes: 1024,
            memory_gib: 4,
            cpus: 2,
            image: "debian".into(),
            loaded_rss_kb: 10,
            loaded_vm_bytes: 20,
            index_disk_id: None,
            tenants: BTreeMap::new(),
        };
        state.save(dir.path()).unwrap();
        let loaded = GenerationState::load(dir.path()).unwrap();
        assert_eq!(loaded.run_id, "testrun1");
        assert_eq!(loaded.generation, 1);
    }
}
