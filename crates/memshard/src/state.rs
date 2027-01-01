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
    /// SHA-256 hex of the tenant access token. The plaintext is never stored.
    #[serde(default)]
    pub token_hash: String,
    #[serde(default)]
    pub private_docs: u64,
}

/// One retained previous generation. At most one is kept so rollback stays cheap.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PreviousGeneration {
    pub generation: u32,
    pub point_id: String,
    pub point_name: String,
    pub dataset_bytes: u64,
    #[serde(default)]
    pub loaded_rss_kb: u64,
    #[serde(default)]
    pub loaded_vm_bytes: u64,
    pub index_disk_id: Option<String>,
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
    /// Previous Point kept for `memshard rollback`. Absent on generation 1.
    #[serde(default)]
    pub previous: Option<PreviousGeneration>,
}

impl GenerationState {
    pub fn snapshot_previous(&self) -> PreviousGeneration {
        PreviousGeneration {
            generation: self.generation,
            point_id: self.point_id.clone(),
            point_name: self.point_name.clone(),
            dataset_bytes: self.dataset_bytes,
            loaded_rss_kb: self.loaded_rss_kb,
            loaded_vm_bytes: self.loaded_vm_bytes,
            index_disk_id: self.index_disk_id.clone(),
        }
    }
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
        let tmp = state_dir.join(format!(
            "state.json.tmp.{}.{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
        ));
        let bytes = serde_json::to_vec_pretty(self)?;
        {
            use std::io::Write;
            let mut file =
                fs::File::create(&tmp).with_context(|| format!("create {}", tmp.display()))?;
            file.write_all(&bytes)?;
            file.sync_all()?;
        }
        fs::rename(&tmp, &path)
            .with_context(|| format!("rename {} -> {}", tmp.display(), path.display()))?;
        Ok(())
    }

    /// Apply only hibernation and last-query fields onto the current on-disk
    /// state. Never writes a stale tenant/machine snapshot over a newer refresh.
    pub fn merge_runtime_fields(
        state_dir: &Path,
        hibernated: &BTreeMap<String, bool>,
        last_query: &BTreeMap<String, u64>,
    ) -> Result<Self> {
        let mut fresh = Self::load(state_dir)?;
        for (name, tenant) in fresh.tenants.iter_mut() {
            if let Some(flag) = hibernated.get(name) {
                tenant.hibernated = *flag;
            }
            if let Some(ts) = last_query.get(name) {
                tenant.last_query_unix = tenant.last_query_unix.max(*ts);
            }
        }
        fresh.save(state_dir)?;
        Ok(fresh)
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
            previous: None,
        };
        state.save(dir.path()).unwrap();
        let loaded = GenerationState::load(dir.path()).unwrap();
        assert_eq!(loaded.run_id, "testrun1");
        assert_eq!(loaded.generation, 1);
        assert!(loaded.previous.is_none());
    }

    #[test]
    fn state_write_is_atomic_tmp_then_rename() {
        let dir = tempfile::tempdir().unwrap();
        let mut state = GenerationState {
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
            previous: None,
        };
        state.save(dir.path()).unwrap();
        state.generation = 2;
        state.point_id = "pt_2".into();
        state.save(dir.path()).unwrap();
        let loaded = GenerationState::load(dir.path()).unwrap();
        assert_eq!(loaded.generation, 2);
        assert_eq!(loaded.point_id, "pt_2");
        let leftovers: Vec<_> = fs::read_dir(dir.path())
            .unwrap()
            .filter_map(|e| e.ok())
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .filter(|name| name.contains("tmp"))
            .collect();
        assert!(leftovers.is_empty(), "tmp files left behind: {leftovers:?}");
        let raw = fs::read_to_string(GenerationState::path(dir.path())).unwrap();
        assert!(raw.contains("\"generation\": 2"));
    }

    #[test]
    fn merge_runtime_fields_does_not_restore_stale_machine_ids() {
        let dir = tempfile::tempdir().unwrap();
        let mut tenants = BTreeMap::new();
        tenants.insert(
            "alpha".into(),
            TenantRecord {
                name: "alpha".into(),
                machine_id: "m-new".into(),
                machine_name: "ms-testrun1-t-alpha-g2".into(),
                network_id: "n-new".into(),
                boot_disk_id: "d-new".into(),
                generation: 2,
                ready: true,
                hibernated: false,
                last_query_unix: 10,
                token_hash: String::new(),
                private_docs: 0,
            },
        );
        let state = GenerationState {
            run_id: "testrun1".into(),
            generation: 2,
            point_id: "pt_2".into(),
            point_name: "ms-testrun1-point-g2".into(),
            dataset_bytes: 1024,
            memory_gib: 4,
            cpus: 2,
            image: "debian".into(),
            loaded_rss_kb: 10,
            loaded_vm_bytes: 20,
            index_disk_id: None,
            tenants,
            previous: None,
        };
        state.save(dir.path()).unwrap();
        let mut hibernated = BTreeMap::new();
        hibernated.insert("alpha".into(), true);
        let mut last_query = BTreeMap::new();
        last_query.insert("alpha".into(), 50);
        let merged =
            GenerationState::merge_runtime_fields(dir.path(), &hibernated, &last_query).unwrap();
        let tenant = merged.tenants.get("alpha").unwrap();
        assert_eq!(tenant.machine_id, "m-new");
        assert_eq!(tenant.generation, 2);
        assert!(tenant.hibernated);
        assert_eq!(tenant.last_query_unix, 50);
    }

    #[test]
    fn previous_generation_round_trip_keeps_one_point() {
        let dir = tempfile::tempdir().unwrap();
        let mut state = GenerationState {
            run_id: "testrun1".into(),
            generation: 2,
            point_id: "pt_2".into(),
            point_name: "ms-testrun1-point-g2".into(),
            dataset_bytes: 1024,
            memory_gib: 4,
            cpus: 2,
            image: "debian".into(),
            loaded_rss_kb: 10,
            loaded_vm_bytes: 20,
            index_disk_id: Some("disk-2".into()),
            tenants: BTreeMap::new(),
            previous: None,
        };
        state.previous = Some(PreviousGeneration {
            generation: 1,
            point_id: "pt_1".into(),
            point_name: "ms-testrun1-point-g1".into(),
            dataset_bytes: 1024,
            loaded_rss_kb: 10,
            loaded_vm_bytes: 20,
            index_disk_id: Some("disk-1".into()),
        });
        state.save(dir.path()).unwrap();
        let loaded = GenerationState::load(dir.path()).unwrap();
        let previous = loaded.previous.expect("previous generation");
        assert_eq!(previous.generation, 1);
        assert_eq!(previous.point_id, "pt_1");
        assert_eq!(previous.index_disk_id.as_deref(), Some("disk-1"));
    }
}
