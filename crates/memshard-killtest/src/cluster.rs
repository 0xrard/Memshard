//! Cluster abstraction.
//!
//! [`DryRunCluster`] prints and records calls. Its mutating methods refuse to
//! run, so a dry-run that accidentally reached them would fail the test that
//! asserts `mutations() == 0`. Only [`crate::live::LiveCluster`] holds the
//! connected SDK client.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;

use anyhow::{bail, Result};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeMemory {
    pub name: String,
    pub address: String,
    pub kind: String,
    pub memory_in_use: Option<u64>,
    pub memory_given: Option<u64>,
    pub memory_total: Option<u64>,
    /// Fields a worker refreshes when it reports. The nodes API exposes no
    /// heartbeat timestamp or version; a change here is the closest signal.
    #[serde(default)]
    pub memory_reclaimable: Option<u64>,
    #[serde(default)]
    pub disk_used: Option<u64>,
    #[serde(default)]
    pub pool_free: Option<u64>,
    #[serde(default)]
    pub health: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HostServiceInfo {
    pub name: String,
    pub at: String,
}

#[derive(Debug, Clone)]
pub struct MachineInfo {
    pub id: String,
    pub name: String,
    pub labels: BTreeMap<String, String>,
    pub phase: String,
    pub worker: Option<String>,
    pub addresses: Vec<String>,
    pub memory_bytes: u64,
}

#[derive(Debug, Clone)]
pub struct PointInfo {
    pub id: String,
    pub name: String,
    pub labels: BTreeMap<String, String>,
}

#[derive(Debug, Clone)]
pub struct DiskInfo {
    pub id: String,
    pub name: String,
    pub labels: BTreeMap<String, String>,
    pub size_bytes: u64,
}

#[derive(Debug, Clone)]
pub struct NetworkInfo {
    pub id: String,
    pub name: String,
    pub labels: BTreeMap<String, String>,
}

#[derive(Debug, Clone)]
pub struct CreateMachine {
    pub name: String,
    pub role: String,
    pub boot_disk: String,
    pub data_disk: Option<String>,
    pub network: String,
    pub point: Option<String>,
    pub cpus: u32,
    pub memory_gib: u64,
    pub egress_nothing: bool,
}

/// Every cluster operation the kill-test needs. Dry-run uses an implementation
/// that cannot mutate a real cluster.
#[async_trait::async_trait]
pub trait ClusterApi: Send + Sync {
    fn mutations(&self) -> usize;
    fn calls(&self) -> Vec<String>;

    async fn version(&self) -> Result<String>;
    async fn nodes(&self) -> Result<Vec<NodeMemory>>;
    async fn host_services(&self) -> Result<Vec<HostServiceInfo>>;
    async fn totals_memory_used(&self) -> Result<u64>;

    async fn create_network(&self, name: &str, run_id: &str, role: &str) -> Result<NetworkInfo>;
    async fn create_boot_disk(
        &self,
        name: &str,
        image: &str,
        run_id: &str,
        role: &str,
    ) -> Result<DiskInfo>;
    async fn grow_disk(&self, id: &str, size_bytes: u64, run_id: &str) -> Result<DiskInfo>;
    async fn copy_disk(
        &self,
        source: &str,
        name: &str,
        run_id: &str,
        role: &str,
    ) -> Result<DiskInfo>;
    async fn create_machine(&self, spec: CreateMachine, run_id: &str) -> Result<MachineInfo>;
    async fn capture_point(&self, machine_id: &str, name: &str, run_id: &str) -> Result<PointInfo>;
    async fn point_boot_disk(&self, point_id: &str, name: &str, run_id: &str) -> Result<DiskInfo>;

    async fn get_machine(&self, id: &str) -> Result<MachineInfo>;
    async fn get_point(&self, id: &str) -> Result<PointInfo>;
    async fn get_disk(&self, id: &str) -> Result<DiskInfo>;
    async fn get_network(&self, id: &str) -> Result<NetworkInfo>;

    async fn list_machines(&self, run_id: &str) -> Result<Vec<MachineInfo>>;
    async fn list_points(&self, run_id: &str) -> Result<Vec<PointInfo>>;
    async fn list_disks(&self, run_id: &str) -> Result<Vec<DiskInfo>>;
    async fn list_networks(&self, run_id: &str) -> Result<Vec<NetworkInfo>>;

    async fn write_file(
        &self,
        machine_id: &str,
        path: &str,
        bytes: &[u8],
        mode: u32,
        run_id: &str,
    ) -> Result<()>;
    async fn exec(
        &self,
        machine_id: &str,
        args: &[&str],
        keep: bool,
        timeout_secs: u64,
        run_id: &str,
    ) -> Result<(i32, String)>;

    async fn stop_machine(&self, id: &str, run_id: &str) -> Result<()>;
    async fn hibernate_machine(&self, id: &str, run_id: &str) -> Result<()>;
    async fn wake_machine(&self, id: &str, run_id: &str) -> Result<()>;
    async fn remove_machine(&self, id: &str, run_id: &str) -> Result<()>;
    async fn remove_point(&self, id: &str, run_id: &str) -> Result<()>;
    async fn remove_disk(&self, id: &str, run_id: &str) -> Result<()>;
    async fn remove_network(&self, id: &str, run_id: &str) -> Result<()>;
}

/// Printing, non-mutating cluster used only by tests of the dry-run path.
/// The production dry-run command never constructs even this type's live cousin.
#[derive(Debug, Default)]
pub struct DryRunCluster {
    mutations: AtomicUsize,
    calls: Mutex<Vec<String>>,
}

impl DryRunCluster {
    pub fn new() -> Self {
        Self::default()
    }

    fn record(&self, call: impl Into<String>) {
        self.calls.lock().expect("call log").push(call.into());
    }

    fn refuse_mutation(&self, call: &str) -> Result<()> {
        self.mutations.fetch_add(1, Ordering::SeqCst);
        self.record(format!("MUTATE {call}"));
        bail!("dry-run cluster refused mutating call: {call}")
    }
}

#[async_trait::async_trait]
impl ClusterApi for DryRunCluster {
    fn mutations(&self) -> usize {
        self.mutations.load(Ordering::SeqCst)
    }

    fn calls(&self) -> Vec<String> {
        self.calls.lock().expect("call log").clone()
    }

    async fn version(&self) -> Result<String> {
        self.record("version");
        Ok("dry-run".into())
    }
    async fn nodes(&self) -> Result<Vec<NodeMemory>> {
        self.record("nodes");
        Ok(Vec::new())
    }
    async fn host_services(&self) -> Result<Vec<HostServiceInfo>> {
        self.record("host_services");
        Ok(Vec::new())
    }
    async fn totals_memory_used(&self) -> Result<u64> {
        self.record("totals_memory_used");
        Ok(0)
    }

    async fn create_network(&self, name: &str, _run_id: &str, _role: &str) -> Result<NetworkInfo> {
        self.refuse_mutation(&format!("create_network {name}"))?;
        unreachable!()
    }
    async fn create_boot_disk(
        &self,
        name: &str,
        _image: &str,
        _run_id: &str,
        _role: &str,
    ) -> Result<DiskInfo> {
        self.refuse_mutation(&format!("create_boot_disk {name}"))?;
        unreachable!()
    }
    async fn grow_disk(&self, id: &str, size_bytes: u64, _run_id: &str) -> Result<DiskInfo> {
        self.refuse_mutation(&format!("grow_disk {id} {size_bytes}"))?;
        unreachable!()
    }
    async fn copy_disk(
        &self,
        source: &str,
        name: &str,
        _run_id: &str,
        _role: &str,
    ) -> Result<DiskInfo> {
        self.refuse_mutation(&format!("copy_disk {source} {name}"))?;
        unreachable!()
    }
    async fn create_machine(&self, spec: CreateMachine, _run_id: &str) -> Result<MachineInfo> {
        self.refuse_mutation(&format!("create_machine {}", spec.name))?;
        unreachable!()
    }
    async fn capture_point(
        &self,
        machine_id: &str,
        name: &str,
        _run_id: &str,
    ) -> Result<PointInfo> {
        self.refuse_mutation(&format!("capture_point {machine_id} {name}"))?;
        unreachable!()
    }
    async fn point_boot_disk(&self, point_id: &str, name: &str, _run_id: &str) -> Result<DiskInfo> {
        self.refuse_mutation(&format!("point_boot_disk {point_id} {name}"))?;
        unreachable!()
    }

    async fn get_machine(&self, id: &str) -> Result<MachineInfo> {
        self.record(format!("get_machine {id}"));
        bail!("dry-run has no machines")
    }
    async fn get_point(&self, id: &str) -> Result<PointInfo> {
        self.record(format!("get_point {id}"));
        bail!("dry-run has no points")
    }
    async fn get_disk(&self, id: &str) -> Result<DiskInfo> {
        self.record(format!("get_disk {id}"));
        bail!("dry-run has no disks")
    }
    async fn get_network(&self, id: &str) -> Result<NetworkInfo> {
        self.record(format!("get_network {id}"));
        bail!("dry-run has no networks")
    }

    async fn list_machines(&self, run_id: &str) -> Result<Vec<MachineInfo>> {
        self.record(format!("list_machines {run_id}"));
        Ok(Vec::new())
    }
    async fn list_points(&self, run_id: &str) -> Result<Vec<PointInfo>> {
        self.record(format!("list_points {run_id}"));
        Ok(Vec::new())
    }
    async fn list_disks(&self, run_id: &str) -> Result<Vec<DiskInfo>> {
        self.record(format!("list_disks {run_id}"));
        Ok(Vec::new())
    }
    async fn list_networks(&self, run_id: &str) -> Result<Vec<NetworkInfo>> {
        self.record(format!("list_networks {run_id}"));
        Ok(Vec::new())
    }

    async fn write_file(
        &self,
        machine_id: &str,
        path: &str,
        _bytes: &[u8],
        _mode: u32,
        _run_id: &str,
    ) -> Result<()> {
        self.refuse_mutation(&format!("write_file {machine_id} {path}"))
    }
    async fn exec(
        &self,
        machine_id: &str,
        args: &[&str],
        _keep: bool,
        _timeout_secs: u64,
        _run_id: &str,
    ) -> Result<(i32, String)> {
        self.refuse_mutation(&format!("exec {machine_id} {}", args.join(" ")))?;
        unreachable!()
    }

    async fn stop_machine(&self, id: &str, _run_id: &str) -> Result<()> {
        self.refuse_mutation(&format!("stop_machine {id}"))
    }
    async fn hibernate_machine(&self, id: &str, _run_id: &str) -> Result<()> {
        self.refuse_mutation(&format!("hibernate_machine {id}"))
    }
    async fn wake_machine(&self, id: &str, _run_id: &str) -> Result<()> {
        self.refuse_mutation(&format!("wake_machine {id}"))
    }
    async fn remove_machine(&self, id: &str, _run_id: &str) -> Result<()> {
        self.refuse_mutation(&format!("remove_machine {id}"))
    }
    async fn remove_point(&self, id: &str, _run_id: &str) -> Result<()> {
        self.refuse_mutation(&format!("remove_point {id}"))
    }
    async fn remove_disk(&self, id: &str, _run_id: &str) -> Result<()> {
        self.refuse_mutation(&format!("remove_disk {id}"))
    }
    async fn remove_network(&self, id: &str, _run_id: &str) -> Result<()> {
        self.refuse_mutation(&format!("remove_network {id}"))
    }
}
