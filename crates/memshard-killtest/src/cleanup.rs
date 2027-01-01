//! Cleanup that lists first and deletes only resources carrying the run id.
//! Used on success, error, panic, SIGINT/SIGTERM, and `cleanup --run-id`.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{bail, Result};

use crate::cluster::ClusterApi;
use crate::config::validate_run_id;
use crate::ownership::belongs_to_run;

const DELETE_RETRIES: u32 = 3;

#[derive(Debug, Default, Clone)]
pub struct Listed {
    pub machines: Vec<(String, String)>,
    pub points: Vec<(String, String)>,
    pub disks: Vec<(String, String)>,
    pub networks: Vec<(String, String)>,
}

impl Listed {
    pub fn is_empty(&self) -> bool {
        self.machines.is_empty()
            && self.points.is_empty()
            && self.disks.is_empty()
            && self.networks.is_empty()
    }

    pub fn render(&self, run_id: &str) -> String {
        let mut out = format!("Resources carrying run id {run_id}:\n");
        if self.is_empty() {
            out.push_str("  (none)\n");
            return out;
        }
        for (id, name) in &self.machines {
            out.push_str(&format!("  machine  {id}  {name}\n"));
        }
        for (id, name) in &self.points {
            out.push_str(&format!("  point    {id}  {name}\n"));
        }
        for (id, name) in &self.disks {
            out.push_str(&format!("  disk     {id}  {name}\n"));
        }
        for (id, name) in &self.networks {
            out.push_str(&format!("  network  {id}  {name}\n"));
        }
        out
    }
}

pub async fn list_owned(cluster: &dyn ClusterApi, run_id: &str) -> Result<Listed> {
    let run_id = validate_run_id(run_id)?;
    let mut listed = Listed::default();
    for machine in cluster.list_machines(&run_id).await? {
        if belongs_to_run(&machine.name, &machine.labels, &run_id) {
            listed.machines.push((machine.id, machine.name));
        }
    }
    for point in cluster.list_points(&run_id).await? {
        if belongs_to_run(&point.name, &point.labels, &run_id) {
            listed.points.push((point.id, point.name));
        }
    }
    for disk in cluster.list_disks(&run_id).await? {
        if belongs_to_run(&disk.name, &disk.labels, &run_id) {
            listed.disks.push((disk.id, disk.name));
        }
    }
    for network in cluster.list_networks(&run_id).await? {
        if belongs_to_run(&network.name, &network.labels, &run_id) {
            listed.networks.push((network.id, network.name));
        }
    }
    Ok(listed)
}

async fn retry_op<F, Fut>(label: &str, mut op: F, errors: &mut Vec<String>)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<()>>,
{
    let mut last = None;
    for attempt in 1..=DELETE_RETRIES {
        match op().await {
            Ok(()) => return,
            Err(err) => {
                last = Some(format!("{label} attempt {attempt}: {err:#}"));
                if attempt < DELETE_RETRIES {
                    tokio::time::sleep(Duration::from_millis(50 * u64::from(attempt))).await;
                }
            }
        }
    }
    if let Some(msg) = last {
        errors.push(msg);
    }
}

/// List owned resources, then delete them. Foreign resources are never touched.
/// A delete pass tries every resource, retries each failure a bounded number of
/// times, then re-lists. Leftover owned resources are an error.
pub async fn cleanup_run(cluster: &dyn ClusterApi, run_id: &str, delete: bool) -> Result<Listed> {
    let listed = list_owned(cluster, run_id).await?;
    print!("{}", listed.render(run_id));
    if !delete {
        return Ok(listed);
    }
    let mut errors = Vec::new();
    for (id, _) in &listed.machines {
        retry_op(
            &format!("stop machine {id}"),
            || cluster.stop_machine(id, run_id),
            &mut errors,
        )
        .await;
        retry_op(
            &format!("remove machine {id}"),
            || cluster.remove_machine(id, run_id),
            &mut errors,
        )
        .await;
    }
    for (id, _) in &listed.points {
        retry_op(
            &format!("remove point {id}"),
            || cluster.remove_point(id, run_id),
            &mut errors,
        )
        .await;
    }
    // Disks left after machine removal, then networks.
    let leftover = list_owned(cluster, run_id).await?;
    for (id, _) in &leftover.disks {
        retry_op(
            &format!("remove disk {id}"),
            || cluster.remove_disk(id, run_id),
            &mut errors,
        )
        .await;
    }
    let leftover = list_owned(cluster, run_id).await?;
    for (id, _) in &leftover.networks {
        retry_op(
            &format!("remove network {id}"),
            || cluster.remove_network(id, run_id),
            &mut errors,
        )
        .await;
    }
    let remaining = list_owned(cluster, run_id).await?;
    print!("After cleanup:\n{}", remaining.render(run_id));
    if !remaining.is_empty() {
        let mut msg = format!(
            "cleanup left resources for run id {run_id}:\n{}",
            remaining.render(run_id)
        );
        if !errors.is_empty() {
            msg.push_str(&errors.join("; "));
        }
        bail!("{msg}");
    }
    if !errors.is_empty() {
        // Resources are gone; leftover error strings are informational only
        // when a later retry or a dependent delete finished the job.
        eprintln!("cleanup recovered after errors: {}", errors.join("; "));
    }
    Ok(remaining)
}

/// Armed until disarmed. Drop starts a best-effort cleanup.
pub struct CleanupGuard {
    run_id: String,
    armed: Arc<AtomicBool>,
    cluster: Arc<dyn ClusterApi>,
}

impl CleanupGuard {
    pub fn new(run_id: String, cluster: Arc<dyn ClusterApi>) -> Self {
        Self {
            run_id,
            armed: Arc::new(AtomicBool::new(true)),
            cluster,
        }
    }

    pub fn disarm(&self) {
        self.armed.store(false, Ordering::SeqCst);
    }

    pub fn arm_flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.armed)
    }
}

impl Drop for CleanupGuard {
    fn drop(&mut self) {
        if !self.armed.swap(false, Ordering::SeqCst) {
            return;
        }
        let run_id = self.run_id.clone();
        let cluster = Arc::clone(&self.cluster);
        eprintln!("cleanup guard: removing resources for run id {run_id}");
        let result = std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build();
            match runtime {
                Ok(rt) => rt.block_on(cleanup_run(cluster.as_ref(), &run_id, true)),
                Err(err) => Err(anyhow::anyhow!("cleanup runtime: {err}")),
            }
        })
        .join();
        match result {
            Ok(Ok(_)) => {}
            Ok(Err(err)) => eprintln!(
                "cleanup guard failed: {}",
                crate::connect::redact(&format!("{err:#}"))
            ),
            Err(_) => eprintln!("cleanup guard thread panicked"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::{
        ClusterApi, CreateMachine, DiskInfo, HostServiceInfo, MachineInfo, NetworkInfo, NodeMemory,
        PointInfo,
    };
    use crate::config::LABEL_RUN;
    use crate::ownership::assert_owned;
    use std::collections::BTreeMap;
    use std::sync::Mutex;

    #[derive(Default)]
    struct FakeCluster {
        machines: Mutex<Vec<MachineInfo>>,
        points: Mutex<Vec<PointInfo>>,
        disks: Mutex<Vec<DiskInfo>>,
        networks: Mutex<Vec<NetworkInfo>>,
        log: Mutex<Vec<String>>,
        fail_disk: Mutex<bool>,
        fail_stop: Mutex<Option<String>>,
    }

    fn labels(run: &str) -> BTreeMap<String, String> {
        let mut labels = BTreeMap::new();
        labels.insert(LABEL_RUN.into(), run.into());
        labels
    }

    impl FakeCluster {
        fn seeded() -> Self {
            let fake = Self::default();
            fake.machines.lock().unwrap().extend([
                MachineInfo {
                    id: "m-ours".into(),
                    name: "ms-testrun1-loader".into(),
                    labels: labels("testrun1"),
                    phase: "running".into(),
                    worker: None,
                    addresses: vec![],
                    memory_bytes: 1,
                },
                MachineInfo {
                    id: "m-second".into(),
                    name: "ms-testrun1-cold".into(),
                    labels: labels("testrun1"),
                    phase: "running".into(),
                    worker: None,
                    addresses: vec![],
                    memory_bytes: 1,
                },
                MachineInfo {
                    id: "m-foreign".into(),
                    name: "production-db".into(),
                    labels: labels("testrun1"),
                    phase: "running".into(),
                    worker: None,
                    addresses: vec![],
                    memory_bytes: 1,
                },
            ]);
            fake.points.lock().unwrap().push(PointInfo {
                id: "p-ours".into(),
                name: "ms-testrun1-point".into(),
                labels: labels("testrun1"),
            });
            fake.disks.lock().unwrap().push(DiskInfo {
                id: "d-ours".into(),
                name: "ms-testrun1-boot".into(),
                labels: labels("testrun1"),
                size_bytes: 1,
            });
            fake.networks.lock().unwrap().push(NetworkInfo {
                id: "n-ours".into(),
                name: "ms-testrun1-net".into(),
                labels: labels("testrun1"),
            });
            fake
        }

        fn log(&self, entry: impl Into<String>) {
            self.log.lock().unwrap().push(entry.into());
        }
    }

    #[async_trait::async_trait]
    impl ClusterApi for FakeCluster {
        fn mutations(&self) -> usize {
            0
        }
        fn calls(&self) -> Vec<String> {
            self.log.lock().unwrap().clone()
        }
        async fn version(&self) -> anyhow::Result<String> {
            Ok("fake".into())
        }
        async fn nodes(&self) -> anyhow::Result<Vec<NodeMemory>> {
            Ok(vec![])
        }
        async fn host_services(&self) -> anyhow::Result<Vec<HostServiceInfo>> {
            Ok(vec![])
        }
        async fn totals_memory_used(&self) -> anyhow::Result<u64> {
            Ok(0)
        }
        async fn create_network(
            &self,
            _name: &str,
            _run_id: &str,
            _role: &str,
        ) -> anyhow::Result<NetworkInfo> {
            anyhow::bail!("unused")
        }
        async fn create_boot_disk(
            &self,
            _name: &str,
            _image: &str,
            _run_id: &str,
            _role: &str,
        ) -> anyhow::Result<DiskInfo> {
            anyhow::bail!("unused")
        }
        async fn grow_disk(
            &self,
            _id: &str,
            _size_bytes: u64,
            _run_id: &str,
        ) -> anyhow::Result<DiskInfo> {
            anyhow::bail!("unused")
        }
        async fn copy_disk(
            &self,
            _source: &str,
            _name: &str,
            _run_id: &str,
            _role: &str,
        ) -> anyhow::Result<DiskInfo> {
            anyhow::bail!("unused")
        }
        async fn create_machine(
            &self,
            _spec: CreateMachine,
            _run_id: &str,
        ) -> anyhow::Result<MachineInfo> {
            anyhow::bail!("unused")
        }
        async fn capture_point(
            &self,
            _machine_id: &str,
            _name: &str,
            _run_id: &str,
        ) -> anyhow::Result<PointInfo> {
            anyhow::bail!("unused")
        }
        async fn point_boot_disk(
            &self,
            _point_id: &str,
            _name: &str,
            _run_id: &str,
        ) -> anyhow::Result<DiskInfo> {
            anyhow::bail!("unused")
        }
        async fn get_machine(&self, id: &str) -> anyhow::Result<MachineInfo> {
            self.machines
                .lock()
                .unwrap()
                .iter()
                .find(|m| m.id == id)
                .cloned()
                .ok_or_else(|| anyhow::anyhow!("missing machine"))
        }
        async fn get_point(&self, id: &str) -> anyhow::Result<PointInfo> {
            self.points
                .lock()
                .unwrap()
                .iter()
                .find(|p| p.id == id)
                .cloned()
                .ok_or_else(|| anyhow::anyhow!("missing point"))
        }
        async fn get_disk(&self, id: &str) -> anyhow::Result<DiskInfo> {
            self.disks
                .lock()
                .unwrap()
                .iter()
                .find(|d| d.id == id)
                .cloned()
                .ok_or_else(|| anyhow::anyhow!("missing disk"))
        }
        async fn get_network(&self, id: &str) -> anyhow::Result<NetworkInfo> {
            self.networks
                .lock()
                .unwrap()
                .iter()
                .find(|n| n.id == id)
                .cloned()
                .ok_or_else(|| anyhow::anyhow!("missing network"))
        }
        async fn list_machines(&self, _run_id: &str) -> anyhow::Result<Vec<MachineInfo>> {
            self.log("list_machines");
            Ok(self.machines.lock().unwrap().clone())
        }
        async fn list_points(&self, _run_id: &str) -> anyhow::Result<Vec<PointInfo>> {
            self.log("list_points");
            Ok(self.points.lock().unwrap().clone())
        }
        async fn list_disks(&self, _run_id: &str) -> anyhow::Result<Vec<DiskInfo>> {
            self.log("list_disks");
            Ok(self.disks.lock().unwrap().clone())
        }
        async fn list_networks(&self, _run_id: &str) -> anyhow::Result<Vec<NetworkInfo>> {
            self.log("list_networks");
            Ok(self.networks.lock().unwrap().clone())
        }
        async fn write_file(
            &self,
            _machine_id: &str,
            _path: &str,
            _bytes: &[u8],
            _mode: u32,
            _run_id: &str,
        ) -> anyhow::Result<()> {
            anyhow::bail!("unused")
        }
        async fn exec(
            &self,
            _machine_id: &str,
            _args: &[&str],
            _keep: bool,
            _timeout_secs: u64,
            _run_id: &str,
        ) -> anyhow::Result<(i32, String)> {
            anyhow::bail!("unused")
        }
        async fn stop_machine(&self, id: &str, run_id: &str) -> anyhow::Result<()> {
            let machine = self.get_machine(id).await?;
            assert_owned(
                crate::ownership::ResourceKind::Machine,
                id,
                &machine.name,
                &machine.labels,
                run_id,
            )
            .map_err(anyhow::Error::msg)?;
            self.log(format!("stop {id}"));
            if self.fail_stop.lock().unwrap().as_deref() == Some(id) {
                anyhow::bail!("stop failed for {id}");
            }
            Ok(())
        }
        async fn hibernate_machine(&self, id: &str, run_id: &str) -> anyhow::Result<()> {
            let machine = self.get_machine(id).await?;
            assert_owned(
                crate::ownership::ResourceKind::Machine,
                id,
                &machine.name,
                &machine.labels,
                run_id,
            )
            .map_err(anyhow::Error::msg)?;
            self.log(format!("hibernate {id}"));
            Ok(())
        }
        async fn wake_machine(&self, id: &str, run_id: &str) -> anyhow::Result<()> {
            let machine = self.get_machine(id).await?;
            assert_owned(
                crate::ownership::ResourceKind::Machine,
                id,
                &machine.name,
                &machine.labels,
                run_id,
            )
            .map_err(anyhow::Error::msg)?;
            self.log(format!("wake {id}"));
            Ok(())
        }
        async fn remove_machine(&self, id: &str, run_id: &str) -> anyhow::Result<()> {
            let machine = self.get_machine(id).await?;
            assert_owned(
                crate::ownership::ResourceKind::Machine,
                id,
                &machine.name,
                &machine.labels,
                run_id,
            )
            .map_err(anyhow::Error::msg)?;
            self.log(format!("remove_machine {id}"));
            if self.fail_stop.lock().unwrap().as_deref() == Some(id) {
                anyhow::bail!("remove failed for {id}");
            }
            self.machines.lock().unwrap().retain(|m| m.id != id);
            Ok(())
        }
        async fn remove_point(&self, id: &str, run_id: &str) -> anyhow::Result<()> {
            let point = self.get_point(id).await?;
            assert_owned(
                crate::ownership::ResourceKind::Point,
                id,
                &point.name,
                &point.labels,
                run_id,
            )
            .map_err(anyhow::Error::msg)?;
            self.log(format!("remove_point {id}"));
            self.points.lock().unwrap().retain(|p| p.id != id);
            Ok(())
        }
        async fn remove_disk(&self, id: &str, run_id: &str) -> anyhow::Result<()> {
            let disk = self.get_disk(id).await?;
            assert_owned(
                crate::ownership::ResourceKind::Disk,
                id,
                &disk.name,
                &disk.labels,
                run_id,
            )
            .map_err(anyhow::Error::msg)?;
            self.log(format!("remove_disk {id}"));
            if *self.fail_disk.lock().unwrap() {
                anyhow::bail!("disk {id} is still held");
            }
            self.disks.lock().unwrap().retain(|d| d.id != id);
            Ok(())
        }
        async fn remove_network(&self, id: &str, run_id: &str) -> anyhow::Result<()> {
            let network = self.get_network(id).await?;
            assert_owned(
                crate::ownership::ResourceKind::Network,
                id,
                &network.name,
                &network.labels,
                run_id,
            )
            .map_err(anyhow::Error::msg)?;
            self.log(format!("remove_network {id}"));
            self.networks.lock().unwrap().retain(|n| n.id != id);
            Ok(())
        }
    }

    #[tokio::test]
    async fn cleanup_lists_then_deletes_only_owned_resources() {
        let fake = FakeCluster::seeded();
        let remaining = cleanup_run(&fake, "testrun1", true).await.unwrap();
        assert!(remaining.is_empty());
        let machines = fake.machines.lock().unwrap().clone();
        assert_eq!(machines.len(), 1);
        assert_eq!(machines[0].id, "m-foreign");
        let log = fake.log.lock().unwrap().clone();
        let first_list = log.iter().position(|e| e == "list_machines").unwrap();
        let first_delete = log
            .iter()
            .position(|e| e.starts_with("stop ") || e.starts_with("remove_"))
            .unwrap();
        assert!(first_list < first_delete);
        assert!(!log.iter().any(|e| e.contains("m-foreign")));
    }

    #[tokio::test]
    async fn list_only_deletes_nothing() {
        let fake = FakeCluster::seeded();
        cleanup_run(&fake, "testrun1", false).await.unwrap();
        assert_eq!(fake.machines.lock().unwrap().len(), 3);
        assert!(fake
            .log
            .lock()
            .unwrap()
            .iter()
            .all(|e| e.starts_with("list_")));
    }

    #[tokio::test]
    async fn drop_guard_cleans_owned_resources() {
        let fake = Arc::new(FakeCluster::seeded());
        {
            let _guard = CleanupGuard::new("testrun1".into(), fake.clone());
        }
        let machines = fake.machines.lock().unwrap().clone();
        assert_eq!(machines.len(), 1);
        assert_eq!(machines[0].id, "m-foreign");
        assert!(fake.points.lock().unwrap().is_empty());
        assert!(fake.disks.lock().unwrap().is_empty());
        assert!(fake.networks.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn leftover_disk_makes_cleanup_fail() {
        let fake = FakeCluster::seeded();
        *fake.fail_disk.lock().unwrap() = true;
        let err = cleanup_run(&fake, "testrun1", true).await.unwrap_err();
        assert!(err.to_string().contains("cleanup left resources"));
        assert!(!fake.disks.lock().unwrap().is_empty());
        let log = fake.log.lock().unwrap().clone();
        assert!(log.iter().filter(|e| e.starts_with("remove_disk")).count() >= 3);
    }

    #[tokio::test]
    async fn one_failed_machine_does_not_skip_the_rest() {
        let fake = FakeCluster::seeded();
        *fake.fail_stop.lock().unwrap() = Some("m-ours".into());
        let err = cleanup_run(&fake, "testrun1", true).await.unwrap_err();
        assert!(err.to_string().contains("cleanup left resources"));
        let log = fake.log.lock().unwrap().clone();
        assert!(log.iter().any(|e| e == "stop m-ours"));
        assert!(log.iter().any(|e| e == "stop m-second"));
        assert!(log.iter().any(|e| e == "remove_machine m-second"));
        let machines = fake.machines.lock().unwrap().clone();
        assert!(machines.iter().any(|m| m.id == "m-ours"));
        assert!(machines.iter().all(|m| m.id != "m-second"));
        assert!(machines.iter().any(|m| m.id == "m-foreign"));
    }
}
