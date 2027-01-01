//! Live virtax SDK client. This is the only module that holds the connected
//! SDK client. [`crate::connect::connect`] is the only function that opens it.
//! Every mutating call talks only to that client.

use std::time::Duration;

use anyhow::{bail, Context, Result};
use tokio_stream::StreamExt;
use virtax::{
    Arrival, Block, Bytes, Client, Egress, Exec, Machine, Member, Net, Phase, PointState, Size,
    Typed, Written,
};

use crate::cluster::{
    ClusterApi, CreateMachine, DiskInfo, HostServiceInfo, MachineInfo, NetworkInfo, NodeMemory,
    PointInfo,
};
use crate::config::{name_prefix, LABEL_ROLE, LABEL_RUN};
use crate::connect;
use crate::ownership::{
    assert_create_name, assert_created, assert_owned, belongs_to_run, ResourceKind,
};

pub struct LiveCluster {
    client: Client,
}

impl LiveCluster {
    /// Connect using env vars or the vx session file. Never logs the secret.
    pub async fn connect() -> Result<Self> {
        Ok(Self {
            client: connect::connect().await?,
        })
    }

    fn labels(run_id: &str, role: &str) -> [(String, String); 2] {
        [
            (LABEL_RUN.to_owned(), run_id.to_owned()),
            (LABEL_ROLE.to_owned(), role.to_owned()),
        ]
    }

    async fn require_owned_machine(&self, id: &str, run_id: &str) -> Result<MachineInfo> {
        let machine = self.get_machine(id).await?;
        assert_owned(
            ResourceKind::Machine,
            id,
            &machine.name,
            &machine.labels,
            run_id,
        )
        .map_err(anyhow::Error::msg)?;
        Ok(machine)
    }
}

fn confirm_created(
    kind: ResourceKind,
    id: &str,
    name: &str,
    labels: &std::collections::BTreeMap<String, String>,
    run_id: &str,
) -> Result<()> {
    assert_created(kind, id, name, labels, run_id).map_err(anyhow::Error::msg)
}

fn confirm_create_name(name: &str, run_id: &str) -> Result<()> {
    assert_create_name(name, run_id).map_err(anyhow::Error::msg)?;
    if !name.starts_with(&name_prefix(run_id)) {
        bail!("name {name} is missing run-id prefix");
    }
    Ok(())
}

fn machine_info(machine: Machine) -> MachineInfo {
    let addresses = machine
        .shape
        .nets()
        .filter_map(|net| net.address.clone())
        .collect();
    MachineInfo {
        id: machine.id.to_string(),
        name: machine.name,
        labels: machine.labels,
        phase: machine.phase.to_string(),
        worker: machine.on.map(|n| n.to_string()),
        addresses,
        memory_bytes: machine.shape.memory.get(),
    }
}

async fn arrived(arrival: Arrival, what: &str) -> Result<Machine> {
    match arrival {
        Arrival::Arrived(machine) => Ok(machine),
        Arrival::CalledOff { why, .. } => bail!("{what} was called off: {why}"),
        Arrival::Overtaken(machine) => {
            bail!("{what} was overtaken; machine is now {}", machine.wanted)
        }
    }
}

#[async_trait::async_trait]
impl ClusterApi for LiveCluster {
    fn mutations(&self) -> usize {
        0
    }

    fn calls(&self) -> Vec<String> {
        Vec::new()
    }

    async fn version(&self) -> Result<String> {
        let version = self.client.version().await?;
        Ok(format!("{} rules {}", version.build, version.rules))
    }

    async fn nodes(&self) -> Result<Vec<NodeMemory>> {
        let nodes = self.client.nodes().await?;
        let mut out = Vec::new();
        for control in nodes.controls {
            out.push(NodeMemory {
                name: control.name.to_string(),
                address: control.at,
                kind: "control".into(),
                memory_in_use: None,
                memory_given: None,
                memory_total: control.memory_total.map(|b| b.get()),
            });
        }
        for member in nodes.members {
            match member {
                Member::Worker(worker) => out.push(NodeMemory {
                    name: worker.name.to_string(),
                    address: worker.at,
                    kind: "worker".into(),
                    memory_in_use: worker.memory_in_use.map(|b| b.get()),
                    memory_given: worker.memory_given.map(|b| b.get()),
                    memory_total: worker.memory_total.map(|b| b.get()),
                }),
                Member::Ingress(ingress) => out.push(NodeMemory {
                    name: ingress.name.to_string(),
                    address: ingress.at,
                    kind: "ingress".into(),
                    memory_in_use: None,
                    memory_given: None,
                    memory_total: ingress.memory_total.map(|b| b.get()),
                }),
                _ => {}
            }
        }
        Ok(out)
    }

    async fn host_services(&self) -> Result<Vec<HostServiceInfo>> {
        Ok(self
            .client
            .host_services()
            .list()
            .await?
            .into_iter()
            .map(|svc| HostServiceInfo {
                name: svc.name,
                at: svc.at,
            })
            .collect())
    }

    async fn totals_memory_used(&self) -> Result<u64> {
        Ok(self.client.totals().await?.memory_used.get())
    }

    async fn create_network(&self, name: &str, run_id: &str, role: &str) -> Result<NetworkInfo> {
        confirm_create_name(name, run_id)?;
        let mut builder = self.client.networks().create().name(name);
        for (k, v) in Self::labels(run_id, role) {
            builder = builder.label(k, v);
        }
        let network = builder.await?;
        let info = NetworkInfo {
            id: network.id.to_string(),
            name: network.name,
            labels: network.labels,
        };
        confirm_created(
            ResourceKind::Network,
            &info.id,
            &info.name,
            &info.labels,
            run_id,
        )?;
        Ok(info)
    }

    async fn create_boot_disk(
        &self,
        name: &str,
        image: &str,
        run_id: &str,
        role: &str,
    ) -> Result<DiskInfo> {
        confirm_create_name(name, run_id)?;
        let mut builder = self.client.disks().from_image(image).name(name);
        for (k, v) in Self::labels(run_id, role) {
            builder = builder.label(k, v);
        }
        let disk = builder.wait().await?;
        let info = DiskInfo {
            id: disk.id.to_string(),
            name: disk.name,
            labels: disk.labels,
        };
        confirm_created(
            ResourceKind::Disk,
            &info.id,
            &info.name,
            &info.labels,
            run_id,
        )?;
        Ok(info)
    }

    async fn copy_disk(
        &self,
        source: &str,
        name: &str,
        run_id: &str,
        role: &str,
    ) -> Result<DiskInfo> {
        confirm_create_name(name, run_id)?;
        let mut builder = self.client.disk(source).copy().name(name);
        for (k, v) in Self::labels(run_id, role) {
            builder = builder.label(k, v);
        }
        let disk = builder.wait().await?;
        let info = DiskInfo {
            id: disk.id.to_string(),
            name: disk.name,
            labels: disk.labels,
        };
        confirm_created(
            ResourceKind::Disk,
            &info.id,
            &info.name,
            &info.labels,
            run_id,
        )?;
        Ok(info)
    }

    async fn create_machine(&self, spec: CreateMachine, run_id: &str) -> Result<MachineInfo> {
        confirm_create_name(&spec.name, run_id)?;
        let egress = if spec.egress_nothing {
            Egress::Nothing
        } else {
            Egress::Everything
        };
        let net = Net::new("eth0", spec.network.as_str()).egress(egress);
        let machine = if let Some(point) = spec.point.as_deref() {
            let mut builder = self
                .client
                .machines()
                .create_from_point(point, spec.boot_disk.as_str())
                .name(&spec.name)
                .net(net);
            for (k, v) in Self::labels(run_id, &spec.role) {
                builder = builder.label(k, v);
            }
            if let Some(data) = spec.data_disk.as_deref() {
                builder = builder.block(Block::new("data", data).mount_at("/data"));
            }
            arrived(builder.wait().await?, "start from point").await?
        } else {
            let size = Size::new(spec.cpus, Bytes::gib(spec.memory_gib));
            let mut builder = self
                .client
                .machines()
                .create_oci(spec.boot_disk.as_str(), size)
                .name(&spec.name)
                .command(["sleep", "infinity"])
                .net(net);
            for (k, v) in Self::labels(run_id, &spec.role) {
                builder = builder.label(k, v);
            }
            if let Some(data) = spec.data_disk.as_deref() {
                builder = builder.block(Block::new("data", data).mount_at("/data"));
            }
            arrived(builder.wait().await?, "start machine").await?
        };
        let info = machine_info(machine);
        confirm_created(
            ResourceKind::Machine,
            &info.id,
            &info.name,
            &info.labels,
            run_id,
        )?;
        Ok(info)
    }

    async fn capture_point(&self, machine_id: &str, name: &str, run_id: &str) -> Result<PointInfo> {
        confirm_create_name(name, run_id)?;
        self.require_owned_machine(machine_id, run_id).await?;
        let mut builder = self.client.machine(machine_id).capture().name(name);
        for (k, v) in Self::labels(run_id, "point") {
            builder = builder.label(k, v);
        }
        let point = builder.wait().await?;
        if let PointState::Failed { why } = point.state {
            bail!("point {} failed: {why}", point.id);
        }
        let info = PointInfo {
            id: point.id.to_string(),
            name: point.name,
            labels: point.labels,
        };
        confirm_created(
            ResourceKind::Point,
            &info.id,
            &info.name,
            &info.labels,
            run_id,
        )?;
        Ok(info)
    }

    async fn point_boot_disk(&self, point_id: &str, name: &str, run_id: &str) -> Result<DiskInfo> {
        confirm_create_name(name, run_id)?;
        let point = self.get_point(point_id).await?;
        assert_owned(
            ResourceKind::Point,
            point_id,
            &point.name,
            &point.labels,
            run_id,
        )
        .map_err(anyhow::Error::msg)?;
        // Copy with our name and labels at create time. Do not use
        // PointHandle::boot_disk(), which copies first and would leave an
        // unlabeled disk if a later rename failed.
        let ready = self.client.point(point_id).ready().await?;
        let boot = ready
            .disk("boot")
            .ok_or_else(|| anyhow::anyhow!("point {point_id} has no boot disk"))?;
        self.copy_disk(boot.as_ref(), name, run_id, "fork-boot")
            .await
    }

    async fn get_machine(&self, id: &str) -> Result<MachineInfo> {
        Ok(machine_info(self.client.machine(id).get().await?))
    }

    async fn get_point(&self, id: &str) -> Result<PointInfo> {
        let point = self.client.point(id).get().await?;
        Ok(PointInfo {
            id: point.id.to_string(),
            name: point.name,
            labels: point.labels,
        })
    }

    async fn get_disk(&self, id: &str) -> Result<DiskInfo> {
        let disk = self.client.disk(id).get().await?;
        Ok(DiskInfo {
            id: disk.id.to_string(),
            name: disk.name,
            labels: disk.labels,
        })
    }

    async fn get_network(&self, id: &str) -> Result<NetworkInfo> {
        let network = self.client.network(id).get().await?;
        Ok(NetworkInfo {
            id: network.id.to_string(),
            name: network.name,
            labels: network.labels,
        })
    }

    async fn list_machines(&self, run_id: &str) -> Result<Vec<MachineInfo>> {
        let machines = self
            .client
            .machines()
            .list()
            .label(LABEL_RUN, run_id)
            .await?;
        Ok(machines
            .into_iter()
            .filter(|m| belongs_to_run(&m.name, &m.labels, run_id))
            .map(machine_info)
            .collect())
    }

    async fn list_points(&self, run_id: &str) -> Result<Vec<PointInfo>> {
        let points = self.client.points().list().label(LABEL_RUN, run_id).await?;
        Ok(points
            .into_iter()
            .filter(|p| belongs_to_run(&p.name, &p.labels, run_id))
            .map(|p| PointInfo {
                id: p.id.to_string(),
                name: p.name,
                labels: p.labels,
            })
            .collect())
    }

    async fn list_disks(&self, run_id: &str) -> Result<Vec<DiskInfo>> {
        let disks = self.client.disks().list().label(LABEL_RUN, run_id).await?;
        Ok(disks
            .into_iter()
            .filter(|d| belongs_to_run(&d.name, &d.labels, run_id))
            .map(|d| DiskInfo {
                id: d.id.to_string(),
                name: d.name,
                labels: d.labels,
            })
            .collect())
    }

    async fn list_networks(&self, run_id: &str) -> Result<Vec<NetworkInfo>> {
        let networks = self
            .client
            .networks()
            .list()
            .label(LABEL_RUN, run_id)
            .await?;
        Ok(networks
            .into_iter()
            .filter(|n| belongs_to_run(&n.name, &n.labels, run_id))
            .map(|n| NetworkInfo {
                id: n.id.to_string(),
                name: n.name,
                labels: n.labels,
            })
            .collect())
    }

    async fn write_file(
        &self,
        machine_id: &str,
        path: &str,
        bytes: &[u8],
        mode: u32,
        run_id: &str,
    ) -> Result<()> {
        self.require_owned_machine(machine_id, run_id).await?;
        let chunks: Vec<Vec<u8>> = bytes.chunks(1024 * 1024).map(|c| c.to_vec()).collect();
        self.client
            .machine(machine_id)
            .fs()
            .user("root")
            .write(
                path,
                tokio_stream::iter(chunks),
                Some(mode),
                Some(Bytes::new(bytes.len() as u64)),
            )
            .await
            .with_context(|| format!("write {path} into {machine_id}"))?;
        Ok(())
    }

    async fn exec(
        &self,
        machine_id: &str,
        args: &[&str],
        keep: bool,
        timeout_secs: u64,
        run_id: &str,
    ) -> Result<(i32, String)> {
        self.require_owned_machine(machine_id, run_id).await?;
        let mut exec = Exec::new(args.iter().copied()).user("root");
        if timeout_secs > 0 {
            exec = exec.timeout(Duration::from_secs(timeout_secs));
        }
        if keep {
            exec = exec
                .keep()
                .name(format!("keep-{}", args.first().unwrap_or(&"cmd")));
        }
        let mut stream = self
            .client
            .machine(machine_id)
            .exec(exec, tokio_stream::iter([Typed::End]))
            .await?;
        if keep {
            // Leave the command running; drain the stream in the background.
            tokio::spawn(async move { while stream.next().await.is_some() {} });
            return Ok((0, "kept".into()));
        }
        let mut output = Vec::new();
        let mut code = 0;
        while let Some(item) = stream.next().await {
            match item? {
                Written::Output(bytes) | Written::Errors(bytes) => output.extend(bytes),
                Written::Exited(virtax::Ended::Code(c)) => code = c,
                Written::Exited(virtax::Ended::Signal(sig)) => {
                    bail!("command ended by signal {sig}")
                }
                _ => {}
            }
        }
        Ok((code, String::from_utf8_lossy(&output).into_owned()))
    }

    async fn stop_machine(&self, id: &str, run_id: &str) -> Result<()> {
        let machine = self.get_machine(id).await?;
        assert_owned(
            ResourceKind::Machine,
            id,
            &machine.name,
            &machine.labels,
            run_id,
        )
        .map_err(anyhow::Error::msg)?;
        if machine.phase != Phase::Stopped.to_string() {
            let _ = arrived(
                self.client.machine(id).stop().force().wait().await?,
                "stop machine",
            )
            .await?;
        }
        Ok(())
    }

    async fn remove_machine(&self, id: &str, run_id: &str) -> Result<()> {
        let machine = self.get_machine(id).await?;
        assert_owned(
            ResourceKind::Machine,
            id,
            &machine.name,
            &machine.labels,
            run_id,
        )
        .map_err(anyhow::Error::msg)?;
        // Leave disks in place. Cleanup deletes leftover disks only after
        // `remove_disk` re-checks the run id. That keeps every disk delete
        // on the guarded path.
        self.client.machine(id).remove().await?;
        Ok(())
    }

    async fn remove_point(&self, id: &str, run_id: &str) -> Result<()> {
        let point = self.get_point(id).await?;
        assert_owned(ResourceKind::Point, id, &point.name, &point.labels, run_id)
            .map_err(anyhow::Error::msg)?;
        self.client.point(id).remove().await?;
        Ok(())
    }

    async fn remove_disk(&self, id: &str, run_id: &str) -> Result<()> {
        let disk = self.get_disk(id).await?;
        assert_owned(ResourceKind::Disk, id, &disk.name, &disk.labels, run_id)
            .map_err(anyhow::Error::msg)?;
        self.client.disk(id).remove().await?;
        Ok(())
    }

    async fn remove_network(&self, id: &str, run_id: &str) -> Result<()> {
        let network = self.get_network(id).await?;
        assert_owned(
            ResourceKind::Network,
            id,
            &network.name,
            &network.labels,
            run_id,
        )
        .map_err(anyhow::Error::msg)?;
        self.client.network(id).remove().await?;
        Ok(())
    }
}
