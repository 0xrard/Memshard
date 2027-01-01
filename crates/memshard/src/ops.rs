//! Live control-plane operations. Every mutation is labelled and ownership-checked.

use std::path::Path;
use std::sync::Arc;

use anyhow::{bail, Context, Result};
use memshard_killtest::cleanup::{cleanup_run, CleanupGuard};
use memshard_killtest::cluster::{ClusterApi, CreateMachine};
use memshard_killtest::config::{self, boot_disk_bytes, resolve_guest_bin, validate_run_id};
use memshard_killtest::live::LiveCluster;

use crate::cli::{Cli, Command, DiagCommand, IndexCommand, TenantCommand};
use crate::guest;
use crate::hold;
use crate::measure;
use crate::overlay;
use crate::state::{validate_tenant_name, GenerationState, TenantRecord};
use crate::token;

pub async fn dispatch(cli: Cli) -> Result<()> {
    crate::guest::set_ingest_trim(cli.ingest_trim && !cli.no_ingest_trim);
    match &cli.command {
        Command::Index {
            command: IndexCommand::Build { .. },
        } => index_build(&cli).await.map(|_| ()),
        Command::Tenant {
            command: TenantCommand::Add { name },
        } => tenant_add(&cli, name).await,
        Command::Tenant {
            command: TenantCommand::Rm { name },
        } => tenant_rm(&cli, name).await,
        Command::Tenant {
            command: TenantCommand::Ls,
        } => tenant_ls(&cli).await,
        Command::Tenant {
            command: TenantCommand::Ingest { name, file },
        } => tenant_ingest(&cli, name, file).await,
        Command::Tenant {
            command: TenantCommand::Fork { src, dst },
        } => tenant_fork(&cli, src, dst).await,
        Command::Query { tenant, q, n } => {
            let body = query_tenant(&cli, tenant, q, *n).await?;
            print!("{body}");
            if !body.ends_with('\n') {
                println!();
            }
            Ok(())
        }
        Command::Serve {
            listen,
            idle_secs,
            no_auth,
        } => crate::router::serve(&cli, listen, *idle_secs, *no_auth).await,
        Command::Status => status(&cli).await,
        Command::Down { list_only } => down(&cli, *list_only).await,
        Command::Bench { .. } => crate::bench::run(&cli).await,
        Command::Refresh { dataset_gib, .. } => refresh(&cli, *dataset_gib).await,
        Command::Upgrade { .. } => crate::refresh::upgrade_generation(&cli).await,
        Command::Rollback { .. } => crate::rollback::rollback_generation(&cli).await,
        Command::Diag {
            command: DiagCommand::Mem { tenant, step },
        } => diag_mem(&cli, tenant, step).await,
    }
}

async fn connect_live() -> Result<Arc<LiveCluster>> {
    Ok(Arc::new(LiveCluster::connect().await?))
}

fn resource(run_id: &str, role: &str) -> String {
    format!("{}{role}", config::name_prefix(run_id))
}

struct IndexBuildSpec<'a> {
    cli: &'a Cli,
    run_id: &'a str,
    dataset_bytes: u64,
    memory_gib: u64,
    cpus: u32,
    image: &'a str,
    guest_bytes: &'a [u8],
}

pub async fn index_build(cli: &Cli) -> Result<String> {
    let Command::Index {
        command:
            IndexCommand::Build {
                dataset_gib,
                memory_gib,
                cpus,
                image,
            },
    } = &cli.command
    else {
        unreachable!()
    };
    let run_id = match &cli.run_id {
        Some(id) => validate_run_id(id)?,
        None => config::new_run_id(),
    };
    println!("run id: {run_id}");
    let guest_bin = resolve_guest_bin(cli.guest_bin.clone())?;
    let guest_bytes = std::fs::read(&guest_bin)
        .with_context(|| format!("read guest binary {}", guest_bin.display()))?;
    let dataset_bytes = (*dataset_gib * 1024.0 * 1024.0 * 1024.0) as u64;
    let cluster = connect_live().await?;
    let guard = CleanupGuard::new(run_id.clone(), cluster.clone());
    let spec = IndexBuildSpec {
        cli,
        run_id: &run_id,
        dataset_bytes,
        memory_gib: *memory_gib,
        cpus: *cpus,
        image,
        guest_bytes: &guest_bytes,
    };
    let result = index_build_inner(cluster.as_ref(), &spec).await;
    match result {
        Ok(()) => {
            guard.disarm();
            Ok(run_id)
        }
        Err(err) => {
            eprintln!("index build failed; cleaning run {run_id}");
            let _ = cleanup_run(cluster.as_ref(), &run_id, true).await;
            guard.disarm();
            Err(err)
        }
    }
}

async fn index_build_inner(cluster: &dyn ClusterApi, spec: &IndexBuildSpec<'_>) -> Result<()> {
    measure::require_capacity(cluster, spec.memory_gib, "loader").await?;
    let before_used = measure::sum_used(&cluster.nodes().await?);

    let net = cluster
        .create_network(&resource(spec.run_id, "net-loader"), spec.run_id, "loader")
        .await?;
    let disk = cluster
        .create_boot_disk(
            &resource(spec.run_id, "boot-loader"),
            spec.image,
            spec.run_id,
            "loader",
        )
        .await?;
    let disk = cluster
        .grow_disk(&disk.id, boot_disk_bytes(spec.dataset_bytes), spec.run_id)
        .await?;
    let loader = cluster
        .create_machine(
            CreateMachine {
                name: resource(spec.run_id, "loader"),
                role: "loader".into(),
                boot_disk: disk.id.clone(),
                data_disk: None,
                network: net.id.clone(),
                point: None,
                cpus: spec.cpus,
                memory_gib: spec.memory_gib,
                egress_nothing: true,
            },
            spec.run_id,
        )
        .await?;
    guest::install_guest(cluster, &loader.id, spec.guest_bytes, spec.run_id).await?;
    guest::require_guest_space(cluster, &loader.id, spec.dataset_bytes, spec.run_id).await?;
    guest::prepare_index(cluster, &loader.id, spec.dataset_bytes, spec.run_id).await?;
    guest::start_server(cluster, &loader.id, spec.run_id).await?;
    let cold = guest::health_timeout_secs(
        guest::HealthKind::Cold,
        spec.cli.cold_health_secs,
        spec.cli.warm_health_secs,
    );
    guest::wait_health(cluster, &loader.id, spec.run_id, cold).await?;
    let rss = guest::loaded_rss_kb(cluster, &loader.id, spec.run_id).await?;
    println!("loaded index RSS: {rss} KiB");
    let after_load = measure::sum_used(&cluster.nodes().await?);
    let loaded_delta = measure::worker_delta(before_used, after_load);
    let loaded_vm_bytes = if loaded_delta > 0 {
        loaded_delta
    } else {
        rss.saturating_mul(1024)
    };
    println!("one loaded VM host delta: {loaded_vm_bytes} bytes");

    let generation = 1;
    let point = cluster
        .capture_point(
            &loader.id,
            &resource(spec.run_id, &format!("point-g{generation}")),
            spec.run_id,
        )
        .await?;
    let index_disk = cluster
        .point_boot_disk(
            &point.id,
            &resource(spec.run_id, &format!("index-g{generation}")),
            spec.run_id,
        )
        .await?;

    cluster.stop_machine(&loader.id, spec.run_id).await?;
    cluster.remove_machine(&loader.id, spec.run_id).await?;
    cluster.remove_disk(&disk.id, spec.run_id).await?;
    cluster.remove_network(&net.id, spec.run_id).await?;

    let state = GenerationState {
        run_id: spec.run_id.to_owned(),
        generation,
        point_id: point.id,
        point_name: point.name,
        dataset_bytes: spec.dataset_bytes,
        memory_gib: spec.memory_gib,
        cpus: spec.cpus,
        image: spec.image.to_owned(),
        loaded_rss_kb: rss,
        loaded_vm_bytes,
        index_disk_id: Some(index_disk.id),
        tenants: Default::default(),
        previous: None,
    };
    state.save(&spec.cli.state_dir)?;
    println!(
        "generation {} point {} ready; loader deleted",
        state.generation, state.point_id
    );
    Ok(())
}

async fn tenant_add(cli: &Cli, name: &str) -> Result<()> {
    let name = validate_tenant_name(name)?;
    let mut state = GenerationState::load(&cli.state_dir)?;
    if state.tenants.contains_key(&name) {
        bail!("tenant {name} already exists");
    }
    let cluster = connect_live().await?;
    let mut record =
        start_tenant(cluster.as_ref(), &state, &name, &name, cli.warm_health_secs).await?;
    let plaintext = token::mint()?;
    record.token_hash = token::hash_token(&plaintext);
    state.tenants.insert(name.clone(), record);
    state.save(&cli.state_dir)?;
    println!("tenant {name} ready");
    println!("token: {plaintext}");
    println!("store this token now; only a hash is kept in state");
    Ok(())
}

pub fn replacement_resource_key(logical_name: &str, generation: u32) -> String {
    format!("{logical_name}-g{generation}")
}

pub async fn start_tenant(
    cluster: &dyn ClusterApi,
    state: &GenerationState,
    logical_name: &str,
    resource_key: &str,
    warm_health_secs: u64,
) -> Result<TenantRecord> {
    let run_id = &state.run_id;
    measure::require_capacity(cluster, state.memory_gib, &format!("tenant {logical_name}")).await?;
    let net = cluster
        .create_network(
            &resource(run_id, &format!("net-{resource_key}")),
            run_id,
            "tenant",
        )
        .await?;
    let boot = cluster
        .point_boot_disk(
            &state.point_id,
            &resource(run_id, &format!("boot-{resource_key}")),
            run_id,
        )
        .await?;
    let started = std::time::Instant::now();
    let machine = cluster
        .create_machine(
            CreateMachine {
                name: resource(run_id, &format!("t-{resource_key}")),
                role: "tenant".into(),
                boot_disk: boot.id.clone(),
                data_disk: None,
                network: net.id.clone(),
                point: Some(state.point_id.clone()),
                cpus: state.cpus,
                memory_gib: state.memory_gib,
                egress_nothing: true,
            },
            run_id,
        )
        .await?;
    let warm = guest::health_timeout_secs(
        guest::HealthKind::Warm,
        guest::DEFAULT_COLD_HEALTH_SECS,
        warm_health_secs,
    );
    guest::wait_health(cluster, &machine.id, run_id, warm).await?;
    println!(
        "tenant {logical_name} started in {} ms",
        started.elapsed().as_millis()
    );
    Ok(TenantRecord {
        name: logical_name.to_owned(),
        machine_id: machine.id,
        machine_name: machine.name,
        network_id: net.id,
        boot_disk_id: boot.id,
        generation: state.generation,
        ready: true,
        hibernated: false,
        last_query_unix: now_unix(),
        token_hash: String::new(),
        private_docs: 0,
    })
}

fn now_unix() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

pub async fn ensure_awake(
    cluster: &dyn ClusterApi,
    state: &mut GenerationState,
    tenant: &str,
) -> Result<()> {
    let record = state
        .tenants
        .get(tenant)
        .cloned()
        .with_context(|| format!("unknown tenant {tenant}"))?;
    let phase = cluster
        .get_machine(&record.machine_id)
        .await
        .map(|m| m.phase)
        .unwrap_or_default();
    if record.hibernated || phase == "hibernated" {
        cluster
            .wake_machine(&record.machine_id, &state.run_id)
            .await?;
        guest::wait_health(
            cluster,
            &record.machine_id,
            &state.run_id,
            guest::DEFAULT_WARM_HEALTH_SECS,
        )
        .await?;
        if let Some(live) = state.tenants.get_mut(tenant) {
            live.hibernated = false;
        }
    }
    Ok(())
}

pub async fn hibernate_idle(
    cluster: &dyn ClusterApi,
    state: &mut GenerationState,
    idle_secs: u64,
) -> Result<usize> {
    if idle_secs == 0 {
        return Ok(0);
    }
    let now = now_unix();
    let mut n = 0;
    let names: Vec<String> = state.tenants.keys().cloned().collect();
    for name in names {
        let Some(record) = state.tenants.get(&name).cloned() else {
            continue;
        };
        if record.hibernated {
            continue;
        }
        if record.last_query_unix == 0 || now.saturating_sub(record.last_query_unix) < idle_secs {
            continue;
        }
        cluster
            .hibernate_machine(&record.machine_id, &state.run_id)
            .await?;
        if let Some(live) = state.tenants.get_mut(&name) {
            live.hibernated = true;
        }
        n += 1;
        println!("tenant {name} hibernated after {idle_secs}s idle");
    }
    Ok(n)
}

async fn tenant_rm(cli: &Cli, name: &str) -> Result<()> {
    let name = validate_tenant_name(name)?;
    let mut state = GenerationState::load(&cli.state_dir)?;
    let Some(tenant) = state.tenants.remove(&name) else {
        bail!("tenant {name} is not in state");
    };
    let cluster = connect_live().await?;
    remove_tenant(cluster.as_ref(), &state.run_id, &tenant).await?;
    state.save(&cli.state_dir)?;
    println!("tenant {name} removed");
    Ok(())
}

pub async fn remove_tenant(
    cluster: &dyn ClusterApi,
    run_id: &str,
    tenant: &TenantRecord,
) -> Result<()> {
    cluster.stop_machine(&tenant.machine_id, run_id).await?;
    cluster.remove_machine(&tenant.machine_id, run_id).await?;
    cluster.remove_disk(&tenant.boot_disk_id, run_id).await?;
    cluster.remove_network(&tenant.network_id, run_id).await?;
    Ok(())
}

async fn tenant_ls(cli: &Cli) -> Result<()> {
    let state = GenerationState::load(&cli.state_dir)?;
    if state.tenants.is_empty() {
        println!("no tenants");
        return Ok(());
    }
    let cluster = connect_live().await?;
    for tenant in state.tenants.values() {
        let private_docs = overlay::private_count(
            cluster.as_ref(),
            &tenant.machine_id,
            &state.run_id,
            cli.warm_health_secs,
        )
        .await
        .unwrap_or(tenant.private_docs);
        println!(
            "{}  machine={}  generation={}  ready={}  private_docs={private_docs}",
            tenant.name, tenant.machine_id, tenant.generation, tenant.ready
        );
    }
    Ok(())
}

pub async fn query_tenant(cli: &Cli, tenant: &str, q: &str, n: u32) -> Result<String> {
    let tenant = validate_tenant_name(tenant)?;
    let mut state = GenerationState::load(&cli.state_dir)?;
    let cluster = connect_live().await?;
    ensure_awake(cluster.as_ref(), &mut state, &tenant).await?;
    let record = state
        .tenants
        .get(&tenant)
        .cloned()
        .with_context(|| format!("unknown tenant {tenant}"))?;
    let warm = guest::health_timeout_secs(
        guest::HealthKind::Warm,
        cli.cold_health_secs,
        cli.warm_health_secs,
    );
    let body = guest::query_once(
        cluster.as_ref(),
        &record.machine_id,
        q,
        n,
        &state.run_id,
        warm,
    )
    .await?;
    let mut hibernated = std::collections::BTreeMap::new();
    hibernated.insert(tenant.clone(), false);
    let mut last_query = std::collections::BTreeMap::new();
    last_query.insert(tenant, now_unix());
    GenerationState::merge_runtime_fields(&cli.state_dir, &hibernated, &last_query)?;
    Ok(body)
}

async fn status(cli: &Cli) -> Result<()> {
    let state = GenerationState::load(&cli.state_dir)?;
    let cluster = connect_live().await?;
    println!("run id: {}", state.run_id);
    println!(
        "generation {} point {} ({})",
        state.generation, state.point_id, state.point_name
    );
    println!("loaded index RSS: {} KiB", state.loaded_rss_kb);
    println!("one loaded VM: {} bytes", state.loaded_vm_bytes);
    println!("tenants: {}", state.tenants.len());
    for tenant in state.tenants.values() {
        let phase = cluster
            .get_machine(&tenant.machine_id)
            .await
            .map(|m| m.phase)
            .unwrap_or_else(|_| "missing".into());
        let private_docs = overlay::private_count(
            cluster.as_ref(),
            &tenant.machine_id,
            &state.run_id,
            cli.warm_health_secs,
        )
        .await
        .unwrap_or(tenant.private_docs);
        println!(
            "  {}  {}  {phase}  hibernated={}  private_docs={private_docs}",
            tenant.name, tenant.machine_id, tenant.hibernated
        );
    }
    let nodes = cluster.nodes().await?;
    for node in nodes.iter().filter(|n| n.kind == "worker") {
        println!(
            "worker {} memory_in_use={:?} memory_total={:?}",
            node.name, node.memory_in_use, node.memory_total
        );
    }
    Ok(())
}

async fn down(cli: &Cli, list_only: bool) -> Result<()> {
    let run_id = if let Some(id) = &cli.run_id {
        validate_run_id(id)?
    } else {
        GenerationState::load(&cli.state_dir)?.run_id
    };
    let cluster = connect_live().await?;
    let remaining = cleanup_run(cluster.as_ref(), &run_id, !list_only).await?;
    if !list_only {
        let path = GenerationState::path(&cli.state_dir);
        if path.exists() {
            std::fs::remove_file(&path)?;
        }
        if !remaining.is_empty() {
            bail!("cleanup left resources for run id {run_id}");
        }
    }
    Ok(())
}

async fn tenant_ingest(cli: &Cli, name: &str, file: &std::path::Path) -> Result<()> {
    let name = validate_tenant_name(name)?;
    let direct = hold::admit_write(&cli.state_dir, &name)?;
    if direct.is_none() {
        let jsonl = std::fs::read(file).with_context(|| format!("read {}", file.display()))?;
        let id = hold::enqueue(&cli.state_dir, &name, &String::from_utf8_lossy(&jsonl))?;
        let done = hold::wait_done(
            &cli.state_dir,
            &name,
            &id,
            std::time::Duration::from_secs(hold::HOLD_SECS),
        )
        .await?;
        if let Some(err) = done.error {
            bail!("held ingest failed: {err}");
        }
        println!("tenant {name} ingest held then applied");
        return Ok(());
    }
    let mut state = GenerationState::load(&cli.state_dir)?;
    let cluster = connect_live().await?;
    ensure_awake(cluster.as_ref(), &mut state, &name).await?;
    state = GenerationState::load(&cli.state_dir)?;
    let record = state
        .tenants
        .get(&name)
        .cloned()
        .with_context(|| format!("unknown tenant {name}"))?;
    let export = overlay::ingest_path(
        cluster.as_ref(),
        &record.machine_id,
        file,
        &state.run_id,
        cli.warm_health_secs,
    )
    .await?;
    drop(direct);
    if let Some(live) = state.tenants.get_mut(&name) {
        live.private_docs = export.count;
    }
    state.save(&cli.state_dir)?;
    println!(
        "tenant {name} private_docs={} checksum={}",
        export.count, export.checksum
    );
    Ok(())
}

async fn refresh(cli: &Cli, dataset_gib: f64) -> Result<()> {
    crate::refresh::refresh_generation(cli, dataset_gib).await
}

async fn tenant_fork(cli: &Cli, src: &str, dst: &str) -> Result<()> {
    let src = validate_tenant_name(src)?;
    let dst = validate_tenant_name(dst)?;
    if src == dst {
        bail!("tenant fork needs two different names");
    }
    let started = std::time::Instant::now();
    let mut state = GenerationState::load(&cli.state_dir)?;
    let src_record = state
        .tenants
        .get(&src)
        .cloned()
        .with_context(|| format!("unknown tenant {src}"))?;
    if state.tenants.contains_key(&dst) {
        bail!("tenant {dst} already exists");
    }
    let cluster = connect_live().await?;
    ensure_awake(cluster.as_ref(), &mut state, &src).await?;
    let exported = overlay::export_private(
        cluster.as_ref(),
        &src_record.machine_id,
        &state.run_id,
        cli.warm_health_secs,
    )
    .await?;
    let mut record =
        start_tenant(cluster.as_ref(), &state, &dst, &dst, cli.warm_health_secs).await?;
    if exported.count > 0 {
        if let Err(err) = overlay::ingest_bytes(
            cluster.as_ref(),
            &record.machine_id,
            exported.jsonl.as_bytes(),
            &state.run_id,
            cli.warm_health_secs,
        )
        .await
        {
            let _ = remove_tenant(cluster.as_ref(), &state.run_id, &record).await;
            return Err(err.context(format!("private copy from {src} to {dst} failed")));
        }
    }
    let verified = overlay::export_private(
        cluster.as_ref(),
        &record.machine_id,
        &state.run_id,
        cli.warm_health_secs,
    )
    .await?;
    if let Err(err) = overlay::verify_rebase(&exported, &verified) {
        let _ = remove_tenant(cluster.as_ref(), &state.run_id, &record).await;
        return Err(err.context(format!(
            "tenant fork verification failed for {dst}; {src} left untouched"
        )));
    }
    let plaintext = token::mint()?;
    record.token_hash = token::hash_token(&plaintext);
    record.private_docs = verified.count;
    state.tenants.insert(dst.clone(), record);
    state.save(&cli.state_dir)?;
    println!(
        "tenant {dst} ready in {} ms from {src}; private_docs={} checksum={}",
        started.elapsed().as_millis(),
        verified.count,
        verified.checksum
    );
    println!("token: {plaintext}");
    println!("store this token now; only a hash is kept in state");
    println!("source tenant {src} was left untouched");
    Ok(())
}

async fn diag_mem(cli: &Cli, tenant: &str, step: &str) -> Result<()> {
    let tenant = validate_tenant_name(tenant)?;
    let mut state = GenerationState::load(&cli.state_dir)?;
    let cluster = connect_live().await?;
    ensure_awake(cluster.as_ref(), &mut state, &tenant).await?;
    let record = state
        .tenants
        .get(&tenant)
        .cloned()
        .with_context(|| format!("unknown tenant {tenant}"))?;
    let (code, out) = cluster
        .exec(
            &record.machine_id,
            &[
                memshard_killtest::config::GUEST_BIN_IN_GUEST,
                "diag-mem",
                "--step",
                step,
            ],
            false,
            20,
            &state.run_id,
        )
        .await?;
    if code != 0 {
        bail!("diag mem failed on {tenant}: {out}");
    }
    println!("{}", out.trim());
    let path = cli.state_dir.join(format!("diag-mem-{tenant}.jsonl"));
    use std::io::Write;
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&path)
        .with_context(|| format!("open {}", path.display()))?;
    writeln!(file, "{}", out.trim())?;
    println!("appended guest snapshot to {}", path.display());
    println!("correlate this guest snapshot with host-side per-VM process RSS taken separately");
    Ok(())
}

pub fn read_guest(cli: &Cli) -> Result<Vec<u8>> {
    let guest_bin = resolve_guest_bin(cli.guest_bin.clone())?;
    std::fs::read(&guest_bin).with_context(|| format!("read guest binary {}", guest_bin.display()))
}

pub fn state_dir(cli: &Cli) -> &Path {
    &cli.state_dir
}
