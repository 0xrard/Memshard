//! Dry-run plans. These functions never open a virtax client.

use anyhow::Result;
use memshard_killtest::connect;

use crate::cli::{Cli, Command, DiagCommand, IndexCommand, TenantCommand};

pub fn execute(cli: &Cli) -> Result<()> {
    if connect::client_open_attempts() != 0 {
        anyhow::bail!("dry-run opened a virtax client");
    }
    print!("{}", render(cli));
    if connect::client_open_attempts() != 0 {
        anyhow::bail!("dry-run opened a virtax client");
    }
    Ok(())
}

pub fn render(cli: &Cli) -> String {
    let run = cli.run_id.as_deref().unwrap_or("<generated-or-from-state>");
    let mut out = format!(
        "MemShard dry-run\n  run id: {run}\n  state:  {}\n  command: {}\n",
        cli.state_dir.display(),
        command_name(&cli.command)
    );
    out.push_str("This plan creates nothing and opens no virtax connection.\n");
    out
}

fn command_name(command: &Command) -> String {
    match command {
        Command::Index {
            command: IndexCommand::Build { dataset_gib, .. },
        } => format!("index build --dataset-gib {dataset_gib}"),
        Command::Tenant {
            command: TenantCommand::Add { name },
        } => format!("tenant add {name}"),
        Command::Tenant {
            command: TenantCommand::Rm { name },
        } => format!("tenant rm {name}"),
        Command::Tenant {
            command: TenantCommand::Ls,
        } => "tenant ls".into(),
        Command::Tenant {
            command: TenantCommand::Ingest { name, file },
        } => format!("tenant ingest {name} {}", file.display()),
        Command::Tenant {
            command: TenantCommand::Fork { src, dst },
        } => format!("tenant fork {src} {dst}"),
        Command::Query { tenant, q, .. } => format!("query {tenant} {q}"),
        Command::Serve {
            listen,
            idle_secs,
            no_auth,
        } => format!("serve --listen {listen} --idle-secs {idle_secs} --no-auth {no_auth}"),
        Command::Status => "status".into(),
        Command::Down { list_only } => format!("down list_only={list_only}"),
        Command::Bench {
            tenants,
            private_docs_mib,
            sweep,
            ..
        } => format!(
            "bench --tenants {tenants} --private-docs-mib {private_docs_mib} --sweep {}",
            sweep.as_deref().unwrap_or("-")
        ),
        Command::Refresh {
            dataset_gib,
            drain_secs,
            under_load,
            load_secs,
            canary,
            ..
        } => format!(
            "refresh --dataset-gib {dataset_gib} --drain-secs {drain_secs} --under-load {under_load} --load-secs {load_secs} --canary {}",
            canary.as_deref().unwrap_or("-")
        ),
        Command::Upgrade {
            under_load,
            load_secs,
            ..
        } => format!("upgrade --under-load {under_load} --load-secs {load_secs}"),
        Command::Rollback { drain_secs } => format!("rollback --drain-secs {drain_secs}"),
        Command::Diag {
            command: DiagCommand::Mem { tenant, step },
        } => format!("diag mem {tenant} --step {step}"),
    }
}
