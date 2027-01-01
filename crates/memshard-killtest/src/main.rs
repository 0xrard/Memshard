//! CLI entry. Dry-run never constructs a live virtax client.

use std::process::ExitCode;

use anyhow::Result;
use clap::Parser;
use memshard_killtest::config::{Cli, Command, RunConfig};
use memshard_killtest::dry_run;
use memshard_killtest::run::{cleanup_command, redact_err, run_live, wait_for_stop_signal};
use memshard_killtest::verdict::Verdict;

#[tokio::main]
async fn main() -> ExitCode {
    match real_main().await {
        Ok(code) => code,
        Err(err) => {
            eprintln!("{}", redact_err(err));
            ExitCode::from(1)
        }
    }
}

async fn real_main() -> Result<ExitCode> {
    let cli = Cli::parse();
    match cli.command {
        Command::DryRun(flags) => {
            let config = RunConfig::from_flags(flags, true)?;
            // Production dry-run prints the plan and returns. It does not
            // open a cluster connection and does not call mutating methods.
            dry_run::print_plan(&config)?;
            Ok(ExitCode::SUCCESS)
        }
        Command::Run(flags) if flags.dry_run => {
            let config = RunConfig::from_flags(flags, true)?;
            dry_run::print_plan(&config)?;
            Ok(ExitCode::SUCCESS)
        }
        Command::Run(flags) => {
            let config = RunConfig::from_flags(flags, false)?;
            tokio::select! {
                result = run_live(config) => {
                    let verdict = result?;
                    Ok(if verdict == Verdict::Pass {
                        ExitCode::SUCCESS
                    } else {
                        ExitCode::from(2)
                    })
                }
                _ = wait_for_stop_signal() => {
                    // Dropping the `run_live` future drops CleanupGuard, which
                    // lists and deletes this run id. Returning lets Drop finish.
                    eprintln!("signal received: drop guard is cleaning this run");
                    Ok(ExitCode::from(130))
                }
            }
        }
        Command::Cleanup { run_id, list_only } => {
            cleanup_command(&run_id, list_only).await?;
            Ok(ExitCode::SUCCESS)
        }
        Command::GenerateDataset {
            dataset_gib,
            out,
            guest_bin,
        } => {
            let bin = memshard_killtest::config::resolve_guest_bin(guest_bin)?;
            let bytes = (dataset_gib * 1024.0 * 1024.0 * 1024.0) as u64;
            let status = std::process::Command::new(&bin)
                .args([
                    "generate",
                    "--bytes",
                    &bytes.to_string(),
                    "--out",
                    out.to_str().unwrap_or("dataset.jsonl"),
                ])
                .status()?;
            if !status.success() {
                anyhow::bail!("dataset generation failed");
            }
            Ok(ExitCode::SUCCESS)
        }
    }
}
