//! CLI entry. Dry-run never constructs a live virtax client.

use std::process::ExitCode;

use anyhow::Result;
use clap::Parser;
use memshard::cli::Cli;
use memshard::dry;
use memshard::ops;
use memshard_killtest::run::wait_for_stop_signal;

#[tokio::main]
async fn main() -> ExitCode {
    match real_main().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!(
                "{}",
                memshard_killtest::connect::redact(&format!("{err:#}"))
            );
            ExitCode::from(1)
        }
    }
}

async fn real_main() -> Result<()> {
    let cli = Cli::parse();
    if cli.dry_run {
        return dry::execute(&cli);
    }
    tokio::select! {
        result = ops::dispatch(cli) => result,
        _ = wait_for_stop_signal() => {
            eprintln!("signal received: drop guard is cleaning this run if it is still armed");
            Ok(())
        }
    }
}
