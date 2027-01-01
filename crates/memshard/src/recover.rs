//! Replay held writes left behind by a crashed refresh, upgrade, or rollback.

use anyhow::{Context, Result};
use memshard_killtest::cluster::ClusterApi;

use crate::cli::Cli;
use crate::hold;
use crate::overlay;
use crate::state::GenerationState;

/// On router start and at the beginning of refresh/upgrade/rollback, recover
/// any hold whose owner is gone or whose run state says no refresh is running.
pub async fn recover_stale_holds(
    cluster: &dyn ClusterApi,
    cli: &Cli,
) -> Result<usize> {
    let state = GenerationState::load(&cli.state_dir)?;
    let mut recovered = 0;
    let names: Vec<String> = state.tenants.keys().cloned().collect();
    for name in names {
        if !hold::is_stale_hold(&cli.state_dir, &name) {
            continue;
        }
        let record = state
            .tenants
            .get(&name)
            .cloned()
            .with_context(|| format!("missing tenant {name}"))?;
        let pending = hold::pending(&cli.state_dir, &name);
        for write in pending {
            match overlay::ingest_bytes(
                cluster,
                &record.machine_id,
                write.body.as_bytes(),
                &state.run_id,
                cli.warm_health_secs,
            )
            .await
            {
                Ok(_) => hold::mark_done(&cli.state_dir, &name, &write.id, None)?,
                Err(err) => {
                    hold::mark_done(&cli.state_dir, &name, &write.id, Some(err.to_string()))?;
                    return Err(err.context(format!("stale hold replay failed for {name}")));
                }
            }
        }
        hold::set_hold(&cli.state_dir, &name, false)?;
        recovered += 1;
        println!("recovered stale hold for {name} onto {}", record.machine_id);
    }
    if recovered > 0 && !hold::refresh_in_progress(&cli.state_dir) {
        let _ = hold::clear_refresh_in_progress(&cli.state_dir);
    }
    Ok(recovered)
}

#[cfg(test)]
mod tests {
    #[test]
    fn recovery_is_invoked_from_router_refresh_upgrade_and_rollback() {
        let router = include_str!("router.rs");
        let refresh = include_str!("refresh.rs");
        let rollback = include_str!("rollback.rs");
        assert!(router.contains("recover_stale_holds"));
        assert!(refresh.contains("recover_stale_holds"));
        assert!(rollback.contains("recover_stale_holds"));
        assert!(refresh.contains("RefreshGuard::acquire"));
    }
}
