//! PASS/FAIL threshold logic. Pure functions, no cluster.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DirtySample {
    pub fork: String,
    pub post_start_private_dirty_kb: u64,
    pub post_query_private_dirty_kb: u64,
    pub delta_private_dirty_kb: u64,
    pub post_start_private_clean_kb: u64,
    pub post_query_private_clean_kb: u64,
    pub post_start_rss_kb: u64,
    pub post_query_rss_kb: u64,
    #[serde(default)]
    pub post_start_anon_private_dirty_kb: u64,
    #[serde(default)]
    pub post_query_anon_private_dirty_kb: u64,
    #[serde(default)]
    pub post_start_file_private_dirty_kb: u64,
    #[serde(default)]
    pub post_query_file_private_dirty_kb: u64,
    #[serde(default)]
    pub post_start_vma_count: u64,
    #[serde(default)]
    pub post_query_vma_count: u64,
    /// Private_Dirty after the first query, still before the concurrent load.
    #[serde(default)]
    pub after_first_query_private_dirty_kb: u64,
    /// First-query dirtying: after first query minus the pre-query baseline.
    #[serde(default)]
    pub first_query_delta_private_dirty_kb: u64,
    /// Absolute Private_Dirty after the workload. Includes heap dirtied before the point.
    pub absolute_private_dirty_kb: u64,
    pub rss_kb: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Thresholds {
    pub ram_ratio_limit: f64,
    pub dirty_fraction_limit: f64,
    pub speedup_min: f64,
    pub startup_limit_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Check {
    pub name: String,
    pub pass: bool,
    pub detail: String,
}

pub fn dirty_check(samples: &[DirtySample], loaded_rss_kb: u64, limit_fraction: f64) -> Check {
    if samples.is_empty() || loaded_rss_kb == 0 {
        return Check {
            name: "read-only dirty pages".into(),
            pass: false,
            detail: "missing dirty-page samples or loaded RSS".into(),
        };
    }
    let limit_kb = (loaded_rss_kb as f64 * limit_fraction) as u64;
    let worst = samples
        .iter()
        .max_by_key(|s| s.delta_private_dirty_kb)
        .expect("non-empty");
    let pass = samples.iter().all(|s| s.delta_private_dirty_kb <= limit_kb);
    Check {
        name: "read-only dirty pages".into(),
        pass,
        detail: format!(
            "worst fork {} Private_Dirty delta={} KiB (post-query {} - post-start {}); limit={} KiB ({:.0}% of loaded RSS {} KiB); absolute post-query Private_Dirty={} KiB is pre-fork heap plus query dirties, info only",
            worst.fork,
            worst.delta_private_dirty_kb,
            worst.post_query_private_dirty_kb,
            worst.post_start_private_dirty_kb,
            limit_kb,
            limit_fraction * 100.0,
            loaded_rss_kb,
            worst.absolute_private_dirty_kb
        ),
    }
}

pub fn invalidate_check(mut check: Check, reason: &str) -> Check {
    check.pass = false;
    check.detail = format!("INVALID: {reason}; {}", check.detail);
    check
}

pub fn workload_check(tenants: &[crate::report::TenantLatency]) -> Check {
    if tenants.is_empty() {
        return Check {
            name: "query workload".into(),
            pass: false,
            detail: "no tenant workload reports".into(),
        };
    }
    let mut failures = Vec::new();
    let mut successes = 0_u64;
    let mut errors = 0_u64;
    for tenant in tenants {
        successes = successes.saturating_add(tenant.successes);
        errors = errors.saturating_add(tenant.errors);
        let attempts = tenant.successes.saturating_add(tenant.errors);
        if tenant.successes == 0 {
            failures.push(format!("{} completed zero successful queries", tenant.fork));
        } else if attempts > 0 {
            let rate = tenant.errors as f64 / attempts as f64;
            if rate > crate::config::MAX_WORKLOAD_ERROR_RATE {
                failures.push(format!(
                    "{} error rate {:.2}% ({}/{})",
                    tenant.fork,
                    rate * 100.0,
                    tenant.errors,
                    attempts
                ));
            }
        }
    }
    let attempts = successes.saturating_add(errors);
    if attempts > 0 {
        let rate = errors as f64 / attempts as f64;
        if rate > crate::config::MAX_WORKLOAD_ERROR_RATE {
            failures.push(format!(
                "overall error rate {:.2}% ({errors}/{attempts})",
                rate * 100.0
            ));
        }
    }
    Check {
        name: "query workload".into(),
        pass: failures.is_empty(),
        detail: if failures.is_empty() {
            format!("successes={successes} errors={errors}")
        } else {
            format!(
                "successes={successes} errors={errors}; {}",
                failures.join("; ")
            )
        },
    }
}

pub fn loaded_rss_check(dataset_bytes: u64, loaded_rss_kb: u64) -> Check {
    let loaded_bytes = loaded_rss_kb.saturating_mul(1024);
    if dataset_bytes < crate::config::LARGE_DATASET_BYTES {
        return Check {
            name: "loaded index RSS".into(),
            pass: loaded_rss_kb > 0,
            detail: format!(
                "loaded serve RSS {loaded_rss_kb} KiB; dataset {dataset_bytes} bytes is below the 2 GiB multi-GiB floor"
            ),
        };
    }
    Check {
        name: "loaded index RSS".into(),
        pass: loaded_bytes >= crate::config::MIN_LOADED_RSS_BYTES,
        detail: format!(
            "loaded serve RSS {loaded_bytes} bytes; need at least {} bytes for a dataset of {dataset_bytes} bytes",
            crate::config::MIN_LOADED_RSS_BYTES
        ),
    }
}

pub fn ram_ratio_check(
    total_fork_ram_bytes: u64,
    one_loaded_vm_bytes: u64,
    limit: f64,
    valid_samples: usize,
    failed_samples: usize,
) -> Check {
    if valid_samples < crate::config::MIN_VALID_MEMORY_SAMPLES {
        return Check {
            name: "host RAM with active forks".into(),
            pass: false,
            detail: format!(
                "INVALID: only {valid_samples} valid memory samples (need {}); failed samples={failed_samples}",
                crate::config::MIN_VALID_MEMORY_SAMPLES
            ),
        };
    }
    if total_fork_ram_bytes == 0 {
        return Check {
            name: "host RAM with active forks".into(),
            pass: false,
            detail: format!(
                "INVALID: host-memory delta is {total_fork_ram_bytes} bytes; valid samples={valid_samples} failed samples={failed_samples}"
            ),
        };
    }
    if one_loaded_vm_bytes == 0 {
        return Check {
            name: "host RAM with active forks".into(),
            pass: false,
            detail: "INVALID: one-loaded-VM RAM is zero".into(),
        };
    }
    let ratio = total_fork_ram_bytes as f64 / one_loaded_vm_bytes as f64;
    Check {
        name: "host RAM with active forks".into(),
        pass: ratio <= limit,
        detail: format!(
            "peak host RAM during concurrent load {total_fork_ram_bytes} B / one loaded VM {one_loaded_vm_bytes} B = {ratio:.3}x (limit {limit:.2}x); valid samples={valid_samples} failed samples={failed_samples}"
        ),
    }
}

/// Gate on the more conservative of the settled post-removal ratio and the
/// pre-run ratio. An unsettled baseline cannot PASS.
pub fn ram_ratio_check_both(
    settled_delta: u64,
    prerun_delta: u64,
    one_loaded_vm_bytes: u64,
    limit: f64,
    valid_samples: usize,
    failed_samples: usize,
    baseline_settled: bool,
) -> Check {
    if !baseline_settled {
        return Check {
            name: "host RAM with active forks".into(),
            pass: false,
            detail: format!(
                "INVALID: worker memory_in_use did not stay unchanged for the settle window after loader and cold removal; settled delta={settled_delta} B pre-run delta={prerun_delta} B; valid samples={valid_samples} failed samples={failed_samples}"
            ),
        };
    }
    if one_loaded_vm_bytes == 0 {
        return Check {
            name: "host RAM with active forks".into(),
            pass: false,
            detail: "INVALID: one-loaded-VM RAM is zero".into(),
        };
    }
    let settled_ratio = settled_delta as f64 / one_loaded_vm_bytes as f64;
    let prerun_ratio = prerun_delta as f64 / one_loaded_vm_bytes as f64;
    let (ratio, gated_on) = crate::config::conservative_ram_ratio(settled_ratio, prerun_ratio);
    let gated_delta = if gated_on == "settled post-removal baseline" {
        settled_delta
    } else {
        prerun_delta
    };
    let mut check = ram_ratio_check(
        gated_delta,
        one_loaded_vm_bytes,
        limit,
        valid_samples,
        failed_samples,
    );
    check.detail = format!(
        "gated on {gated_on} at {ratio:.3}x; settled post-removal {settled_delta} B = {settled_ratio:.3}x; pre-run {prerun_delta} B = {prerun_ratio:.3}x; {}",
        check.detail
    );
    check
}

pub fn speed_check(cold_ms: u64, fork_first_query_ms: u64, speedup_min: f64) -> Check {
    if fork_first_query_ms == 0 {
        return Check {
            name: "fork first query vs cold load".into(),
            pass: false,
            detail: "fork first-query time is zero".into(),
        };
    }
    let speedup = cold_ms as f64 / fork_first_query_ms as f64;
    Check {
        name: "fork first query vs cold load".into(),
        pass: speedup >= speedup_min,
        detail: format!(
            "cold load+first query {cold_ms} ms; fork first query {fork_first_query_ms} ms; speedup {speedup:.2}x (need {speedup_min:.1}x)"
        ),
    }
}

pub fn startup_check(startup_ms: &[u64], limit_ms: u64) -> Check {
    if startup_ms.is_empty() {
        return Check {
            name: "fork startup".into(),
            pass: false,
            detail: "no fork startup samples".into(),
        };
    }
    let max = *startup_ms.iter().max().unwrap();
    Check {
        name: "fork startup".into(),
        pass: max <= limit_ms,
        detail: format!("slowest fork start {max} ms (limit {limit_ms} ms)"),
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Reachability {
    Blocked,
    Reachable,
    NotPresent,
    Unknown,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IsolationRow {
    pub target: String,
    pub class: String,
    pub result: Reachability,
    pub note: String,
}

pub fn isolation_check(rows: &[IsolationRow], used_per_tenant_networks: bool) -> Check {
    let mut failures = Vec::new();
    for row in rows {
        if row.result == Reachability::Unknown {
            failures.push(format!("{} probe unknown ({})", row.target, row.class));
            continue;
        }
        match row.class.as_str() {
            "internet" | "cluster-node" | "metadata" | "host-service" => {
                if row.result == Reachability::Reachable {
                    failures.push(format!("{} reachable ({})", row.target, row.class));
                }
            }
            "peer-isolated" => {
                if row.result == Reachability::Reachable {
                    failures.push(format!("isolated peer {} reachable", row.target));
                }
            }
            "peer-same-network" => {
                // Finding only: virtax documents that same-network peers reach each other.
            }
            "parent-or-other" if row.result == Reachability::Reachable => {
                failures.push(format!("other machine {} reachable", row.target));
            }
            _ => {}
        }
    }
    if !used_per_tenant_networks {
        failures.push("per-tenant networks were not applied".into());
    }
    Check {
        name: "tenant isolation".into(),
        pass: failures.is_empty(),
        detail: if failures.is_empty() {
            "internet, cluster nodes, host services, metadata, and isolated peers were blocked"
                .into()
        } else {
            failures.join("; ")
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ram_ratio_passes_under_limit() {
        let check = ram_ratio_check(7_000, 4_000, 2.0, 12, 0);
        assert!(check.pass);
        assert!(check.detail.contains("1.750x"));
    }

    #[test]
    fn ram_ratio_fails_over_limit() {
        let check = ram_ratio_check(9_000, 4_000, 2.0, 12, 0);
        assert!(!check.pass);
    }

    #[test]
    fn ram_ratio_invalid_when_delta_is_zero() {
        let check = ram_ratio_check(0, 4_000, 2.0, 12, 1);
        assert!(!check.pass);
        assert!(check.detail.contains("INVALID"));
    }

    #[test]
    fn ram_ratio_invalid_when_too_few_samples() {
        let check = ram_ratio_check(7_000, 4_000, 2.0, 3, 8);
        assert!(!check.pass);
        assert!(check.detail.contains("INVALID"));
    }

    #[test]
    fn ram_ratio_gates_on_the_higher_definition() {
        let check = ram_ratio_check_both(4_000, 9_000, 4_000, 2.0, 12, 0, true);
        assert!(!check.pass);
        assert!(check.detail.contains("pre-run baseline"));
        assert!(check.detail.contains("2.250x"));
    }

    #[test]
    fn ram_ratio_invalid_when_baseline_did_not_settle() {
        let check = ram_ratio_check_both(4_000, 4_000, 4_000, 2.0, 12, 0, false);
        assert!(!check.pass);
        assert!(check.detail.contains("INVALID"));
        assert!(check.detail.contains("settle window"));
    }

    #[test]
    fn workload_fails_on_zero_successes_or_high_error_rate() {
        let none = crate::report::TenantLatency {
            fork: "a".into(),
            queries: 0,
            successes: 0,
            errors: 4,
            p50_us: 0,
            p99_us: 0,
        };
        assert!(!workload_check(&[none]).pass);
        let noisy = crate::report::TenantLatency {
            fork: "b".into(),
            queries: 90,
            successes: 90,
            errors: 10,
            p50_us: 1,
            p99_us: 2,
        };
        assert!(!workload_check(&[noisy]).pass);
        let ok = crate::report::TenantLatency {
            fork: "c".into(),
            queries: 100,
            successes: 100,
            errors: 0,
            p50_us: 1,
            p99_us: 2,
        };
        assert!(workload_check(&[ok]).pass);
    }

    #[test]
    fn dirty_fails_when_one_fork_is_over() {
        let samples = vec![
            DirtySample {
                fork: "a".into(),
                post_start_private_dirty_kb: 80,
                post_query_private_dirty_kb: 90,
                delta_private_dirty_kb: 10,
                post_start_private_clean_kb: 0,
                post_query_private_clean_kb: 0,
                post_start_rss_kb: 100,
                post_query_rss_kb: 100,
                post_start_anon_private_dirty_kb: 80,
                post_query_anon_private_dirty_kb: 90,
                post_start_file_private_dirty_kb: 0,
                post_query_file_private_dirty_kb: 0,
                post_start_vma_count: 4,
                post_query_vma_count: 4,
                after_first_query_private_dirty_kb: 82,
                first_query_delta_private_dirty_kb: 2,
                absolute_private_dirty_kb: 90,
                rss_kb: 100,
            },
            DirtySample {
                fork: "b".into(),
                post_start_private_dirty_kb: 80,
                post_query_private_dirty_kb: 120,
                delta_private_dirty_kb: 40,
                post_start_private_clean_kb: 0,
                post_query_private_clean_kb: 0,
                post_start_rss_kb: 100,
                post_query_rss_kb: 100,
                post_start_anon_private_dirty_kb: 80,
                post_query_anon_private_dirty_kb: 120,
                post_start_file_private_dirty_kb: 0,
                post_query_file_private_dirty_kb: 0,
                post_start_vma_count: 4,
                post_query_vma_count: 4,
                after_first_query_private_dirty_kb: 82,
                first_query_delta_private_dirty_kb: 2,
                absolute_private_dirty_kb: 120,
                rss_kb: 100,
            },
        ];
        let check = dirty_check(&samples, 100, 0.15);
        assert!(!check.pass);
        assert!(check.detail.contains("delta=40"));
    }

    #[test]
    fn dirty_delta_ignores_pre_fork_heap() {
        let samples = vec![DirtySample {
            fork: "a".into(),
            post_start_private_dirty_kb: 150_000,
            post_query_private_dirty_kb: 150_010,
            delta_private_dirty_kb: 10,
            post_start_private_clean_kb: 0,
            post_query_private_clean_kb: 0,
            post_start_rss_kb: 160_196,
            post_query_rss_kb: 160_200,
            post_start_anon_private_dirty_kb: 150_000,
            post_query_anon_private_dirty_kb: 150_010,
            post_start_file_private_dirty_kb: 0,
            post_query_file_private_dirty_kb: 0,
            post_start_vma_count: 8,
            post_query_vma_count: 8,
            after_first_query_private_dirty_kb: 150_002,
            first_query_delta_private_dirty_kb: 2,
            absolute_private_dirty_kb: 150_010,
            rss_kb: 160_200,
        }];
        let check = dirty_check(&samples, 160_196, 0.15);
        assert!(check.pass);
        assert!(check.detail.contains("info only"));
    }

    #[test]
    fn speedup_requires_five_x() {
        assert!(speed_check(5000, 500, 5.0).pass);
        assert!(!speed_check(5000, 2000, 5.0).pass);
    }

    #[test]
    fn isolation_fails_if_internet_reachable() {
        let rows = vec![IsolationRow {
            target: "1.1.1.1:443".into(),
            class: "internet".into(),
            result: Reachability::Reachable,
            note: String::new(),
        }];
        assert!(!isolation_check(&rows, true).pass);
    }

    #[test]
    fn same_network_peer_reachability_is_not_an_automatic_fail() {
        let rows = vec![IsolationRow {
            target: "10.64.0.9:9".into(),
            class: "peer-same-network".into(),
            result: Reachability::Reachable,
            note: "expected on one virtax network".into(),
        }];
        assert!(isolation_check(&rows, true).pass);
    }

    #[test]
    fn isolation_fails_if_any_probe_is_unknown() {
        let rows = vec![IsolationRow {
            target: "1.1.1.1:443".into(),
            class: "internet".into(),
            result: Reachability::Unknown,
            note: String::new(),
        }];
        assert!(!isolation_check(&rows, true).pass);
    }
}
