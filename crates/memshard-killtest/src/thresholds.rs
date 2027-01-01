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

pub fn ram_ratio_check(total_fork_ram_bytes: u64, one_loaded_vm_bytes: u64, limit: f64) -> Check {
    if one_loaded_vm_bytes == 0 {
        return Check {
            name: "host RAM with active forks".into(),
            pass: false,
            detail: "one-loaded-VM RAM is zero".into(),
        };
    }
    let ratio = total_fork_ram_bytes as f64 / one_loaded_vm_bytes as f64;
    Check {
        name: "host RAM with active forks".into(),
        pass: ratio <= limit,
        detail: format!(
            "peak host RAM during concurrent load {total_fork_ram_bytes} B / one loaded VM {one_loaded_vm_bytes} B = {ratio:.3}x (limit {limit:.2}x)"
        ),
    }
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
        let check = ram_ratio_check(7_000, 4_000, 2.0);
        assert!(check.pass);
        assert!(check.detail.contains("1.750x"));
    }

    #[test]
    fn ram_ratio_fails_over_limit() {
        let check = ram_ratio_check(9_000, 4_000, 2.0);
        assert!(!check.pass);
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
