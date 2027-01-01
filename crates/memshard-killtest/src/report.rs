//! Verdict tables written to stdout, JSON and Markdown.

use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};

use crate::thresholds::{Check, DirtySample, IsolationRow};
use crate::verdict::Verdict;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Timings {
    pub cold_load_ms: u64,
    pub fork_startup_ms: Vec<u64>,
    pub fork_first_query_ms: Vec<u64>,
    pub load_secs: u64,
    pub load_latency: Vec<TenantLatency>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TenantLatency {
    pub fork: String,
    pub queries: u64,
    #[serde(default)]
    pub successes: u64,
    #[serde(default)]
    pub errors: u64,
    pub p50_us: u64,
    pub p99_us: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MemoryReport {
    pub one_loaded_vm_bytes: u64,
    pub host_ram_with_forks_bytes: u64,
    pub ram_ratio: f64,
    #[serde(default)]
    pub ram_ratio_settled: f64,
    #[serde(default)]
    pub ram_ratio_prerun: f64,
    #[serde(default)]
    pub ram_ratio_gated_on: String,
    #[serde(default)]
    pub host_ram_settled_bytes: u64,
    #[serde(default)]
    pub host_ram_prerun_bytes: u64,
    #[serde(default)]
    pub fork_baseline_settled_bytes: u64,
    #[serde(default)]
    pub ram_baseline_settled: bool,
    pub loaded_rss_kb: u64,
    pub dirty: Vec<DirtySample>,
    pub worker_memory_in_use_before: u64,
    pub worker_memory_in_use_after: u64,
    pub peak_worker_memory_in_use_during_load: u64,
    pub load_memory_samples: Vec<u64>,
    #[serde(default)]
    pub load_memory_failed_samples: u64,
    pub loaded_index_rss_kb: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct KillTestReport {
    pub run_id: String,
    pub verdict: Verdict,
    pub forks: u8,
    pub dataset_bytes: u64,
    pub checks: Vec<Check>,
    pub timings: Timings,
    pub memory: MemoryReport,
    pub isolation: Vec<IsolationRow>,
    pub findings: Vec<String>,
    pub unverified: Vec<String>,
}

impl KillTestReport {
    pub fn render_table(&self) -> String {
        let mut out = String::new();
        out.push_str(&format!("MemShard kill-test  run_id={}\n", self.run_id));
        out.push_str(&format!("VERDICT: {}\n\n", self.verdict.as_str()));
        out.push_str(&format!("{:<32} {:<6} {}\n", "check", "result", "detail"));
        out.push_str(&format!("{}\n", "-".repeat(96)));
        for check in &self.checks {
            out.push_str(&format!(
                "{:<32} {:<6} {}\n",
                check.name,
                if check.pass { "PASS" } else { "FAIL" },
                check.detail
            ));
        }
        out.push('\n');
        out.push_str(&format!(
            "cold load+first query: {} ms\n",
            self.timings.cold_load_ms
        ));
        out.push_str(&format!(
            "fork startup ms: {:?}\n",
            self.timings.fork_startup_ms
        ));
        out.push_str(&format!(
            "fork first query ms: {:?}\n",
            self.timings.fork_first_query_ms
        ));
        out.push_str(&format!("concurrent load: {} s\n", self.timings.load_secs));
        for lat in &self.timings.load_latency {
            out.push_str(&format!(
                "  {} successes={} errors={} p50={} us p99={} us\n",
                lat.fork, lat.successes, lat.errors, lat.p50_us, lat.p99_us
            ));
        }
        out.push_str(&format!(
            "loaded index RSS: {} KiB\n",
            self.memory.loaded_index_rss_kb
        ));
        out.push_str(&format!(
            "RAM ratio: {:.3}x gated on {}  (peak delta {} / {} bytes)\n",
            self.memory.ram_ratio,
            if self.memory.ram_ratio_gated_on.is_empty() {
                "unspecified"
            } else {
                &self.memory.ram_ratio_gated_on
            },
            self.memory.host_ram_with_forks_bytes,
            self.memory.one_loaded_vm_bytes
        ));
        out.push_str(&format!(
            "  settled post-removal: {:.3}x ({} bytes); pre-run: {:.3}x ({} bytes); baseline settled={}\n",
            self.memory.ram_ratio_settled,
            self.memory.host_ram_settled_bytes,
            self.memory.ram_ratio_prerun,
            self.memory.host_ram_prerun_bytes,
            self.memory.ram_baseline_settled
        ));
        out.push_str("\nDirty pages (delta gates PASS/FAIL; absolute is pre-fork heap info)\n");
        for sample in &self.memory.dirty {
            out.push_str(&format!(
                "  {} delta={} KiB post-start={} first-query-delta={} post-query={} absolute={} KiB rss {}->{} anon-dirty {}->{} file-dirty {}->{} vmas {}->{}\n",
                sample.fork,
                sample.delta_private_dirty_kb,
                sample.post_start_private_dirty_kb,
                sample.first_query_delta_private_dirty_kb,
                sample.post_query_private_dirty_kb,
                sample.absolute_private_dirty_kb,
                sample.post_start_rss_kb,
                sample.post_query_rss_kb,
                sample.post_start_anon_private_dirty_kb,
                sample.post_query_anon_private_dirty_kb,
                sample.post_start_file_private_dirty_kb,
                sample.post_query_file_private_dirty_kb,
                sample.post_start_vma_count,
                sample.post_query_vma_count
            ));
        }
        out.push_str("\nIsolation\n");
        out.push_str(&format!(
            "{:<28} {:<18} {:<12} {}\n",
            "target", "class", "result", "note"
        ));
        for row in &self.isolation {
            out.push_str(&format!(
                "{:<28} {:<18} {:<12} {}\n",
                row.target,
                row.class,
                format!("{:?}", row.result).to_lowercase(),
                row.note
            ));
        }
        if !self.findings.is_empty() {
            out.push_str("\nFindings\n");
            for finding in &self.findings {
                out.push_str(&format!("- {finding}\n"));
            }
        }
        out
    }

    pub fn markdown(&self) -> String {
        let mut out = String::new();
        out.push_str(&format!("# MemShard kill-test `{}`\n\n", self.run_id));
        out.push_str(&format!("**Verdict: {}**\n\n", self.verdict.as_str()));
        out.push_str("| Check | Result | Detail |\n| --- | --- | --- |\n");
        for check in &self.checks {
            out.push_str(&format!(
                "| {} | {} | {} |\n",
                check.name,
                if check.pass { "PASS" } else { "FAIL" },
                check.detail.replace('|', "/")
            ));
        }
        out.push_str("\n## Timings\n\n");
        out.push_str(&format!(
            "- Cold load + first query: {} ms\n",
            self.timings.cold_load_ms
        ));
        out.push_str(&format!(
            "- Fork startup ms: {:?}\n",
            self.timings.fork_startup_ms
        ));
        out.push_str(&format!(
            "- Fork first query ms: {:?}\n",
            self.timings.fork_first_query_ms
        ));
        out.push_str(&format!(
            "- Concurrent load: {} s\n",
            self.timings.load_secs
        ));
        for lat in &self.timings.load_latency {
            out.push_str(&format!(
                "- {} under load: successes={} errors={} p50={} us p99={} us\n",
                lat.fork, lat.successes, lat.errors, lat.p50_us, lat.p99_us
            ));
        }
        out.push_str("\n## Memory\n\n");
        out.push_str(&format!(
            "- Loaded index RSS: {} KiB\n- One loaded VM: {} bytes\n- Peak host RAM during concurrent load: {} bytes\n- Ratio: {:.3}x gated on {}\n- Settled post-removal ratio: {:.3}x ({} bytes)\n- Pre-run ratio: {:.3}x ({} bytes)\n- Baseline settled: {}\n",
            self.memory.loaded_index_rss_kb,
            self.memory.one_loaded_vm_bytes,
            self.memory.host_ram_with_forks_bytes,
            self.memory.ram_ratio,
            if self.memory.ram_ratio_gated_on.is_empty() {
                "unspecified"
            } else {
                &self.memory.ram_ratio_gated_on
            },
            self.memory.ram_ratio_settled,
            self.memory.host_ram_settled_bytes,
            self.memory.ram_ratio_prerun,
            self.memory.host_ram_prerun_bytes,
            self.memory.ram_baseline_settled
        ));
        out.push_str("\n### Dirty pages\n\n");
        out.push_str("Delta is post-query minus post-start. Absolute Private_Dirty includes heap dirtied before the point and is info only.\n\n");
        for sample in &self.memory.dirty {
            out.push_str(&format!(
                "- {}: delta {} KiB; post-start {}; first-query delta {}; post-query {}; absolute {} KiB\n",
                sample.fork,
                sample.delta_private_dirty_kb,
                sample.post_start_private_dirty_kb,
                sample.first_query_delta_private_dirty_kb,
                sample.post_query_private_dirty_kb,
                sample.absolute_private_dirty_kb
            ));
        }
        out.push_str(
            "\n## Isolation\n\n| Target | Class | Result | Note |\n| --- | --- | --- | --- |\n",
        );
        for row in &self.isolation {
            out.push_str(&format!(
                "| {} | {} | {:?} | {} |\n",
                row.target, row.class, row.result, row.note
            ));
        }
        if !self.findings.is_empty() {
            out.push_str("\n## Findings\n\n");
            for finding in &self.findings {
                out.push_str(&format!("- {finding}\n"));
            }
        }
        if !self.unverified.is_empty() {
            out.push_str("\n## Unverified without a live cluster\n\n");
            for item in &self.unverified {
                out.push_str(&format!("- {item}\n"));
            }
        }
        out
    }

    pub fn write_files(&self, dir: &Path) -> Result<(PathBuf, PathBuf)> {
        fs::create_dir_all(dir).with_context(|| format!("create {}", dir.display()))?;
        let json_path = dir.join(format!("{}.json", self.run_id));
        let md_path = dir.join(format!("{}.md", self.run_id));
        fs::write(&json_path, serde_json::to_vec_pretty(self)?)?;
        fs::write(&md_path, self.markdown())?;
        Ok((json_path, md_path))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::thresholds::Check;

    fn sample() -> KillTestReport {
        KillTestReport {
            run_id: "testrun1".into(),
            verdict: Verdict::Fail,
            forks: 6,
            dataset_bytes: 1024,
            checks: vec![Check {
                name: "host RAM with active forks".into(),
                pass: false,
                detail: "2.400x".into(),
            }],
            timings: Timings {
                cold_load_ms: 9000,
                fork_startup_ms: vec![400, 420],
                fork_first_query_ms: vec![30, 28],
                load_secs: 60,
                load_latency: vec![],
            },
            memory: MemoryReport {
                one_loaded_vm_bytes: 100,
                host_ram_with_forks_bytes: 240,
                ram_ratio: 2.4,
                ram_ratio_settled: 2.4,
                ram_ratio_prerun: 2.1,
                ram_ratio_gated_on: "settled post-removal baseline".into(),
                host_ram_settled_bytes: 240,
                host_ram_prerun_bytes: 210,
                fork_baseline_settled_bytes: 10,
                ram_baseline_settled: true,
                loaded_rss_kb: 50,
                dirty: vec![],
                worker_memory_in_use_before: 1,
                worker_memory_in_use_after: 2,
                peak_worker_memory_in_use_during_load: 2,
                load_memory_samples: vec![2],
                load_memory_failed_samples: 0,
                loaded_index_rss_kb: 50,
            },
            isolation: vec![],
            findings: vec!["same-network peers reachable".into()],
            unverified: vec!["no live cluster in CI".into()],
        }
    }

    #[test]
    fn table_contains_verdict_and_check() {
        let text = sample().render_table();
        assert!(text.contains("VERDICT: FAIL"));
        assert!(text.contains("host RAM with active forks"));
        assert!(text.contains("FAIL"));
    }

    #[test]
    fn writes_json_and_markdown() {
        let dir = tempfile::tempdir().unwrap();
        let (json, md) = sample().write_files(dir.path()).unwrap();
        let parsed: KillTestReport = serde_json::from_slice(&std::fs::read(json).unwrap()).unwrap();
        assert_eq!(parsed.run_id, "testrun1");
        let markdown = std::fs::read_to_string(md).unwrap();
        assert!(markdown.contains("Verdict: FAIL"));
    }
}
