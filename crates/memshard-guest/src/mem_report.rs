//! Step-by-step guest memory snapshot for private-ingest diagnosis.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use anyhow::{Context, Result};
use serde::Serialize;

use crate::smaps;

#[derive(Debug, Serialize)]
pub struct MemReport {
    pub serve: Option<smaps::SmapsRollup>,
    pub helpers: Vec<smaps::SmapsRollup>,
    pub meminfo_cached_kb: u64,
    pub meminfo_dirty_kb: u64,
    pub tmp_fstype: String,
    pub tmp_used_kb: u64,
    pub private_jsonl_bytes: u64,
    pub private_index_bytes: u64,
}

#[derive(Debug, Serialize)]
pub struct DiagMem {
    pub step: String,
    pub serve_pid: Option<u32>,
    pub serve_rss_kb: u64,
    pub serve_pss_kb: u64,
    pub serve_private_dirty_kb: u64,
    pub meminfo: BTreeMap<String, u64>,
    pub slab_kb: u64,
    pub page_tables_kb: u64,
    pub meminfo_raw: String,
}

pub fn capture(serve_pid: Option<u32>, jsonl: &Path) -> Result<MemReport> {
    let serve = match serve_pid {
        Some(pid) => smaps::read(Some(pid)).ok(),
        None => find_serve_pid().and_then(|pid| smaps::read(Some(pid)).ok()),
    };
    let mut helpers = Vec::new();
    if let Ok(entries) = fs::read_dir("/proc") {
        for entry in entries.flatten() {
            let Some(pid) = entry
                .file_name()
                .to_str()
                .and_then(|s| s.parse::<u32>().ok())
            else {
                continue;
            };
            if serve.as_ref().map(|s| s.pid) == Some(pid) {
                continue;
            }
            let cmdline = fs::read_to_string(format!("/proc/{pid}/cmdline")).unwrap_or_default();
            if cmdline.contains("memshard-guest") {
                if let Ok(roll) = smaps::read(Some(pid)) {
                    helpers.push(roll);
                }
            }
        }
    }
    let (cached, dirty) = read_meminfo_pair()?;
    let (tmp_fstype, tmp_used_kb) = tmp_usage();
    let private_jsonl_bytes = fs::metadata(jsonl).map(|m| m.len()).unwrap_or(0);
    let index_dir = jsonl
        .parent()
        .unwrap_or_else(|| Path::new("."))
        .join("private-index");
    Ok(MemReport {
        serve,
        helpers,
        meminfo_cached_kb: cached,
        meminfo_dirty_kb: dirty,
        tmp_fstype,
        tmp_used_kb,
        private_jsonl_bytes,
        private_index_bytes: dir_bytes(&index_dir),
    })
}

pub fn capture_diag(step: &str) -> Result<DiagMem> {
    let serve_pid = find_serve_pid();
    let serve = serve_pid.and_then(|pid| smaps::read(Some(pid)).ok());
    let meminfo_raw = fs::read_to_string("/proc/meminfo").context("read /proc/meminfo")?;
    let meminfo = parse_meminfo(&meminfo_raw);
    let slab_kb = meminfo.get("Slab").copied().unwrap_or(0);
    let page_tables_kb = meminfo.get("PageTables").copied().unwrap_or(0);
    Ok(DiagMem {
        step: step.to_owned(),
        serve_pid,
        serve_rss_kb: serve.as_ref().map(|s| s.rss_kb).unwrap_or(0),
        serve_pss_kb: serve.as_ref().map(|s| s.pss_kb).unwrap_or(0),
        serve_private_dirty_kb: serve.as_ref().map(|s| s.private_dirty_kb).unwrap_or(0),
        meminfo,
        slab_kb,
        page_tables_kb,
        meminfo_raw,
    })
}

pub fn parse_meminfo(text: &str) -> BTreeMap<String, u64> {
    let mut out = BTreeMap::new();
    for line in text.lines() {
        let Some((key, rest)) = line.split_once(':') else {
            continue;
        };
        out.insert(key.trim().to_owned(), parse_kb(rest));
    }
    out
}

fn find_serve_pid() -> Option<u32> {
    crate::serve::find_listener_pid(18080).ok()
}

fn read_meminfo_pair() -> Result<(u64, u64)> {
    let text = fs::read_to_string("/proc/meminfo").context("read /proc/meminfo")?;
    let parsed = parse_meminfo(&text);
    Ok((
        parsed.get("Cached").copied().unwrap_or(0),
        parsed.get("Dirty").copied().unwrap_or(0),
    ))
}

fn parse_kb(rest: &str) -> u64 {
    rest.split_whitespace()
        .next()
        .and_then(|v| v.parse().ok())
        .unwrap_or(0)
}

fn tmp_usage() -> (String, u64) {
    let fstype = fs::read_to_string("/proc/mounts")
        .ok()
        .and_then(|text| {
            text.lines().find_map(|line| {
                let cols: Vec<_> = line.split_whitespace().collect();
                if cols.len() >= 3 && cols[1] == "/tmp" {
                    Some(cols[2].to_string())
                } else {
                    None
                }
            })
        })
        .unwrap_or_else(|| "unknown".into());
    let used = dir_bytes(Path::new("/tmp")) / 1024;
    (fstype, used)
}

fn dir_bytes(dir: &Path) -> u64 {
    let mut total = 0;
    let Ok(entries) = fs::read_dir(dir) else {
        return fs::metadata(dir).map(|m| m.len()).unwrap_or(0);
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            total += dir_bytes(&path);
        } else if let Ok(meta) = entry.metadata() {
            total += meta.len();
        }
    }
    total
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_meminfo_reads_slab_and_page_tables() {
        let text = "\
MemTotal:        2048000 kB
MemFree:          512000 kB
Slab:              12345 kB
PageTables:         6789 kB
";
        let parsed = parse_meminfo(text);
        assert_eq!(parsed.get("Slab").copied(), Some(12345));
        assert_eq!(parsed.get("PageTables").copied(), Some(6789));
        assert_eq!(parsed.get("MemTotal").copied(), Some(2048000));
    }
}
