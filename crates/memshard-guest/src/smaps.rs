//! Parse `/proc/<pid>/smaps_rollup` and a compact `/proc/<pid>/smaps` VMA summary.

use std::fs;
use std::path::PathBuf;

use anyhow::{Context, Result};
use serde::Serialize;

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct SmapsRollup {
    pub pid: u32,
    pub rss_kb: u64,
    pub pss_kb: u64,
    pub private_dirty_kb: u64,
    pub private_clean_kb: u64,
    pub shared_clean_kb: u64,
    pub shared_dirty_kb: u64,
    pub anon_private_dirty_kb: u64,
    pub file_private_dirty_kb: u64,
    pub vma_count: u64,
}

pub fn read(pid: Option<u32>) -> Result<SmapsRollup> {
    let pid = pid.unwrap_or_else(std::process::id);
    let path = PathBuf::from(format!("/proc/{pid}/smaps_rollup"));
    let text = fs::read_to_string(&path).with_context(|| format!("read {}", path.display()))?;
    let mut rollup = parse(pid, &text)?;
    if let Ok(vma) = read_vma_summary(pid) {
        rollup.anon_private_dirty_kb = vma.anon_private_dirty_kb;
        rollup.file_private_dirty_kb = vma.file_private_dirty_kb;
        rollup.vma_count = vma.vma_count;
    }
    Ok(rollup)
}

pub fn parse(pid: u32, text: &str) -> Result<SmapsRollup> {
    let mut rollup = SmapsRollup {
        pid,
        rss_kb: 0,
        pss_kb: 0,
        private_dirty_kb: 0,
        private_clean_kb: 0,
        shared_clean_kb: 0,
        shared_dirty_kb: 0,
        anon_private_dirty_kb: 0,
        file_private_dirty_kb: 0,
        vma_count: 0,
    };
    for line in text.lines() {
        let Some((key, rest)) = line.split_once(':') else {
            continue;
        };
        let kb = rest
            .split_whitespace()
            .next()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(0);
        match key {
            "Rss" => rollup.rss_kb = kb,
            "Pss" => rollup.pss_kb = kb,
            "Private_Dirty" => rollup.private_dirty_kb = kb,
            "Private_Clean" => rollup.private_clean_kb = kb,
            "Shared_Clean" => rollup.shared_clean_kb = kb,
            "Shared_Dirty" => rollup.shared_dirty_kb = kb,
            _ => {}
        }
    }
    Ok(rollup)
}

struct VmaSummary {
    anon_private_dirty_kb: u64,
    file_private_dirty_kb: u64,
    vma_count: u64,
}

fn read_vma_summary(pid: u32) -> Result<VmaSummary> {
    let path = PathBuf::from(format!("/proc/{pid}/smaps"));
    let text = fs::read_to_string(&path).with_context(|| format!("read {}", path.display()))?;
    Ok(parse_vma_summary(&text))
}

fn parse_vma_summary(text: &str) -> VmaSummary {
    let mut summary = VmaSummary {
        anon_private_dirty_kb: 0,
        file_private_dirty_kb: 0,
        vma_count: 0,
    };
    let mut current_file_backed = false;
    let mut in_vma = false;
    for line in text.lines() {
        if is_vma_header(line) {
            summary.vma_count += 1;
            in_vma = true;
            current_file_backed = vma_is_file_backed(line);
            continue;
        }
        if !in_vma {
            continue;
        }
        if let Some(rest) = line.strip_prefix("Private_Dirty:") {
            let kb = rest
                .split_whitespace()
                .next()
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(0);
            if current_file_backed {
                summary.file_private_dirty_kb += kb;
            } else {
                summary.anon_private_dirty_kb += kb;
            }
        }
    }
    summary
}

fn is_vma_header(line: &str) -> bool {
    let Some((range, _)) = line.split_once(' ') else {
        return false;
    };
    range.contains('-') && range.chars().all(|c| c.is_ascii_hexdigit() || c == '-')
}

fn vma_is_file_backed(header: &str) -> bool {
    header
        .split_whitespace()
        .nth(5)
        .map(|path| path.starts_with('/'))
        .unwrap_or(false)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_smaps_rollup() {
        let text = "\
Rss:                2048 kB
Pss:                1024 kB
Shared_Clean:        512 kB
Shared_Dirty:          0 kB
Private_Clean:       256 kB
Private_Dirty:       128 kB
";
        let parsed = parse(42, text).unwrap();
        assert_eq!(parsed.pid, 42);
        assert_eq!(parsed.rss_kb, 2048);
        assert_eq!(parsed.private_dirty_kb, 128);
        assert_eq!(parsed.private_clean_kb, 256);
    }

    #[test]
    fn parse_vma_splits_anon_and_file_dirty() {
        let text = "\
7f00-7f01 rw-p 00000000 00:00 0
Private_Dirty:       40 kB
7f10-7f20 r--p 00000000 08:01 123 /var/lib/memshard/index/meta.json
Private_Dirty:       10 kB
";
        let summary = parse_vma_summary(text);
        assert_eq!(summary.vma_count, 2);
        assert_eq!(summary.anon_private_dirty_kb, 40);
        assert_eq!(summary.file_private_dirty_kb, 10);
    }
}
