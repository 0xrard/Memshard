//! Parse `/proc/<pid>/smaps_rollup` for Private_Dirty and related fields.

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
}

pub fn read(pid: Option<u32>) -> Result<SmapsRollup> {
    let pid = pid.unwrap_or_else(std::process::id);
    let path = PathBuf::from(format!("/proc/{pid}/smaps_rollup"));
    let text = fs::read_to_string(&path).with_context(|| format!("read {}", path.display()))?;
    parse(pid, &text)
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
}
