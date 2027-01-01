//! Deterministic synthetic dataset. Generation is local: no network.

use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::Path;

use anyhow::{Context, Result};

const WORDS: &[&str] = &[
    "alpha",
    "bravo",
    "charlie",
    "delta",
    "echo",
    "foxtrot",
    "golf",
    "hotel",
    "india",
    "juliet",
    "kilo",
    "lima",
    "mike",
    "november",
    "oscar",
    "papa",
    "quebec",
    "romeo",
    "sierra",
    "tango",
    "uniform",
    "victor",
    "whiskey",
    "xray",
    "yankee",
    "zulu",
    "tenant",
    "query",
    "index",
    "shard",
    "memory",
    "search",
    "analytics",
    "report",
    "invoice",
    "customer",
    "order",
    "region",
    "sku",
];

/// Write JSONL until the file is at least `target_bytes`. Returns bytes written.
pub fn generate(path: &Path, target_bytes: u64, seed: u64) -> Result<u64> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).with_context(|| format!("create {}", parent.display()))?;
    }
    let file = File::create(path).with_context(|| format!("create {}", path.display()))?;
    let mut out = BufWriter::new(file);
    let mut written = 0_u64;
    let mut id = 0_u64;
    let mut state = seed | 1;
    while written < target_bytes {
        let title = sentence(&mut state, 8);
        let body = sentence(&mut state, 48);
        // Unique tokens keep Tantivy from collapsing a multi-GiB JSONL file
        // into a tiny compressed index. The kill-test needs multi-GiB RSS.
        let unique = unique_tokens(&mut state, 24);
        let tenant = id % 8;
        let line = format!(
            "{{\"id\":{id},\"tenant\":{tenant},\"title\":\"{title}\",\"body\":\"{body} {unique}\"}}\n"
        );
        out.write_all(line.as_bytes())?;
        written += line.len() as u64;
        id += 1;
    }
    out.flush()?;
    Ok(written)
}

fn unique_tokens(state: &mut u64, count: usize) -> String {
    let mut parts = Vec::with_capacity(count);
    for _ in 0..count {
        *state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
        parts.push(format!("u{state:016x}"));
    }
    parts.join(" ")
}

fn sentence(state: &mut u64, words: usize) -> String {
    let mut parts = Vec::with_capacity(words);
    for _ in 0..words {
        *state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
        let idx = (*state as usize) % WORDS.len();
        parts.push(WORDS[idx]);
    }
    parts.join(" ")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generate_reaches_requested_size() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("data.jsonl");
        let written = generate(&path, 64 * 1024, 7).unwrap();
        assert!(written >= 64 * 1024);
        let meta = std::fs::metadata(&path).unwrap();
        assert_eq!(meta.len(), written);
        let text = std::fs::read_to_string(&path).unwrap();
        assert!(text.contains("\"tenant\":"));
        assert!(text.lines().count() > 10);
    }

    #[test]
    fn generate_is_deterministic() {
        let dir = tempfile::tempdir().unwrap();
        let a = dir.path().join("a.jsonl");
        let b = dir.path().join("b.jsonl");
        generate(&a, 8 * 1024, 99).unwrap();
        generate(&b, 8 * 1024, 99).unwrap();
        assert_eq!(std::fs::read(&a).unwrap(), std::fs::read(&b).unwrap());
    }
}
