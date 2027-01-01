//! Per-tenant private overlay. The shared base index stays read-only.
//! Private docs live in a disk-backed Tantivy index and an append-only JSONL file.
//! The Tantivy writer is created for one batch, committed, and dropped.

use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::os::unix::io::AsRawFd;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Mutex;

use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use tantivy::collector::TopDocs;
use tantivy::directory::MmapDirectory;
use tantivy::indexer::NoMergePolicy;
use tantivy::query::QueryParser;
use tantivy::schema::Value;
use tantivy::{doc, Index, IndexReader, IndexWriter, ReloadPolicy, TantivyDocument};

use crate::index::schema;
use crate::sha256;

pub const DEFAULT_JSONL: &str = "/var/lib/memshard/private.jsonl";
/// Tantivy's minimum writer budget. One thread only.
pub const WRITER_BUDGET_BYTES: usize = 15_000_000;
pub const INGEST_BATCH_BYTES: usize = 4 * 1024 * 1024;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Hit {
    pub source: String,
    pub score: f32,
    pub id: u64,
    pub title: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Export {
    pub count: u64,
    pub checksum: String,
    pub jsonl: String,
}

#[derive(Debug, Deserialize)]
struct Record {
    id: u64,
    tenant: u64,
    title: String,
    body: String,
}

pub struct Overlay {
    jsonl: PathBuf,
    index_dir: PathBuf,
    index: Index,
    reader: IndexReader,
    write_lock: Mutex<()>,
    ingest_trim: bool,
}

impl Overlay {
    #[cfg(test)]
    pub fn open(jsonl: &Path) -> Result<Self> {
        Self::open_with_trim(jsonl, false)
    }

    pub fn open_with_trim(jsonl: &Path, ingest_trim: bool) -> Result<Self> {
        if let Some(parent) = jsonl.parent() {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("create {}", parent.display()))?;
        }
        if !jsonl.exists() {
            File::create(jsonl).with_context(|| format!("create {}", jsonl.display()))?;
        }
        let index_dir = jsonl
            .parent()
            .unwrap_or_else(|| Path::new("."))
            .join("private-index");
        if index_dir.exists() {
            std::fs::remove_dir_all(&index_dir)
                .with_context(|| format!("reset {}", index_dir.display()))?;
        }
        std::fs::create_dir_all(&index_dir)
            .with_context(|| format!("create {}", index_dir.display()))?;
        let schema = schema();
        let mmap = MmapDirectory::open(&index_dir).context("open private mmap directory")?;
        let index = Index::open_or_create(mmap, schema.clone()).context("create private index")?;
        let reader = index
            .reader_builder()
            .reload_policy(ReloadPolicy::Manual)
            .try_into()
            .context("private reader")?;
        let overlay = Self {
            jsonl: jsonl.to_path_buf(),
            index_dir,
            index,
            reader,
            write_lock: Mutex::new(()),
            ingest_trim,
        };
        overlay.replay_jsonl()?;
        overlay.drop_file_cache();
        Ok(overlay)
    }

    fn replay_jsonl(&self) -> Result<()> {
        let file =
            File::open(&self.jsonl).with_context(|| format!("open {}", self.jsonl.display()))?;
        self.index_reader(BufReader::new(file), false)?;
        Ok(())
    }

    #[cfg(test)]
    pub fn ingest_jsonl(&self, body: &str) -> Result<Export> {
        self.ingest_reader(BufReader::new(body.as_bytes()))
    }

    pub fn ingest_reader<R: BufRead>(&self, reader: R) -> Result<Export> {
        let _guard = self.write_lock.lock().expect("private write");
        let added = self.index_reader(reader, true)?;
        if added == 0 {
            bail!("ingest body contained no JSONL documents");
        }
        drop(_guard);
        let export = self.export();
        release_heap();
        Ok(export)
    }

    fn index_reader<R: BufRead>(&self, reader: R, append: bool) -> Result<u64> {
        let mut lines = Vec::new();
        for line in reader.lines() {
            let line = line?;
            if line.trim().is_empty() {
                continue;
            }
            let _: Record = serde_json::from_str(&line).context("parse private JSONL line")?;
            lines.push(line);
        }
        if append && !lines.is_empty() {
            let mut out = OpenOptions::new()
                .create(true)
                .append(true)
                .open(&self.jsonl)
                .with_context(|| format!("append {}", self.jsonl.display()))?;
            for line in &lines {
                writeln!(out, "{line}")?;
            }
            out.sync_all()?;
            drop_cache(&self.jsonl);
        }
        let mut batch = Vec::new();
        let mut batch_bytes = 0_usize;
        for line in &lines {
            batch_bytes = batch_bytes.saturating_add(line.len() + 1);
            batch.push(line.clone());
            if batch_bytes >= INGEST_BATCH_BYTES {
                self.commit_batch(&batch)?;
                batch.clear();
                batch_bytes = 0;
            }
        }
        if !batch.is_empty() {
            self.commit_batch(&batch)?;
        }
        Ok(lines.len() as u64)
    }

    fn commit_batch(&self, lines: &[String]) -> Result<()> {
        let schema = self.index.schema();
        let id = schema.get_field("id").unwrap();
        let tenant = schema.get_field("tenant").unwrap();
        let title = schema.get_field("title").unwrap();
        let body = schema.get_field("body").unwrap();
        let mut writer: IndexWriter = self
            .index
            .writer_with_num_threads(1, WRITER_BUDGET_BYTES)
            .context("private writer")?;
        writer.set_merge_policy(Box::new(NoMergePolicy));
        for line in lines {
            let record: Record = serde_json::from_str(line).context("parse private JSONL line")?;
            writer.add_document(doc!(
                id => record.id,
                tenant => record.tenant,
                title => record.title,
                body => record.body,
            ))?;
        }
        writer.commit().context("commit private index")?;
        writer
            .wait_merging_threads()
            .context("drop private writer")?;
        self.reader.reload().context("reload private reader")?;
        self.drop_file_cache();
        release_heap();
        if self.ingest_trim {
            trim_after_ingest(&self.jsonl, &self.index_dir);
        }
        Ok(())
    }

    fn drop_file_cache(&self) {
        drop_cache(&self.jsonl);
        drop_cache_dir(&self.index_dir);
    }

    pub fn search(&self, query: &str, limit: usize) -> Result<Vec<Hit>> {
        search_index(&self.reader, &self.index, query, limit, "private")
    }

    pub fn export(&self) -> Export {
        let jsonl = std::fs::read_to_string(&self.jsonl).unwrap_or_default();
        let count = jsonl.lines().filter(|line| !line.trim().is_empty()).count() as u64;
        Export {
            count,
            checksum: checksum_jsonl(&jsonl),
            jsonl,
        }
    }
}

pub fn search_index(
    reader: &IndexReader,
    index: &Index,
    query: &str,
    limit: usize,
    source: &str,
) -> Result<Vec<Hit>> {
    let schema = index.schema();
    let title = schema.get_field("title").unwrap();
    let body = schema.get_field("body").unwrap();
    let id = schema.get_field("id").unwrap();
    let searcher = reader.searcher();
    let parser = QueryParser::for_index(index, vec![title, body]);
    let query = parser.parse_query(query).context("parse query")?;
    let docs = searcher.search(&query, &TopDocs::with_limit(limit))?;
    let mut hits = Vec::with_capacity(docs.len());
    for (score, addr) in docs {
        let retrieved: TantivyDocument = searcher.doc(addr)?;
        let doc_id = retrieved
            .get_first(id)
            .and_then(|v| v.as_u64())
            .unwrap_or(0);
        let doc_title = retrieved
            .get_first(title)
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_owned();
        hits.push(Hit {
            source: source.to_owned(),
            score,
            id: doc_id,
            title: doc_title,
        });
    }
    Ok(hits)
}

pub fn merge_hits(base: Vec<Hit>, private: Vec<Hit>, limit: usize) -> Vec<Hit> {
    let mut merged = base;
    merged.extend(private);
    merged.sort_by(|a, b| {
        b.score
            .partial_cmp(&a.score)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then_with(|| a.source.cmp(&b.source))
            .then_with(|| a.id.cmp(&b.id))
    });
    merged.truncate(limit);
    merged
}

pub fn query_json(hits: &[Hit]) -> String {
    serde_json::json!({
        "hits": hits.len(),
        "results": hits,
    })
    .to_string()
}

pub fn checksum_jsonl(jsonl: &str) -> String {
    sha256::hex_digest(jsonl.as_bytes())
}

/// Drop cached file pages so guest RAM can fall after ingest.
pub fn drop_cache(path: &Path) {
    let Ok(file) = File::open(path) else {
        return;
    };
    #[cfg(target_os = "linux")]
    {
        const POSIX_FADV_DONTNEED: i32 = 4;
        extern "C" {
            fn posix_fadvise(fd: i32, offset: i64, len: i64, advice: i32) -> i32;
        }
        unsafe {
            posix_fadvise(file.as_raw_fd(), 0, 0, POSIX_FADV_DONTNEED);
        }
    }
    let _ = file;
}

fn drop_cache_dir(dir: &Path) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_file() {
            drop_cache(&path);
        }
    }
}

/// After a private ingest commit: sync, drop this guest's page cache, fstrim.
/// `drop_caches` and `fstrim` run only for `/var/lib/memshard` inside the guest.
pub fn trim_after_ingest(jsonl: &Path, index_dir: &Path) {
    let _ = Command::new("sync").status();
    drop_cache(jsonl);
    drop_cache_dir(index_dir);
    if !guest_private_path(jsonl) {
        return;
    }
    drop_guest_page_cache_if_root();
    fstrim_private_mount(jsonl);
}

fn guest_private_path(path: &Path) -> bool {
    path.starts_with("/var/lib/memshard")
}

fn drop_guest_page_cache_if_root() {
    #[cfg(target_os = "linux")]
    {
        extern "C" {
            fn geteuid() -> u32;
        }
        if unsafe { geteuid() } != 0 {
            return;
        }
        let _ = std::fs::write("/proc/sys/vm/drop_caches", "1\n");
    }
}

fn fstrim_private_mount(path: &Path) {
    let Ok(mounts) = std::fs::read_to_string("/proc/mounts") else {
        return;
    };
    let Some(mount) = longest_mount(path, &mounts) else {
        return;
    };
    let _ = Command::new("fstrim").arg(&mount).status();
}

/// Longest mount point that contains `path`, from `/proc/mounts` text.
pub fn longest_mount(path: &Path, mounts: &str) -> Option<String> {
    let canon = path.canonicalize().unwrap_or_else(|_| path.to_path_buf());
    let mut best: Option<String> = None;
    for line in mounts.lines() {
        let mut parts = line.split_whitespace();
        let Some(_dev) = parts.next() else {
            continue;
        };
        let Some(mnt) = parts.next() else {
            continue;
        };
        let mnt_path = Path::new(mnt);
        if canon.starts_with(mnt_path)
            && best
                .as_ref()
                .map(|current| mnt.len() > current.len())
                .unwrap_or(true)
        {
            best = Some(mnt.to_owned());
        }
    }
    best
}

/// Make glibc return free heap pages promptly. The guest binary is started
/// without a custom environment, so this cannot rely on MALLOC_* vars.
pub fn configure_allocator() {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    {
        const M_TRIM_THRESHOLD: i32 = -1;
        const M_ARENA_MAX: i32 = -8;
        extern "C" {
            fn mallopt(param: i32, value: i32) -> i32;
        }
        unsafe {
            mallopt(M_ARENA_MAX, 1);
            mallopt(M_TRIM_THRESHOLD, 0);
        }
    }
}

/// Ask glibc to return free heap pages. No-op on other libcs.
pub fn release_heap() {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    {
        extern "C" {
            fn malloc_trim(pad: usize) -> i32;
        }
        unsafe {
            malloc_trim(0);
        }
    }
}

/// Split JSONL into batches of at most `max_bytes`, keeping whole lines.
#[cfg(test)]
pub fn chunk_jsonl(jsonl: &str, max_bytes: usize) -> Vec<String> {
    let max_bytes = max_bytes.max(1);
    let mut chunks = Vec::new();
    let mut current = String::new();
    for line in jsonl.lines() {
        if line.trim().is_empty() {
            continue;
        }
        let extra = line.len() + 1;
        if !current.is_empty() && current.len() + extra > max_bytes {
            chunks.push(std::mem::take(&mut current));
        }
        current.push_str(line);
        current.push('\n');
    }
    if !current.is_empty() {
        chunks.push(current);
    }
    chunks
}

#[cfg(test)]
pub fn verify_export(expected: &Export, actual: &Export) -> Result<()> {
    if expected.count != actual.count {
        bail!(
            "private rebase count mismatch: expected {} got {}",
            expected.count,
            actual.count
        );
    }
    if expected.checksum != actual.checksum {
        bail!(
            "private rebase checksum mismatch: expected {} got {}",
            expected.checksum,
            actual.checksum
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dataset;
    use crate::index;

    #[test]
    fn merge_tags_and_orders_by_score() {
        let merged = merge_hits(
            vec![Hit {
                source: "base".into(),
                score: 1.0,
                id: 1,
                title: "base".into(),
            }],
            vec![Hit {
                source: "private".into(),
                score: 2.5,
                id: 9,
                title: "priv".into(),
            }],
            10,
        );
        assert_eq!(merged.len(), 2);
        assert_eq!(merged[0].source, "private");
        assert_eq!(merged[1].source, "base");
        let body = query_json(&merged);
        assert!(body.contains("\"hits\":2"));
        assert!(body.contains("\"source\":\"private\""));
        assert!(body.contains("\"source\":\"base\""));
    }

    #[test]
    fn export_checksum_matches_jsonl_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("private.jsonl");
        let overlay = Overlay::open(&path).unwrap();
        overlay
            .ingest_jsonl("{\"id\":1,\"tenant\":0,\"title\":\"one\",\"body\":\"secret-a\"}\n")
            .unwrap();
        overlay
            .ingest_jsonl("{\"id\":2,\"tenant\":0,\"title\":\"two\",\"body\":\"secret-b\"}\n")
            .unwrap();
        let export = overlay.export();
        assert_eq!(export.count, 2);
        assert_eq!(export.checksum, checksum_jsonl(&export.jsonl));
        assert!(export.jsonl.contains("secret-a"));
        let hits = overlay.search("secret-a", 5).unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].source, "private");
    }

    #[test]
    fn rebase_verification_fails_on_count_or_checksum() {
        let expected = Export {
            count: 2,
            checksum: "aaa".into(),
            jsonl: "x\n".into(),
        };
        let bad_count = Export {
            count: 1,
            checksum: "aaa".into(),
            jsonl: "x\n".into(),
        };
        let bad_sum = Export {
            count: 2,
            checksum: "bbb".into(),
            jsonl: "x\n".into(),
        };
        assert!(verify_export(&expected, &bad_count).is_err());
        assert!(verify_export(&expected, &bad_sum).is_err());
        assert!(verify_export(&expected, &expected).is_ok());
    }

    #[test]
    fn query_merges_base_and_private() {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path().join("data.jsonl");
        let index_dir = dir.path().join("index");
        dataset::generate(&data, 32 * 1024, 3).unwrap();
        let base = index::build(&data, &index_dir, true).unwrap();
        let reader = index::open_reader(&base).unwrap();
        let overlay = Overlay::open(&dir.path().join("private.jsonl")).unwrap();
        overlay
            .ingest_jsonl(
                "{\"id\":99,\"tenant\":0,\"title\":\"private-only\",\"body\":\"zzprivateuniquetoken\"}\n",
            )
            .unwrap();
        let base_hits = search_index(&reader, &base, "alpha", 5, "base").unwrap();
        assert!(!base_hits.is_empty());
        assert!(base_hits.iter().all(|h| h.source == "base"));
        let private_hits = overlay.search("zzprivateuniquetoken", 5).unwrap();
        assert_eq!(private_hits.len(), 1);
        let merged = merge_hits(base_hits, private_hits, 10);
        assert!(merged.iter().any(|h| h.source == "private"));
        let miss = overlay.search("zzprivateuniquetoken-other", 5).unwrap();
        assert!(miss.is_empty());
    }

    #[test]
    fn chunk_jsonl_keeps_lines_and_respects_limit() {
        let mut jsonl = String::new();
        for i in 0..200 {
            jsonl.push_str(&format!(
                "{{\"id\":{i},\"tenant\":0,\"title\":\"t{i}\",\"body\":\"{}\"}}\n",
                "x".repeat(80)
            ));
        }
        let chunks = chunk_jsonl(&jsonl, 2048);
        assert!(chunks.len() > 1);
        for chunk in &chunks {
            assert!(chunk.len() <= 2048 + 200);
            assert!(chunk.ends_with('\n'));
        }
        assert_eq!(chunks.concat(), jsonl);
    }

    #[test]
    fn ingest_reader_commits_batches_over_the_limit() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("private.jsonl");
        let overlay = Overlay::open(&path).unwrap();
        let mut jsonl = String::new();
        let mut n = 0_u64;
        while jsonl.len() < INGEST_BATCH_BYTES + 2048 {
            jsonl.push_str(&format!(
                "{{\"id\":{n},\"tenant\":0,\"title\":\"t{n}\",\"body\":\"batch-body-{n}-{}\"}}\n",
                "y".repeat(120)
            ));
            n += 1;
        }
        let export = overlay.ingest_jsonl(&jsonl).unwrap();
        assert_eq!(export.count, n);
        assert!(overlay.search("batch-body-0", 5).unwrap().len() == 1);
        let last = format!("batch-body-{}", n - 1);
        assert_eq!(overlay.search(&last, 5).unwrap().len(), 1);
    }

    #[test]
    fn rejected_ingest_does_not_partially_apply() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("private.jsonl");
        let overlay = Overlay::open(&path).unwrap();
        overlay
            .ingest_jsonl("{\"id\":1,\"tenant\":0,\"title\":\"one\",\"body\":\"keep-me\"}\n")
            .unwrap();
        let err = overlay
            .ingest_jsonl(
                "{\"id\":2,\"tenant\":0,\"title\":\"two\",\"body\":\"partial-token\"}\n{not-json\n",
            )
            .unwrap_err();
        assert!(err.to_string().contains("parse private JSONL line"));
        let export = overlay.export();
        assert_eq!(export.count, 1);
        assert!(!export.jsonl.contains("partial-token"));
        assert!(overlay.search("partial-token", 5).unwrap().is_empty());
        assert_eq!(overlay.search("keep-me", 5).unwrap().len(), 1);
    }

    #[test]
    fn ingest_trim_runs_after_commit_and_can_be_disabled() {
        let src = include_str!("private.rs");
        let commit = src.find("fn commit_batch").unwrap();
        let trim = src.find("trim_after_ingest").unwrap();
        assert!(commit < trim);
        assert!(src.contains("drop_caches"));
        assert!(src.contains("fstrim"));
        assert!(src.contains("posix_fadvise"));
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("private.jsonl");
        let overlay = Overlay::open_with_trim(&path, false).unwrap();
        overlay
            .ingest_jsonl("{\"id\":1,\"tenant\":0,\"title\":\"one\",\"body\":\"trim-off\"}\n")
            .unwrap();
        assert_eq!(overlay.search("trim-off", 5).unwrap().len(), 1);
        let overlay_on = Overlay::open_with_trim(&dir.path().join("on.jsonl"), true).unwrap();
        overlay_on
            .ingest_jsonl("{\"id\":2,\"tenant\":0,\"title\":\"two\",\"body\":\"trim-on\"}\n")
            .unwrap();
        assert_eq!(overlay_on.search("trim-on", 5).unwrap().len(), 1);
    }

    #[test]
    fn longest_mount_picks_the_private_data_mount() {
        let mounts = "rootfs / rootfs rw 0 0\n/dev/vda /var/lib/memshard ext4 rw 0 0\n";
        assert_eq!(
            longest_mount(Path::new("/var/lib/memshard/private.jsonl"), mounts).as_deref(),
            Some("/var/lib/memshard")
        );
        assert_eq!(
            longest_mount(Path::new("/tmp/other"), mounts).as_deref(),
            Some("/")
        );
    }
}
