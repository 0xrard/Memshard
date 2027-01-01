//! Per-tenant private overlay. The shared base index stays read-only.
//! Private docs live in a small RAM index and an append-only JSONL file.
//! The Tantivy writer is created for one batch, committed, and dropped.

use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use tantivy::collector::TopDocs;
use tantivy::directory::RamDirectory;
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
    index: Index,
    reader: IndexReader,
    write_lock: Mutex<()>,
}

impl Overlay {
    pub fn open(jsonl: &Path) -> Result<Self> {
        if let Some(parent) = jsonl.parent() {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("create {}", parent.display()))?;
        }
        if !jsonl.exists() {
            File::create(jsonl).with_context(|| format!("create {}", jsonl.display()))?;
        }
        let schema = schema();
        let index = Index::open_or_create(RamDirectory::create(), schema.clone())
            .context("create private RAM index")?;
        let reader = index
            .reader_builder()
            .reload_policy(ReloadPolicy::Manual)
            .try_into()
            .context("private reader")?;
        let overlay = Self {
            jsonl: jsonl.to_path_buf(),
            index,
            reader,
            write_lock: Mutex::new(()),
        };
        overlay.replay_jsonl()?;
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
        Ok(self.export())
    }

    fn index_reader<R: BufRead>(&self, reader: R, append: bool) -> Result<u64> {
        let mut batch = Vec::new();
        let mut batch_bytes = 0_usize;
        let mut added = 0_u64;
        let mut out = if append {
            Some(
                OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(&self.jsonl)
                    .with_context(|| format!("append {}", self.jsonl.display()))?,
            )
        } else {
            None
        };
        for line in reader.lines() {
            let line = line?;
            if line.trim().is_empty() {
                continue;
            }
            let _: Record = serde_json::from_str(&line).context("parse private JSONL line")?;
            if let Some(file) = out.as_mut() {
                writeln!(file, "{line}")?;
            }
            batch_bytes = batch_bytes.saturating_add(line.len() + 1);
            batch.push(line);
            added += 1;
            if batch_bytes >= INGEST_BATCH_BYTES {
                self.commit_batch(&batch)?;
                batch.clear();
                batch_bytes = 0;
            }
        }
        if let Some(file) = out.as_mut() {
            file.sync_all()?;
        }
        if !batch.is_empty() {
            self.commit_batch(&batch)?;
        }
        Ok(added)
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
        release_heap();
        Ok(())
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
}
