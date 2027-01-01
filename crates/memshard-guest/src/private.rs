//! Per-tenant private overlay. The shared base index stays read-only.
//! Private docs live in a small RAM index and an append-only JSONL file.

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
    writer: Mutex<IndexWriter>,
    lines: Mutex<Vec<String>>,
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
        let writer: IndexWriter = index.writer(15_000_000).context("private writer")?;
        let reader = index
            .reader_builder()
            .reload_policy(ReloadPolicy::Manual)
            .try_into()
            .context("private reader")?;
        let overlay = Self {
            jsonl: jsonl.to_path_buf(),
            index,
            reader,
            writer: Mutex::new(writer),
            lines: Mutex::new(Vec::new()),
        };
        overlay.replay_jsonl()?;
        Ok(overlay)
    }

    fn replay_jsonl(&self) -> Result<()> {
        let file =
            File::open(&self.jsonl).with_context(|| format!("open {}", self.jsonl.display()))?;
        let mut lines = Vec::new();
        for line in BufReader::new(file).lines() {
            let line = line?;
            if line.trim().is_empty() {
                continue;
            }
            lines.push(line);
        }
        if !lines.is_empty() {
            self.index_lines(&lines)?;
        }
        *self.lines.lock().expect("private lines") = lines;
        Ok(())
    }

    pub fn ingest_jsonl(&self, body: &str) -> Result<Export> {
        let mut incoming = Vec::new();
        for line in body.lines() {
            if line.trim().is_empty() {
                continue;
            }
            let _: Record = serde_json::from_str(line).context("parse private JSONL line")?;
            incoming.push(line.to_owned());
        }
        if incoming.is_empty() {
            bail!("ingest body contained no JSONL documents");
        }
        {
            let mut file = OpenOptions::new()
                .create(true)
                .append(true)
                .open(&self.jsonl)
                .with_context(|| format!("append {}", self.jsonl.display()))?;
            for line in &incoming {
                writeln!(file, "{line}")?;
            }
            file.sync_all()?;
        }
        self.index_lines(&incoming)?;
        self.lines.lock().expect("private lines").extend(incoming);
        Ok(self.export())
    }

    fn index_lines(&self, lines: &[String]) -> Result<()> {
        let schema = self.index.schema();
        let id = schema.get_field("id").unwrap();
        let tenant = schema.get_field("tenant").unwrap();
        let title = schema.get_field("title").unwrap();
        let body = schema.get_field("body").unwrap();
        let mut writer = self.writer.lock().expect("private writer");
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
        drop(writer);
        self.reader.reload().context("reload private reader")?;
        Ok(())
    }

    pub fn search(&self, query: &str, limit: usize) -> Result<Vec<Hit>> {
        search_index(&self.reader, &self.index, query, limit, "private")
    }

    pub fn export(&self) -> Export {
        let lines = self.lines.lock().expect("private lines");
        let jsonl = if lines.is_empty() {
            String::new()
        } else {
            let mut out = lines.join("\n");
            out.push('\n');
            out
        };
        Export {
            count: lines.len() as u64,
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
}
