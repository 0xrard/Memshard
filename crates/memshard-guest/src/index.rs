//! Tantivy index helpers. The index is immutable after commit, so read-only
//! queries should not rewrite posting lists.

use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::Path;

use anyhow::{Context, Result};
use serde::Deserialize;
use tantivy::collector::TopDocs;
use tantivy::directory::RamDirectory;
use tantivy::query::QueryParser;
use tantivy::schema::{Schema, Value, STORED, TEXT};
use tantivy::{doc, Directory, Index, IndexReader, IndexWriter, ReloadPolicy, TantivyDocument};

#[derive(Debug, Deserialize)]
struct Record {
    id: u64,
    tenant: u64,
    title: String,
    body: String,
}

pub fn schema() -> Schema {
    let mut builder = Schema::builder();
    builder.add_u64_field("id", STORED);
    builder.add_u64_field("tenant", STORED);
    builder.add_text_field("title", TEXT | STORED);
    builder.add_text_field("body", TEXT);
    builder.build()
}

pub fn build(data: &Path, dir: &Path, ram: bool) -> Result<Index> {
    std::fs::create_dir_all(dir).with_context(|| format!("create {}", dir.display()))?;
    let schema = schema();
    let index = Index::create_in_dir(dir, schema.clone()).context("create on-disk index")?;
    let mut writer: IndexWriter = index.writer(64_000_000).context("index writer")?;
    let id = schema.get_field("id").unwrap();
    let tenant = schema.get_field("tenant").unwrap();
    let title = schema.get_field("title").unwrap();
    let body = schema.get_field("body").unwrap();

    let file = File::open(data).with_context(|| format!("open {}", data.display()))?;
    for line in BufReader::new(file).lines() {
        let line = line?;
        if line.is_empty() {
            continue;
        }
        let record: Record = serde_json::from_str(&line).context("parse dataset line")?;
        writer.add_document(doc!(
            id => record.id,
            tenant => record.tenant,
            title => record.title,
            body => record.body,
        ))?;
    }
    writer.commit().context("commit index")?;
    writer.wait_merging_threads().ok();
    drop(index);

    if ram {
        load_into_ram(dir)
    } else {
        Index::open_in_dir(dir).context("reopen on-disk index")
    }
}

pub fn load_into_ram(dir: &Path) -> Result<Index> {
    let ram = RamDirectory::create();
    for entry in std::fs::read_dir(dir).with_context(|| format!("read {}", dir.display()))? {
        let entry = entry?;
        if !entry.file_type()?.is_file() {
            continue;
        }
        let name = entry.file_name();
        let name_str = name.to_string_lossy();
        // Lock files copied from disk would make the RAM directory look busy.
        if name_str.starts_with(".tantivy-") || name_str.ends_with(".lock") {
            continue;
        }
        let bytes = std::fs::read(entry.path())?;
        ram.atomic_write(Path::new(&name), &bytes)
            .with_context(|| format!("copy {} into RAM", entry.path().display()))?;
        drop(bytes);
        // Read the RAM copy back so those anonymous pages are resident.
        let copied = ram
            .open_read(Path::new(&name))
            .with_context(|| format!("open RAM copy of {}", name_str))?;
        let resident = copied
            .read_bytes()
            .with_context(|| format!("read RAM copy of {}", name_str))?;
        let _touch: u8 = resident
            .as_slice()
            .iter()
            .fold(0, |acc, b| acc.wrapping_add(*b));
    }
    let index = Index::open(ram).context("open RAM index")?;
    warm_index(&index)?;
    Ok(index)
}

fn warm_index(index: &Index) -> Result<()> {
    for term in ["alpha", "bravo", "tenant", "search", "invoice", "region"] {
        let _ = search(index, term, 10)?;
    }
    Ok(())
}

pub fn open_disk(dir: &Path) -> Result<Index> {
    Index::open_in_dir(dir).with_context(|| format!("open index {}", dir.display()))
}

pub fn open_reader(index: &Index) -> Result<IndexReader> {
    index
        .reader_builder()
        .reload_policy(ReloadPolicy::Manual)
        .try_into()
        .context("index reader")
}

pub fn search(index: &Index, query: &str, limit: usize) -> Result<usize> {
    let reader = open_reader(index)?;
    search_with(&reader, index, query, limit)
}

pub fn search_with(
    reader: &IndexReader,
    index: &Index,
    query: &str,
    limit: usize,
) -> Result<usize> {
    let schema = index.schema();
    let title = schema.get_field("title").unwrap();
    let body = schema.get_field("body").unwrap();
    let searcher = reader.searcher();
    let parser = QueryParser::for_index(index, vec![title, body]);
    let query = parser.parse_query(query).context("parse query")?;
    let docs = searcher.search(&query, &TopDocs::with_limit(limit))?;
    // Touch stored fields so the read path is real work, still read-only.
    for (_score, addr) in &docs {
        let retrieved: TantivyDocument = searcher.doc(*addr)?;
        let _ = retrieved.get_first(title).and_then(|v| v.as_str());
    }
    Ok(docs.len())
}

pub fn first_query_from_disk(dir: &Path) -> Result<usize> {
    let index = open_disk(dir)?;
    search(&index, "alpha", 10)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dataset;

    #[test]
    fn index_and_search_round_trip() {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path().join("data.jsonl");
        let index_dir = dir.path().join("index");
        dataset::generate(&data, 32 * 1024, 3).unwrap();
        let index = build(&data, &index_dir, true).unwrap();
        let hits = search(&index, "alpha", 5).unwrap();
        assert!(hits > 0);
        let disk_hits = first_query_from_disk(&index_dir).unwrap();
        assert!(disk_hits > 0);
    }
}
