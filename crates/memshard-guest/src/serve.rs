//! Tiny HTTP query server bound to localhost. Forks keep this process from the point.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use tantivy::Index;

use crate::index;
use crate::private::{self, Overlay};

const MAX_BODY: usize = 8 * 1024 * 1024;

pub fn serve_with_private(
    dir: &Path,
    listen: &str,
    ram: bool,
    jsonl: &Path,
    ingest_trim: bool,
) -> Result<()> {
    private::configure_allocator();
    let index = if ram {
        index::load_into_ram(dir)?
    } else {
        index::open_disk(dir)?
    };
    // Keep one reader for the life of the server so read-only queries do not
    // rebuild Tantivy state on every request.
    let reader = index::open_reader(&index)?;
    let _ = index::search_with(&reader, &index, "alpha", 10)?;
    let overlay = Overlay::open_with_trim(jsonl, ingest_trim)?;
    let index = Arc::new(index);
    let reader = Arc::new(reader);
    let overlay = Arc::new(overlay);
    let listener = TcpListener::bind(listen).with_context(|| format!("bind {listen}"))?;
    eprintln!("memshard-guest serving on {listen}");
    for stream in listener.incoming() {
        let stream = stream?;
        let index = Arc::clone(&index);
        let reader = Arc::clone(&reader);
        let overlay = Arc::clone(&overlay);
        std::thread::spawn(move || {
            let _ = handle(stream, &reader, &index, &overlay);
        });
    }
    Ok(())
}

fn handle(
    mut stream: TcpStream,
    index_reader: &tantivy::IndexReader,
    index: &Index,
    overlay: &Overlay,
) -> Result<()> {
    stream.set_read_timeout(Some(Duration::from_secs(30)))?;
    stream.set_write_timeout(Some(Duration::from_secs(30)))?;
    let mut reader = BufReader::new(stream.try_clone()?);
    let mut request_line = String::new();
    reader.read_line(&mut request_line)?;
    let mut content_length = 0_usize;
    loop {
        let mut line = String::new();
        reader.read_line(&mut line)?;
        if line == "\r\n" || line == "\n" || line.is_empty() {
            break;
        }
        let lower = line.to_ascii_lowercase();
        if let Some(rest) = lower.strip_prefix("content-length:") {
            content_length = rest.trim().parse().unwrap_or(0);
        }
    }
    if content_length > MAX_BODY {
        let body = "{\"error\":\"body too large\"}";
        let response = format!(
            "HTTP/1.1 413 Payload Too Large\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        stream.write_all(response.as_bytes())?;
        return Ok(());
    }
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or("GET").to_owned();
    let path = parts.next().unwrap_or("/").to_owned();
    let (status, body) = if method == "POST" && path.starts_with("/docs") {
        let limited = reader.take(content_length as u64);
        match overlay.ingest_reader(BufReader::new(limited)) {
            Ok(export) => (
                "200 OK",
                serde_json::json!({"ok":true,"count":export.count,"checksum":export.checksum})
                    .to_string(),
            ),
            Err(err) => ("400 Bad Request", format!("{{\"error\":\"{err}\"}}")),
        }
    } else {
        let mut body_bytes = Vec::new();
        if content_length > 0 {
            let mut remaining = content_length;
            let mut chunk = [0_u8; 64 * 1024];
            while remaining > 0 {
                let want = remaining.min(chunk.len());
                let n = reader.read(&mut chunk[..want])?;
                if n == 0 {
                    break;
                }
                body_bytes.extend_from_slice(&chunk[..n]);
                remaining -= n;
            }
        }
        let body_text = String::from_utf8_lossy(&body_bytes);
        route(&method, &path, &body_text, index_reader, index, overlay)
    };
    let response = format!(
        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(response.as_bytes())?;
    Ok(())
}

fn route(
    method: &str,
    path: &str,
    body: &str,
    reader: &tantivy::IndexReader,
    index: &Index,
    overlay: &Overlay,
) -> (&'static str, String) {
    if path.starts_with("/health") {
        return ("200 OK", "{\"ok\":true}".into());
    }
    if path.starts_with("/query") {
        if fail_inject_enabled() {
            return (
                "500 Internal Server Error",
                "{\"error\":\"canary fail inject\"}".into(),
            );
        }
        let q = query_param(path, "q").unwrap_or_else(|| "alpha".into());
        let n = query_param(path, "n")
            .and_then(|v| v.parse().ok())
            .unwrap_or(10);
        return match merged_query(reader, index, overlay, &q, n) {
            Ok(json) => ("200 OK", json),
            Err(err) => (
                "500 Internal Server Error",
                format!("{{\"error\":\"{err}\"}}"),
            ),
        };
    }
    if method == "POST" && path.starts_with("/docs") {
        return match overlay.ingest_reader(std::io::BufReader::new(body.as_bytes())) {
            Ok(export) => (
                "200 OK",
                serde_json::json!({"ok":true,"count":export.count,"checksum":export.checksum})
                    .to_string(),
            ),
            Err(err) => ("400 Bad Request", format!("{{\"error\":\"{err}\"}}")),
        };
    }
    if path.starts_with("/export") {
        return match serde_json::to_string(&overlay.export()) {
            Ok(json) => ("200 OK", json),
            Err(err) => (
                "500 Internal Server Error",
                format!("{{\"error\":\"{err}\"}}"),
            ),
        };
    }
    if path.starts_with("/private") {
        let export = overlay.export();
        return (
            "200 OK",
            serde_json::json!({"count":export.count,"checksum":export.checksum}).to_string(),
        );
    }
    ("404 Not Found", "{\"error\":\"not found\"}".into())
}

fn merged_query(
    reader: &tantivy::IndexReader,
    index: &Index,
    overlay: &Overlay,
    q: &str,
    n: usize,
) -> Result<String> {
    let base = private::search_index(reader, index, q, n, "base")?;
    let private_hits = overlay.search(q, n)?;
    let merged = private::merge_hits(base, private_hits, n);
    Ok(private::query_json(&merged))
}

pub const FAIL_INJECT_PATH: &str = "/var/lib/memshard/canary-fail";

pub fn fail_inject_enabled() -> bool {
    Path::new(FAIL_INJECT_PATH).exists()
}

fn query_param(path: &str, key: &str) -> Option<String> {
    let query = path.split_once('?')?.1;
    for pair in query.split('&') {
        let mut parts = pair.splitn(2, '=');
        if parts.next() == Some(key) {
            return parts.next().map(ToOwned::to_owned);
        }
    }
    None
}

#[derive(Debug, serde::Serialize)]
pub struct WorkloadReport {
    pub queries: u64,
    pub successes: u64,
    pub errors: u64,
    pub hits: u64,
    pub duration_ms: u64,
    pub p50_us: u64,
    pub p99_us: u64,
}

pub fn run_workload(addr: &str, queries: u32) -> Result<WorkloadReport> {
    run_workload_for(addr, Some(queries), None)
}

pub fn run_workload_for(
    addr: &str,
    queries: Option<u32>,
    duration_secs: Option<u64>,
) -> Result<WorkloadReport> {
    let terms = ["alpha", "bravo", "tenant", "search", "invoice", "region"];
    let started = std::time::Instant::now();
    let deadline = duration_secs.map(|s| started + std::time::Duration::from_secs(s));
    let mut hits = 0_u64;
    let mut successes = 0_u64;
    let mut errors = 0_u64;
    let mut latencies = Vec::new();
    let mut i = 0_u32;
    loop {
        if let Some(limit) = queries {
            if i >= limit {
                break;
            }
        }
        if let Some(end) = deadline {
            if std::time::Instant::now() >= end && i > 0 {
                break;
            }
        }
        if queries.is_none() && duration_secs.is_none() {
            break;
        }
        let q = terms[i as usize % terms.len()];
        let q_started = std::time::Instant::now();
        match http_get(addr, &format!("/query?q={q}&n=10")) {
            Ok((200, body)) => {
                if let Some(n) = parse_hits(&body) {
                    successes += 1;
                    hits += n;
                    latencies.push(q_started.elapsed().as_micros() as u64);
                } else {
                    errors += 1;
                }
            }
            Ok(_) | Err(_) => {
                errors += 1;
            }
        }
        i = i.saturating_add(1);
        if queries.is_none() && deadline.is_none() {
            break;
        }
    }
    latencies.sort_unstable();
    Ok(WorkloadReport {
        queries: successes,
        successes,
        errors,
        hits,
        duration_ms: started.elapsed().as_millis() as u64,
        p50_us: percentile(&latencies, 50),
        p99_us: percentile(&latencies, 99),
    })
}

/// One read-only query against a local serve process. Used by `memshard query`.
pub fn query_once(addr: &str, q: &str, n: u32) -> Result<(u16, String)> {
    let path = format!("/query?q={}&n={n}", urlencoding_lite(q));
    http_get(addr, &path)
}

fn urlencoding_lite(raw: &str) -> String {
    let mut out = String::new();
    for b in raw.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char);
            }
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

fn parse_hits(body: &str) -> Option<u64> {
    let rest = body.split("\"hits\":").nth(1)?;
    let digits: String = rest
        .chars()
        .skip_while(|c| c.is_whitespace())
        .take_while(|c| c.is_ascii_digit())
        .collect();
    digits.parse().ok()
}

pub fn ingest_file(addr: &str, path: &Path) -> Result<(u16, String)> {
    use std::io::{BufRead, BufReader};
    let file = std::fs::File::open(path).with_context(|| format!("open {}", path.display()))?;
    let mut last = (200, "{\"ok\":true,\"count\":0,\"checksum\":\"\"}".into());
    let mut batch = String::new();
    for line in BufReader::new(file).lines() {
        let line = line?;
        if line.trim().is_empty() {
            continue;
        }
        if !batch.is_empty() && batch.len() + line.len() + 1 > private::INGEST_BATCH_BYTES {
            last = http_post(addr, "/docs", &batch)?;
            if last.0 != 200 {
                return Ok(last);
            }
            batch.clear();
        }
        batch.push_str(&line);
        batch.push('\n');
    }
    if !batch.is_empty() {
        last = http_post(addr, "/docs", &batch)?;
    }
    private::drop_cache(path);
    Ok(last)
}

pub fn export_once(addr: &str) -> Result<(u16, String)> {
    http_get(addr, "/export")
}

pub fn private_once(addr: &str) -> Result<(u16, String)> {
    http_get(addr, "/private")
}

/// GET `/health`. This path returns `{"ok":true}` and does not search the index.
pub fn check_health(addr: &str) -> Result<()> {
    let (status, body) = http_get(addr, "/health")?;
    if status == 200 && body.contains("\"ok\":true") {
        Ok(())
    } else {
        anyhow::bail!("health check failed: status {status} body {body}")
    }
}

fn percentile(sorted: &[u64], pct: u64) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    let idx = ((sorted.len() as u64 - 1) * pct / 100) as usize;
    sorted[idx]
}

fn http_get(addr: &str, path: &str) -> Result<(u16, String)> {
    http_exchange(addr, "GET", path, None)
}

fn http_post(addr: &str, path: &str, body: &str) -> Result<(u16, String)> {
    http_exchange(addr, "POST", path, Some(body))
}

fn http_exchange(
    addr: &str,
    method: &str,
    path: &str,
    body: Option<&str>,
) -> Result<(u16, String)> {
    let mut stream = TcpStream::connect(addr).with_context(|| format!("connect {addr}"))?;
    stream.set_read_timeout(Some(Duration::from_secs(30)))?;
    stream.set_write_timeout(Some(Duration::from_secs(30)))?;
    let payload = body.unwrap_or("");
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/x-ndjson\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{payload}",
        payload.len()
    );
    stream.write_all(req.as_bytes())?;
    let mut reader = BufReader::new(stream);
    let mut status_line = String::new();
    reader.read_line(&mut status_line)?;
    let status = parse_status(&status_line)?;
    let mut body = String::new();
    let mut in_body = false;
    loop {
        let mut line = String::new();
        let n = reader.read_line(&mut line)?;
        if n == 0 {
            break;
        }
        if in_body {
            body.push_str(&line);
        } else if line == "\r\n" || line == "\n" {
            in_body = true;
        }
    }
    Ok((status, body))
}

fn parse_status(status_line: &str) -> Result<u16> {
    status_line
        .split_whitespace()
        .nth(1)
        .and_then(|code| code.parse().ok())
        .with_context(|| format!("parse HTTP status from {status_line:?}"))
}

pub fn find_listener_pid(port: u16) -> Result<u32> {
    let needle = format!(":{port:04X}");
    let tcp = std::fs::read_to_string("/proc/net/tcp").context("read /proc/net/tcp")?;
    let mut inode = None;
    for line in tcp.lines().skip(1) {
        let cols: Vec<&str> = line.split_whitespace().collect();
        if cols.len() < 10 {
            continue;
        }
        if cols[1].ends_with(&needle) && cols[3] == "0A" {
            inode = Some(cols[9].to_string());
            break;
        }
    }
    let inode = inode.context("listener inode not found")?;
    for entry in std::fs::read_dir("/proc")? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(pid) = name.to_str().and_then(|s| s.parse::<u32>().ok()) else {
            continue;
        };
        let fd_dir = entry.path().join("fd");
        let Ok(fds) = std::fs::read_dir(fd_dir) else {
            continue;
        };
        for fd in fds.flatten() {
            if let Ok(target) = std::fs::read_link(fd.path()) {
                if target
                    .to_string_lossy()
                    .contains(&format!("socket:[{inode}]"))
                {
                    return Ok(pid);
                }
            }
        }
    }
    anyhow::bail!("no process owns listener inode {inode}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_status_reads_http_code() {
        assert_eq!(parse_status("HTTP/1.1 200 OK\r\n").unwrap(), 200);
        assert_eq!(
            parse_status("HTTP/1.1 500 Internal Server Error\r\n").unwrap(),
            500
        );
    }

    #[test]
    fn parse_hits_requires_hits_field() {
        assert_eq!(parse_hits("{\"hits\":3}"), Some(3));
        assert_eq!(parse_hits("{\"hits\":3,\"results\":[]}"), Some(3));
        assert_eq!(parse_hits("{\"error\":\"boom\"}"), None);
    }

    #[test]
    fn query_path_does_not_trim_heap_after_every_request() {
        let src = include_str!("serve.rs");
        let handle = src.find("fn handle(").unwrap();
        let route = src.find("fn route(").unwrap();
        let handle_src = &src[handle..route];
        assert!(
            !handle_src.contains("release_heap"),
            "malloc_trim must not run after every query request"
        );
        let private = include_str!("private.rs");
        assert!(private.contains("release_heap()"));
        let ingest = private.find("pub fn ingest_reader").unwrap();
        let commit = private.find("writer.commit()").unwrap();
        assert!(private[ingest..].contains("release_heap()"));
        assert!(private[commit..].contains("release_heap()"));
    }

    #[test]
    fn ingest_batches_stay_under_the_body_cap() {
        const { assert!(private::INGEST_BATCH_BYTES <= MAX_BODY) };
        assert_eq!(MAX_BODY, 8 * 1024 * 1024);
        let mut jsonl = String::new();
        for i in 0..80_000 {
            jsonl.push_str(&format!(
                "{{\"id\":{i},\"tenant\":0,\"title\":\"t{i}\",\"body\":\"{}\"}}\n",
                "z".repeat(80)
            ));
        }
        assert!(jsonl.len() > 8 * 1024 * 1024);
        let chunks = private::chunk_jsonl(&jsonl, private::INGEST_BATCH_BYTES);
        assert!(chunks.len() > 1);
        for chunk in chunks {
            assert!(chunk.len() <= MAX_BODY);
        }
    }
}
