//! Tiny HTTP query server bound to localhost. Forks keep this process from the point.

use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use tantivy::Index;

use crate::index;

pub fn serve(dir: &Path, listen: &str, ram: bool) -> Result<()> {
    let index = if ram {
        index::load_into_ram(dir)?
    } else {
        index::open_disk(dir)?
    };
    // Keep one reader for the life of the server so read-only queries do not
    // rebuild Tantivy state on every request.
    let reader = index::open_reader(&index)?;
    let _ = index::search_with(&reader, &index, "alpha", 10)?;
    let index = Arc::new(index);
    let reader = Arc::new(reader);
    let listener = TcpListener::bind(listen).with_context(|| format!("bind {listen}"))?;
    eprintln!("memshard-guest serving on {listen}");
    for stream in listener.incoming() {
        let stream = stream?;
        let index = Arc::clone(&index);
        let reader = Arc::clone(&reader);
        std::thread::spawn(move || {
            let _ = handle(stream, &reader, &index);
        });
    }
    Ok(())
}

fn handle(mut stream: TcpStream, index_reader: &tantivy::IndexReader, index: &Index) -> Result<()> {
    stream.set_read_timeout(Some(Duration::from_secs(10)))?;
    stream.set_write_timeout(Some(Duration::from_secs(10)))?;
    let mut reader = BufReader::new(stream.try_clone()?);
    let mut request_line = String::new();
    reader.read_line(&mut request_line)?;
    // Drain headers.
    loop {
        let mut line = String::new();
        reader.read_line(&mut line)?;
        if line == "\r\n" || line == "\n" || line.is_empty() {
            break;
        }
    }
    let path = request_line.split_whitespace().nth(1).unwrap_or("/");
    let (status, body) = route(path, index_reader, index);
    let response = format!(
        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(response.as_bytes())?;
    Ok(())
}

fn route(path: &str, reader: &tantivy::IndexReader, index: &Index) -> (&'static str, String) {
    if path.starts_with("/health") {
        return ("200 OK", "{\"ok\":true}".into());
    }
    if path.starts_with("/query") {
        let q = query_param(path, "q").unwrap_or_else(|| "alpha".into());
        let n = query_param(path, "n")
            .and_then(|v| v.parse().ok())
            .unwrap_or(10);
        return match index::search_with(reader, index, &q, n) {
            Ok(hits) => ("200 OK", format!("{{\"hits\":{hits}}}")),
            Err(err) => (
                "500 Internal Server Error",
                format!("{{\"error\":\"{err}\"}}"),
            ),
        };
    }
    ("404 Not Found", "{\"error\":\"not found\"}".into())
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
    let mut latencies = Vec::new();
    let mut i = 0_u32;
    loop {
        if let Some(limit) = queries {
            if i >= limit {
                break;
            }
        }
        if let Some(end) = deadline {
            if std::time::Instant::now() >= end && !latencies.is_empty() {
                break;
            }
        }
        if queries.is_none() && duration_secs.is_none() {
            break;
        }
        let q = terms[i as usize % terms.len()];
        let q_started = std::time::Instant::now();
        let body = http_get(addr, &format!("/query?q={q}&n=10"))?;
        latencies.push(q_started.elapsed().as_micros() as u64);
        if let Some(n) = body
            .split("\"hits\":")
            .nth(1)
            .and_then(|rest| rest.split('}').next())
            .and_then(|n| n.parse::<u64>().ok())
        {
            hits += n;
        }
        i = i.saturating_add(1);
        if queries.is_none() && deadline.is_none() {
            break;
        }
    }
    latencies.sort_unstable();
    Ok(WorkloadReport {
        queries: latencies.len() as u64,
        hits,
        duration_ms: started.elapsed().as_millis() as u64,
        p50_us: percentile(&latencies, 50),
        p99_us: percentile(&latencies, 99),
    })
}

fn percentile(sorted: &[u64], pct: u64) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    let idx = ((sorted.len() as u64 - 1) * pct / 100) as usize;
    sorted[idx]
}

fn http_get(addr: &str, path: &str) -> Result<String> {
    let mut stream = TcpStream::connect(addr).with_context(|| format!("connect {addr}"))?;
    stream.set_read_timeout(Some(Duration::from_secs(15)))?;
    let req = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    stream.write_all(req.as_bytes())?;
    let mut reader = BufReader::new(stream);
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
    Ok(body)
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
