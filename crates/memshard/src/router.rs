//! Small HTTP router. Queries are forwarded by exec into the tenant VM so the
//! guest server can stay bound to localhost. Idle tenants hibernate; a query wakes them.

use std::sync::Arc;
use std::time::Duration;

use anyhow::{bail, Result};
use memshard_killtest::live::LiveCluster;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Mutex;

use crate::cli::Cli;
use crate::guest;
use crate::ops::{ensure_awake, hibernate_idle};
use crate::state::{validate_tenant_name, GenerationState};

pub async fn serve(cli: &Cli, listen: &str, idle_secs: u64) -> Result<()> {
    let _ = GenerationState::load(&cli.state_dir)?;
    let cluster = Arc::new(LiveCluster::connect().await?);
    let state_lock = Arc::new(Mutex::new(()));
    let listener = TcpListener::bind(listen).await?;
    println!("memshard router listening on {listen}; idle_secs={idle_secs}");
    if idle_secs > 0 {
        let cluster = cluster.clone();
        let state_dir = cli.state_dir.clone();
        let state_lock = state_lock.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(5)).await;
                let _guard = state_lock.lock().await;
                let Ok(mut state) = GenerationState::load(&state_dir) else {
                    continue;
                };
                if hibernate_idle(cluster.as_ref(), &mut state, idle_secs)
                    .await
                    .is_ok()
                {
                    let _ = state.save(&state_dir);
                }
            }
        });
    }
    loop {
        let (stream, _) = listener.accept().await?;
        let state_dir = cli.state_dir.clone();
        let cluster = cluster.clone();
        let state_lock = state_lock.clone();
        tokio::spawn(async move {
            let _ = handle(stream, &state_dir, cluster, state_lock).await;
        });
    }
}

async fn handle(
    mut stream: TcpStream,
    state_dir: &std::path::Path,
    cluster: Arc<LiveCluster>,
    state_lock: Arc<Mutex<()>>,
) -> Result<()> {
    let mut buf = vec![0_u8; 4096];
    let n = stream.read(&mut buf).await?;
    let req = String::from_utf8_lossy(&buf[..n]);
    let path = req
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .unwrap_or("/");
    let (status, body) = route(path, state_dir, cluster.as_ref(), &state_lock).await;
    let response = format!(
        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(response.as_bytes()).await?;
    Ok(())
}

async fn route(
    path: &str,
    state_dir: &std::path::Path,
    cluster: &LiveCluster,
    state_lock: &Mutex<()>,
) -> (&'static str, String) {
    match route_inner(path, state_dir, cluster, state_lock).await {
        Ok(body) => ("200 OK", body),
        Err(err) => {
            let msg = err.to_string();
            let status = if msg.contains("not found") || msg.contains("unknown tenant") {
                "404 Not Found"
            } else {
                "500 Internal Server Error"
            };
            (
                status,
                format!("{{\"error\":\"{}\"}}", msg.replace('"', "'")),
            )
        }
    }
}

async fn route_inner(
    path: &str,
    state_dir: &std::path::Path,
    cluster: &LiveCluster,
    state_lock: &Mutex<()>,
) -> Result<String> {
    if path.starts_with("/health") {
        return Ok("{\"ok\":true}".into());
    }
    let _guard = state_lock.lock().await;
    let mut state = GenerationState::load(state_dir)?;
    if path.starts_with("/tenants") {
        let names: Vec<_> = state.tenants.keys().cloned().collect();
        return Ok(serde_json::to_string(&names)?);
    }
    let Some(rest) = path.strip_prefix("/t/") else {
        bail!("not found");
    };
    let (tenant, query) = rest.split_once('/').unwrap_or((rest, ""));
    let tenant = validate_tenant_name(tenant)?;
    if !state.tenants.contains_key(&tenant) {
        bail!("unknown tenant {tenant}");
    }
    ensure_awake(cluster, &mut state, &tenant).await?;
    let record = state
        .tenants
        .get(&tenant)
        .cloned()
        .ok_or_else(|| anyhow::anyhow!("unknown tenant {tenant}"))?;
    if query.starts_with("health") {
        guest::wait_health(cluster, &record.machine_id, &state.run_id).await?;
        state.save(state_dir)?;
        return Ok("{\"ok\":true}".into());
    }
    if query.starts_with("query") {
        let q = query_param(query, "q").unwrap_or_else(|| "alpha".into());
        let n = query_param(query, "n")
            .and_then(|v| v.parse().ok())
            .unwrap_or(10);
        let body = guest::query_once(cluster, &record.machine_id, &q, n, &state.run_id).await?;
        if let Some(live) = state.tenants.get_mut(&tenant) {
            live.hibernated = false;
            live.last_query_unix = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs();
        }
        state.save(state_dir)?;
        return Ok(body);
    }
    bail!("not found");
}

pub fn query_param(path: &str, key: &str) -> Option<String> {
    let query = path.split_once('?')?.1;
    for pair in query.split('&') {
        let mut parts = pair.splitn(2, '=');
        if parts.next() == Some(key) {
            return parts.next().map(percent_decode);
        }
    }
    None
}

fn percent_decode(raw: &str) -> String {
    let bytes = raw.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let Ok(v) = u8::from_str_radix(&raw[i + 1..i + 3], 16) {
                out.push(v);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn query_param_reads_q() {
        assert_eq!(
            query_param("query?q=alpha&n=3", "q").as_deref(),
            Some("alpha")
        );
        assert_eq!(query_param("query?q=a%20b", "q").as_deref(), Some("a b"));
    }
}
