//! Small HTTP router. Queries are forwarded by exec into the tenant VM so the
//! guest server can stay bound to localhost. Idle tenants hibernate; a query wakes them.
//! last_query times stay in memory. The router never writes a stale state snapshot.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{bail, Result};
use memshard_killtest::live::LiveCluster;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Mutex;

use crate::cli::Cli;
use crate::guest;
use crate::inflight;
use crate::ops::{ensure_awake, hibernate_idle};
use crate::state::{validate_tenant_name, GenerationState};

struct Shared {
    last_query: Mutex<BTreeMap<String, u64>>,
    inflight: Mutex<BTreeMap<String, u32>>,
    warm_health_secs: u64,
}

pub async fn serve(cli: &Cli, listen: &str, idle_secs: u64) -> Result<()> {
    let _ = GenerationState::load(&cli.state_dir)?;
    let cluster = Arc::new(LiveCluster::connect().await?);
    let shared = Arc::new(Shared {
        last_query: Mutex::new(BTreeMap::new()),
        inflight: Mutex::new(BTreeMap::new()),
        warm_health_secs: cli.warm_health_secs,
    });
    inflight::store(&cli.state_dir, &BTreeMap::new())?;
    let listener = TcpListener::bind(listen).await?;
    println!("memshard router listening on {listen}; idle_secs={idle_secs}");
    if idle_secs > 0 {
        let cluster = cluster.clone();
        let state_dir = cli.state_dir.clone();
        let shared = shared.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(5)).await;
                let Ok(mut state) = GenerationState::load(&state_dir) else {
                    continue;
                };
                {
                    let last = shared.last_query.lock().await;
                    for (name, ts) in last.iter() {
                        if let Some(tenant) = state.tenants.get_mut(name) {
                            tenant.last_query_unix = tenant.last_query_unix.max(*ts);
                        }
                    }
                }
                if hibernate_idle(cluster.as_ref(), &mut state, idle_secs)
                    .await
                    .is_ok()
                {
                    let hibernated: BTreeMap<_, _> = state
                        .tenants
                        .iter()
                        .map(|(name, tenant)| (name.clone(), tenant.hibernated))
                        .collect();
                    let last = shared.last_query.lock().await.clone();
                    let _ = GenerationState::merge_runtime_fields(&state_dir, &hibernated, &last);
                }
            }
        });
    }
    loop {
        let (stream, _) = listener.accept().await?;
        let state_dir = cli.state_dir.clone();
        let cluster = cluster.clone();
        let shared = shared.clone();
        tokio::spawn(async move {
            let _ = handle(stream, &state_dir, cluster, shared).await;
        });
    }
}

async fn handle(
    mut stream: TcpStream,
    state_dir: &std::path::Path,
    cluster: Arc<LiveCluster>,
    shared: Arc<Shared>,
) -> Result<()> {
    let mut buf = vec![0_u8; 4096];
    let n = stream.read(&mut buf).await?;
    let req = String::from_utf8_lossy(&buf[..n]);
    let path = req
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .unwrap_or("/");
    let (status, body) = route(path, state_dir, cluster.as_ref(), &shared).await;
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
    shared: &Shared,
) -> (&'static str, String) {
    match route_with_retry(path, state_dir, cluster, shared).await {
        Ok(body) => ("200 OK", body),
        Err(err) => {
            let msg = redact_error(&err.to_string());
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

pub fn redact_error(msg: &str) -> String {
    memshard_killtest::connect::redact(msg)
}

async fn route_with_retry(
    path: &str,
    state_dir: &std::path::Path,
    cluster: &LiveCluster,
    shared: &Shared,
) -> Result<String> {
    match route_inner(path, state_dir, cluster, shared).await {
        Ok(body) => Ok(body),
        Err(err) if machine_disappeared(&err.to_string()) => {
            route_inner(path, state_dir, cluster, shared).await
        }
        Err(err) => Err(err),
    }
}

fn machine_disappeared(msg: &str) -> bool {
    let lower = msg.to_lowercase();
    lower.contains("missing")
        || lower.contains("not found")
        || lower.contains("no such machine")
        || lower.contains("unknown machine")
}

async fn bump_inflight(
    state_dir: &std::path::Path,
    shared: &Shared,
    machine_id: &str,
    delta: i32,
) -> Result<()> {
    let mut counts = shared.inflight.lock().await;
    let entry = counts.entry(machine_id.to_owned()).or_insert(0);
    if delta >= 0 {
        *entry = entry.saturating_add(delta as u32);
    } else {
        *entry = entry.saturating_sub((-delta) as u32);
    }
    if *entry == 0 {
        counts.remove(machine_id);
    }
    inflight::store(state_dir, &counts)
}

async fn route_inner(
    path: &str,
    state_dir: &std::path::Path,
    cluster: &LiveCluster,
    shared: &Shared,
) -> Result<String> {
    if path.starts_with("/health") {
        return Ok("{\"ok\":true}".into());
    }
    // Always reload so a refresh that rewrote state.json is visible immediately.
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
    if state
        .tenants
        .get(&tenant)
        .map(|t| !t.hibernated)
        .unwrap_or(false)
    {
        let mut hibernated = BTreeMap::new();
        hibernated.insert(tenant.clone(), false);
        let last = shared.last_query.lock().await.clone();
        let _ = GenerationState::merge_runtime_fields(state_dir, &hibernated, &last);
        state = GenerationState::load(state_dir)?;
    }
    let record = state
        .tenants
        .get(&tenant)
        .cloned()
        .ok_or_else(|| anyhow::anyhow!("unknown tenant {tenant}"))?;
    bump_inflight(state_dir, shared, &record.machine_id, 1).await?;
    let result =
        serve_tenant_request(query, cluster, &state, &record, shared.warm_health_secs).await;
    let _ = bump_inflight(state_dir, shared, &record.machine_id, -1).await;
    let body = result?;
    if query.starts_with("query") || query.starts_with("health") {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        shared.last_query.lock().await.insert(tenant, now);
    }
    Ok(body)
}

async fn serve_tenant_request(
    query: &str,
    cluster: &LiveCluster,
    state: &GenerationState,
    record: &crate::state::TenantRecord,
    warm_health_secs: u64,
) -> Result<String> {
    if query.starts_with("health") {
        guest::wait_health(cluster, &record.machine_id, &state.run_id, warm_health_secs).await?;
        return Ok("{\"ok\":true}".into());
    }
    if query.starts_with("query") {
        let q = query_param(query, "q").unwrap_or_else(|| "alpha".into());
        let n = query_param(query, "n")
            .and_then(|v| v.parse().ok())
            .unwrap_or(10);
        return guest::query_once(
            cluster,
            &record.machine_id,
            &q,
            n,
            &state.run_id,
            warm_health_secs,
        )
        .await;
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

    #[test]
    fn retry_detects_a_disappeared_machine() {
        assert!(machine_disappeared("missing machine m-old"));
        assert!(machine_disappeared("No such machine"));
        assert!(!machine_disappeared("query failed: timeout"));
    }
}
