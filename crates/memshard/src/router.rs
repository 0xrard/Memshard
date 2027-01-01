//! Small HTTP router. Queries are forwarded by exec into the tenant VM so the
//! guest server can stay bound to localhost. Idle tenants hibernate; a query wakes them.
//! last_query times stay in memory. The router never writes a stale state snapshot.
//! Query and ingest routes require `Authorization: Bearer <token>` unless `--no-auth`.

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
use crate::hold;
use crate::inflight;
use crate::ops::{ensure_awake, hibernate_idle};
use crate::overlay;
use crate::state::{validate_tenant_name, GenerationState};
use crate::token::{self, AuthError};

const MAX_BODY: usize = 8 * 1024 * 1024;

struct Shared {
    last_query: Mutex<BTreeMap<String, u64>>,
    inflight: Mutex<BTreeMap<String, u32>>,
    warm_health_secs: u64,
    no_auth: bool,
}

pub async fn serve(cli: &Cli, listen: &str, idle_secs: u64, no_auth: bool) -> Result<()> {
    let _ = GenerationState::load(&cli.state_dir)?;
    let cluster = Arc::new(LiveCluster::connect().await?);
    crate::recover::recover_stale_holds(cluster.as_ref(), cli).await?;
    let shared = Arc::new(Shared {
        last_query: Mutex::new(BTreeMap::new()),
        inflight: Mutex::new(BTreeMap::new()),
        warm_health_secs: cli.warm_health_secs,
        no_auth,
    });
    inflight::store(&cli.state_dir, &BTreeMap::new())?;
    let listener = TcpListener::bind(listen).await?;
    if no_auth {
        println!(
            "memshard router listening on {listen}; idle_secs={idle_secs}; --no-auth is for bench or local demo only"
        );
    } else {
        println!(
            "memshard router listening on {listen}; idle_secs={idle_secs}; bearer tokens required"
        );
    }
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

struct Request {
    method: String,
    path: String,
    authorization: Option<String>,
    body: String,
}

async fn read_request(stream: &mut TcpStream) -> Result<Request> {
    let mut buf = Vec::new();
    let mut tmp = [0_u8; 4096];
    loop {
        let n = stream.read(&mut tmp).await?;
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&tmp[..n]);
        if buf.windows(4).any(|w| w == b"\r\n\r\n") {
            break;
        }
        if buf.len() > 64 * 1024 {
            bail!("request headers too large");
        }
    }
    let header_end = buf
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .map(|i| i + 4)
        .unwrap_or(buf.len());
    let header_text = String::from_utf8_lossy(&buf[..header_end]);
    let mut lines = header_text.lines();
    let request_line = lines.next().unwrap_or("");
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or("GET").to_owned();
    let path = parts.next().unwrap_or("/").to_owned();
    let mut content_length = 0_usize;
    let mut authorization = None;
    for line in lines {
        let lower = line.to_ascii_lowercase();
        if let Some(rest) = lower.strip_prefix("content-length:") {
            content_length = rest.trim().parse().unwrap_or(0);
        }
        if lower.starts_with("authorization:") {
            authorization = line.split_once(':').map(|(_, v)| v.trim().to_owned());
        }
    }
    if content_length > MAX_BODY {
        bail!("body too large");
    }
    let mut body = buf[header_end..].to_vec();
    while body.len() < content_length {
        let n = stream.read(&mut tmp).await?;
        if n == 0 {
            break;
        }
        body.extend_from_slice(&tmp[..n]);
    }
    body.truncate(content_length);
    Ok(Request {
        method,
        path,
        authorization,
        body: String::from_utf8_lossy(&body).into_owned(),
    })
}

async fn handle(
    mut stream: TcpStream,
    state_dir: &std::path::Path,
    cluster: Arc<LiveCluster>,
    shared: Arc<Shared>,
) -> Result<()> {
    let req = match read_request(&mut stream).await {
        Ok(req) => req,
        Err(err) => {
            let body = format!(
                "{{\"error\":\"{}\"}}",
                redact_error(&err.to_string()).replace('"', "'")
            );
            write_response(&mut stream, "400 Bad Request", &body).await?;
            return Ok(());
        }
    };
    let (status, body) = route(&req, state_dir, cluster.as_ref(), &shared).await;
    write_response(&mut stream, status, &body).await?;
    Ok(())
}

async fn write_response(stream: &mut TcpStream, status: &str, body: &str) -> Result<()> {
    let response = format!(
        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(response.as_bytes()).await?;
    Ok(())
}

async fn route(
    req: &Request,
    state_dir: &std::path::Path,
    cluster: &LiveCluster,
    shared: &Shared,
) -> (&'static str, String) {
    match route_with_retry(req, state_dir, cluster, shared).await {
        Ok(body) => ("200 OK", body),
        Err(err) => {
            if let Some(auth) = err.downcast_ref::<AuthFail>() {
                return (auth.0.status(), auth.0.body().into());
            }
            let msg = redact_error(&err.to_string());
            let status = if msg.contains("held ingest") {
                "503 Service Unavailable"
            } else if msg.contains("not found") || msg.contains("unknown tenant") {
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

#[derive(Debug)]
struct AuthFail(AuthError);

impl std::fmt::Display for AuthFail {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("unauthorized")
    }
}

impl std::error::Error for AuthFail {}

pub fn redact_error(msg: &str) -> String {
    memshard_killtest::connect::redact(msg)
}

async fn route_with_retry(
    req: &Request,
    state_dir: &std::path::Path,
    cluster: &LiveCluster,
    shared: &Shared,
) -> Result<String> {
    match route_inner(req, state_dir, cluster, shared).await {
        Ok(body) => Ok(body),
        Err(err) if machine_disappeared(&err.to_string()) => {
            route_inner(req, state_dir, cluster, shared).await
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
    req: &Request,
    state_dir: &std::path::Path,
    cluster: &LiveCluster,
    shared: &Shared,
) -> Result<String> {
    if req.path.starts_with("/health") {
        return Ok("{\"ok\":true}".into());
    }
    // Always reload so a refresh that rewrote state.json is visible immediately.
    let mut state = GenerationState::load(state_dir)?;
    let presented = req
        .authorization
        .as_deref()
        .and_then(token::bearer_from_header);
    if req.path.starts_with("/tenants") {
        if !shared.no_auth {
            let any_ok = state
                .tenants
                .values()
                .any(|tenant| token::verify(presented.unwrap_or(""), &tenant.token_hash));
            if presented.is_none() {
                return Err(AuthFail(AuthError::Missing).into());
            }
            if !any_ok {
                return Err(AuthFail(AuthError::Forbidden).into());
            }
        }
        let names: Vec<_> = state.tenants.keys().cloned().collect();
        return Ok(serde_json::to_string(&names)?);
    }
    let Some(rest) = req.path.strip_prefix("/t/") else {
        bail!("not found");
    };
    let (tenant, query) = rest.split_once('/').unwrap_or((rest, ""));
    let tenant = validate_tenant_name(tenant)?;
    if !state.tenants.contains_key(&tenant) {
        if shared.no_auth {
            bail!("unknown tenant {tenant}");
        }
        return Err(AuthFail(AuthError::Missing).into());
    }
    let stored_hash = state
        .tenants
        .get(&tenant)
        .map(|t| t.token_hash.clone())
        .unwrap_or_default();
    if query.starts_with("query") || query.starts_with("docs") || query.starts_with("health") {
        if let Err(err) = token::authorize(presented, &stored_hash, shared.no_auth) {
            return Err(AuthFail(err).into());
        }
    }
    if query.starts_with("docs") {
        if req.method != "POST" {
            bail!("not found");
        }
        match hold::admit_write(state_dir, &tenant)? {
            None => {
                let id = hold::enqueue(state_dir, &tenant, &req.body)?;
                let done = hold::wait_done(
                    state_dir,
                    &tenant,
                    id.as_str(),
                    Duration::from_secs(hold::HOLD_SECS),
                )
                .await?;
                if let Some(err) = done.error {
                    bail!("held ingest failed: {err}");
                }
                return Ok("{\"ok\":true,\"held\":true}".into());
            }
            Some(direct) => {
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
                }
                // Re-read the live machine after wake and after any refresh switch.
                state = GenerationState::load(state_dir)?;
                let record = state
                    .tenants
                    .get(&tenant)
                    .cloned()
                    .ok_or_else(|| anyhow::anyhow!("unknown tenant {tenant}"))?;
                bump_inflight(state_dir, shared, &record.machine_id, 1).await?;
                let result = overlay::ingest_bytes(
                    cluster,
                    &record.machine_id,
                    req.body.as_bytes(),
                    &state.run_id,
                    shared.warm_health_secs,
                )
                .await;
                let _ = bump_inflight(state_dir, shared, &record.machine_id, -1).await;
                drop(direct);
                let export = result?;
                let now = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs();
                shared.last_query.lock().await.insert(tenant, now);
                return Ok(serde_json::json!({
                    "ok": true,
                    "count": export.count,
                    "checksum": export.checksum
                })
                .to_string());
            }
        }
    }
    if query.starts_with("health") {
        let record = state
            .tenants
            .get(&tenant)
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("unknown tenant {tenant}"))?;
        if record.hibernated {
            return Ok("{\"ok\":true,\"hibernated\":true}".into());
        }
        guest::wait_health(
            cluster,
            &record.machine_id,
            &state.run_id,
            shared.warm_health_secs,
        )
        .await?;
        return Ok("{\"ok\":true}".into());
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
    let result = serve_tenant_request(TenantCall {
        req,
        query,
        cluster,
        state: &state,
        record: &record,
        warm_health_secs: shared.warm_health_secs,
    })
    .await;
    let _ = bump_inflight(state_dir, shared, &record.machine_id, -1).await;
    let body = result?;
    if query.starts_with("query") || query.starts_with("health") || query.starts_with("docs") {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        shared.last_query.lock().await.insert(tenant, now);
    }
    Ok(body)
}

struct TenantCall<'a> {
    req: &'a Request,
    query: &'a str,
    cluster: &'a LiveCluster,
    state: &'a GenerationState,
    record: &'a crate::state::TenantRecord,
    warm_health_secs: u64,
}

async fn serve_tenant_request(call: TenantCall<'_>) -> Result<String> {
    let req = call.req;
    let query = call.query;
    let cluster = call.cluster;
    let state = call.state;
    let record = call.record;
    let warm_health_secs = call.warm_health_secs;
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
    if query.starts_with("docs") {
        if req.method != "POST" {
            bail!("not found");
        }
        let export = overlay::ingest_bytes(
            cluster,
            &record.machine_id,
            req.body.as_bytes(),
            &state.run_id,
            warm_health_secs,
        )
        .await?;
        return Ok(serde_json::json!({
            "ok": true,
            "count": export.count,
            "checksum": export.checksum
        })
        .to_string());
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

pub fn route_requires_auth(path: &str) -> bool {
    if path.starts_with("/health") && !path.starts_with("/t/") {
        return false;
    }
    path.starts_with("/tenants")
        || path.contains("/query")
        || path.contains("/docs")
        || path.contains("/health")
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

    #[test]
    fn auth_covers_query_docs_health_and_tenants() {
        assert!(route_requires_auth("/tenants"));
        assert!(route_requires_auth("/t/acme/query?q=alpha"));
        assert!(route_requires_auth("/t/acme/docs"));
        assert!(route_requires_auth("/t/acme/health"));
        assert!(!route_requires_auth("/health"));
    }

    #[test]
    fn hold_is_checked_before_inflight_and_health_does_not_wake() {
        let src = include_str!("router.rs");
        let held = src.find("hold::admit_write").unwrap();
        let bump = src
            .find("bump_inflight(state_dir, shared, &record.machine_id, 1)")
            .unwrap();
        assert!(held < bump);
        assert!(src.contains("GenerationState::load(state_dir)"));
        let health = src
            .find("if query.starts_with(\"health\") {\n        let record")
            .unwrap();
        let health_return = src[health..]
            .find("return Ok(\"{\\\"ok\\\":true}\".into())")
            .unwrap();
        let query_wake = src[health..]
            .find("ensure_awake(cluster, &mut state, &tenant)")
            .unwrap();
        assert!(health_return < query_wake);
        assert!(src.contains(r#"hibernated\":true"#));
    }
}
