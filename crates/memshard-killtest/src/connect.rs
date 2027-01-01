//! Load cluster endpoint and credentials.
//!
//! Secrets are read from the environment or the vx session file and handed to
//! the virtax SDK. They are never printed.

use std::path::PathBuf;

use anyhow::{bail, Context, Result};
use serde::Deserialize;
use virtax::{Api, ApiKey, Client, Proof, SessionToken};

const API_VAR: &str = "VIRTAX_API";
const KEY_VAR: &str = "VIRTAX_API_KEY";

#[derive(Deserialize)]
struct Remembered {
    api: String,
    session: SessionFile,
}

#[derive(Deserialize)]
struct SessionFile {
    token: String,
}

impl std::fmt::Debug for Remembered {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Remembered")
            .field("api", &self.api)
            .field("session", &self.session)
            .finish()
    }
}

impl std::fmt::Debug for SessionFile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SessionFile")
            .field("token", &"[redacted]")
            .finish()
    }
}

static CLIENT_OPEN_ATTEMPTS: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// How many times this process tried to open a virtax client.
pub fn client_open_attempts() -> usize {
    CLIENT_OPEN_ATTEMPTS.load(std::sync::atomic::Ordering::SeqCst)
}

/// Connect to the configured virtax API. The only network destination of this
/// process is that API.
pub async fn connect() -> Result<Client> {
    CLIENT_OPEN_ATTEMPTS.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    if let Some(api) = env_nonempty(API_VAR) {
        let api: Api = api.parse().context("VIRTAX_API is not a valid API name")?;
        if let Some(key) = env_nonempty(KEY_VAR) {
            let key: ApiKey = key
                .parse()
                .map_err(|_| anyhow::anyhow!("VIRTAX_API_KEY is not usable"))?;
            return Client::connect(&api, key)
                .await
                .context("connect to virtax API with VIRTAX_API_KEY");
        }
        if let Some(token) = session_token_for(&api_display(&api))? {
            return Client::connect(&api, token)
                .await
                .context("connect to virtax API with vx session");
        }
        bail!(
            "set VIRTAX_API_KEY, or sign in with vx login so ~/.config/virtax/session.json exists"
        );
    }

    if let Some(remembered) = read_session()? {
        let api: Api = remembered
            .api
            .parse()
            .context("session.json api is not a valid API name")?;
        let token: SessionToken = remembered
            .session
            .token
            .parse()
            .map_err(|_| anyhow::anyhow!("session token is not usable"))?;
        return Client::builder()
            .api(api)
            .proof(Proof::Session(token))
            .await
            .context("connect to virtax API with vx session");
    }

    bail!("set VIRTAX_API and VIRTAX_API_KEY, or sign in with vx login");
}

fn env_nonempty(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.is_empty())
}

fn api_display(api: &Api) -> String {
    api.to_string()
}

fn session_path() -> Option<PathBuf> {
    let base = std::env::var("XDG_CONFIG_HOME")
        .ok()
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
        .or_else(|| {
            std::env::var("HOME")
                .ok()
                .map(|home| PathBuf::from(home).join(".config"))
        })?;
    Some(base.join("virtax").join("session.json"))
}

fn read_session() -> Result<Option<Remembered>> {
    let Some(path) = session_path() else {
        return Ok(None);
    };
    if !path.exists() {
        return Ok(None);
    }
    let text = std::fs::read(&path).with_context(|| format!("read {}", path.display()))?;
    let remembered = serde_json::from_slice(&text).context("parse vx session.json")?;
    Ok(Some(remembered))
}

fn session_token_for(api: &str) -> Result<Option<SessionToken>> {
    let Some(remembered) = read_session()? else {
        return Ok(None);
    };
    if remembered.api != api && format!("https://{}", remembered.api) != api {
        return Ok(None);
    }
    let token: SessionToken = remembered
        .session
        .token
        .parse()
        .map_err(|_| anyhow::anyhow!("session token is not usable"))?;
    Ok(Some(token))
}

/// Redact anything that looks like a credential before it can be printed.
pub fn redact(text: &str) -> String {
    let mut out = text.to_owned();
    if let Some(key) = env_nonempty(KEY_VAR) {
        out = out.replace(&key, "[redacted]");
    }
    if let Ok(Some(remembered)) = read_session() {
        if !remembered.session.token.is_empty() {
            out = out.replace(&remembered.session.token, "[redacted]");
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redact_hides_api_key() {
        std::env::set_var(KEY_VAR, "super-secret-key");
        let redacted = redact("failed with super-secret-key");
        assert!(!redacted.contains("super-secret-key"));
        assert!(redacted.contains("[redacted]"));
        std::env::remove_var(KEY_VAR);
    }

    #[test]
    fn redact_hides_short_api_key() {
        std::env::set_var(KEY_VAR, "xy");
        let redacted = redact("failed with xy");
        assert!(!redacted.contains("xy"));
        assert!(redacted.contains("[redacted]"));
        std::env::remove_var(KEY_VAR);
    }
}
