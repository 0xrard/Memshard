//! Per-tenant access tokens. Only a SHA-256 hash is stored.

use std::fs::File;
use std::io::Read;

use anyhow::{Context, Result};

use crate::sha256;

pub fn mint() -> Result<String> {
    let mut bytes = [0_u8; 32];
    File::open("/dev/urandom")
        .context("open /dev/urandom")?
        .read_exact(&mut bytes)
        .context("read /dev/urandom")?;
    Ok(hex(&bytes))
}

pub fn hash_token(token: &str) -> String {
    sha256::hex_digest(token.as_bytes())
}

pub fn verify(token: &str, stored_hash: &str) -> bool {
    if token.is_empty() || stored_hash.is_empty() {
        return false;
    }
    constant_eq(hash_token(token).as_bytes(), stored_hash.as_bytes())
}

pub fn bearer_from_header(value: &str) -> Option<&str> {
    let value = value.trim();
    value
        .strip_prefix("Bearer ")
        .or_else(|| value.strip_prefix("bearer "))
        .map(str::trim)
        .filter(|t| !t.is_empty())
}

pub fn authorize(
    presented: Option<&str>,
    stored_hash: &str,
    no_auth: bool,
) -> Result<(), AuthError> {
    if no_auth {
        return Ok(());
    }
    let Some(token) = presented else {
        return Err(AuthError::Missing);
    };
    if verify(token, stored_hash) {
        Ok(())
    } else {
        Err(AuthError::Forbidden)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthError {
    Missing,
    Forbidden,
}

impl AuthError {
    pub fn status(self) -> &'static str {
        match self {
            Self::Missing => "401 Unauthorized",
            Self::Forbidden => "403 Forbidden",
        }
    }

    pub fn body(self) -> &'static str {
        match self {
            Self::Missing => "{\"error\":\"missing bearer token\"}",
            Self::Forbidden => "{\"error\":\"forbidden\"}",
        }
    }
}

fn hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        out.push_str(&format!("{b:02x}"));
    }
    out
}

fn constant_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    a.iter()
        .zip(b.iter())
        .fold(0_u8, |acc, (x, y)| acc | (x ^ y))
        == 0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hash_and_verify_round_trip() {
        let token = "0123456789abcdef0123456789abcdef";
        let hash = hash_token(token);
        assert_eq!(hash.len(), 64);
        assert!(verify(token, &hash));
        assert!(!verify("ffffffffffffffffffffffffffffffff", &hash));
        assert!(!verify(token, ""));
        assert_ne!(hash, token);
    }

    #[test]
    fn authorize_requires_matching_bearer() {
        let token = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        let hash = hash_token(token);
        assert_eq!(authorize(None, &hash, false), Err(AuthError::Missing));
        assert_eq!(
            authorize(Some("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"), &hash, false),
            Err(AuthError::Forbidden)
        );
        assert!(authorize(Some(token), &hash, false).is_ok());
        assert!(authorize(None, &hash, true).is_ok());
    }

    #[test]
    fn bearer_header_parses() {
        assert_eq!(bearer_from_header("Bearer abc"), Some("abc"));
        assert_eq!(bearer_from_header("Basic abc"), None);
    }
}
