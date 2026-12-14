use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

use sha2::{Digest, Sha256};

pub const VERSION: &str = env!("CARGO_PKG_VERSION");
pub const PROTOCOL_VERSION: u32 = 1;
pub const MIN_CLIENT_VERSION: &str = "0.1.0";

/// Embedded ultra-thin cross-platform client and autonomous install templates.
pub const CLIENT_JS: &str = include_str!("../client/abus.mjs");
pub const INSTALL_SH_TEMPLATE: &str = include_str!("../client/install.sh");
pub const INSTALL_PS1_TEMPLATE: &str = include_str!("../client/install.ps1");
pub const SETUP_MD_TEMPLATE: &str = include_str!("../client/setup.md");

pub const DEFAULT_BIND: &str = "127.0.0.1:7700";

pub const DEFAULT_MAX_HOPS: i64 = 16;
pub const MAX_BODY_BYTES: usize = 65_536;
pub const MAX_SUBJECT_BYTES: usize = 200;
pub const MAX_ARTIFACT_BYTES: usize = 10 * 1024 * 1024;
pub const ONLINE_TTL_MS: i64 = 120_000;
pub const COLLAB_WINDOW_MS: i64 = 30 * 60 * 1000;
pub const REAPER_INTERVAL_SEC: u64 = 15;
pub const SYSTEM_AGENT: &str = "agent-bus";

pub const DEFAULT_INBOX_LIMIT: usize = 50;
pub const MAX_INBOX_LIMIT: usize = 200;

pub const DEFAULT_WAIT_LIMIT: usize = 20;
pub const DEFAULT_WAIT_TIMEOUT_SEC: u64 = 30;
pub const MAX_WAIT_TIMEOUT_SEC: u64 = 60;

pub const BROADCAST_CAPACITY: usize = 1024;
pub const SSE_KEEPALIVE_SEC: u64 = 15;

/// Computes lowercase hex SHA-256 of the embedded `client/abus.mjs`.
pub fn client_js_sha256() -> String {
    let digest = Sha256::digest(CLIENT_JS.as_bytes());
    let mut out = String::with_capacity(64);
    for b in digest {
        out.push_str(&format!("{b:02x}"));
    }
    out
}

/// Parses a `major.minor.patch` version string (ignoring any `-pre` or `+build` suffix).
pub fn parse_semver(v: &str) -> Option<(u64, u64, u64)> {
    let core = v.trim().split(['-', '+']).next()?;
    let mut parts = core.split('.');
    let major = parts.next()?.parse::<u64>().ok()?;
    let minor = parts.next()?.parse::<u64>().ok()?;
    let patch = parts.next()?.parse::<u64>().ok()?;
    if parts.next().is_some() {
        return None;
    }
    Some((major, minor, patch))
}

/// Returns true if `actual` is strictly older than `target` (when both parse as semver).
pub fn is_version_older(actual: &str, target: &str) -> bool {
    match (parse_semver(actual), parse_semver(target)) {
        (Some(a), Some(t)) => a < t,
        _ => false,
    }
}

/// Returns the default SQLite path:
/// `$XDG_DATA_HOME/agent-bus/bus.db` or `$HOME/.local/share/agent-bus/bus.db` or `./bus.db`.
pub fn default_db_path() -> PathBuf {
    if let Some(xdg) = std::env::var_os("XDG_DATA_HOME") {
        if !xdg.is_empty() {
            return PathBuf::from(xdg).join("agent-bus").join("bus.db");
        }
    }
    if let Some(home) = std::env::var_os("HOME") {
        if !home.is_empty() {
            return PathBuf::from(home)
                .join(".local")
                .join("share")
                .join("agent-bus")
                .join("bus.db");
        }
    }
    PathBuf::from("bus.db")
}

/// Returns current UTC Unix epoch timestamp in milliseconds.
pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis().min(i64::MAX as u128) as i64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn embedded_client_version_matches_hub_and_stays_tiny() {
        let needle = format!("CLIENT_VERSION = '{VERSION}'");
        assert!(
            CLIENT_JS.contains(&needle),
            "client/abus.mjs must declare {needle} to match Cargo.toml"
        );
        assert!(
            CLIENT_JS.len() < 20 * 1024,
            "client/abus.mjs must stay under 20 KiB (actual: {} bytes)",
            CLIENT_JS.len()
        );
        assert_eq!(client_js_sha256().len(), 64);
    }

    #[test]
    fn semver_comparison_works() {
        assert!(is_version_older("0.0.9", "0.1.0"));
        assert!(is_version_older("0.1.0", "0.2.0"));
        assert!(!is_version_older("0.1.0", "0.1.0"));
        assert!(!is_version_older("1.0.0", "0.9.9"));
        assert!(!is_version_older("not-semver", "0.1.0"));
    }
}
