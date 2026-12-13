use std::env;
use std::time::Duration;

use anyhow::{Context, Result};

/// Runtime configuration, loaded entirely from environment variables.
#[derive(Clone, Debug)]
pub struct Config {
    /// Full S3 endpoint for the R2 bucket, e.g.
    /// `https://<account_id>.r2.cloudflarestorage.com`.
    pub endpoint: String,
    pub access_key_id: String,
    pub secret_access_key: String,
    pub bucket: String,
    pub username: String,
    pub password: String,
    pub bind_addr: String,
    /// Public base URL for the bucket (e.g. an r2.dev URL or a custom domain).
    /// When set, file `GET`s are answered with a `302` redirect to
    /// `<base>/<key>` instead of streaming through this server. `None` (unset
    /// or empty) disables the feature.
    pub public_base_url: Option<String>,
    /// Maximum number of simultaneously open client connections. Further
    /// connections wait in the kernel accept backlog until a slot frees up.
    pub max_connections: usize,
    /// How long a connection may sit without a complete request head: both a
    /// client trickling its headers (Slowloris) and an idle keep-alive
    /// connection waiting for its next request.
    pub idle_timeout: Duration,
}

/// Default for `MAX_CONNECTIONS`. Kept well under the common 1024 soft fd
/// limit, leaving room for the outbound connections to R2.
const DEFAULT_MAX_CONNECTIONS: usize = 512;

/// `tokio::sync::Semaphore::new` panics above this; reject it at startup.
const MAX_MAX_CONNECTIONS: usize = tokio::sync::Semaphore::MAX_PERMITS;

/// Default for `IDLE_TIMEOUT_SECS`. Longer than the idle keep-alive of common
/// reverse proxies (nginx upstream: 60 s), so the proxy closes an idle
/// connection first and never reuses one this server is about to drop.
const DEFAULT_IDLE_TIMEOUT_SECS: u64 = 75;

/// Upper bound for `IDLE_TIMEOUT_SECS` (one day); keeps the timer arithmetic
/// far from overflow.
const MAX_IDLE_TIMEOUT_SECS: u64 = 86_400;

/// Parse an optional positive integer setting in `1..=max`. Unset means
/// `default`; anything else that is not a number in range is a config error.
fn parse_positive(key: &str, raw: Option<&str>, default: u64, max: u64) -> Result<u64> {
    let Some(raw) = raw else {
        return Ok(default);
    };
    match raw.trim().parse::<u64>() {
        Ok(n) if (1..=max).contains(&n) => Ok(n),
        _ => anyhow::bail!("{key} must be an integer between 1 and {max}, got {raw:?}"),
    }
}

fn positive_env(key: &str, default: u64, max: u64) -> Result<u64> {
    parse_positive(key, env::var(key).ok().as_deref(), default, max)
}

fn required(key: &str) -> Result<String> {
    let val = env::var(key).with_context(|| format!("missing required env var {key}"))?;
    // A present-but-empty value is almost always a misconfiguration (e.g. an
    // unexpanded shell/Compose variable, or an empty `.env` line). For the auth
    // credentials in particular, an empty value would silently weaken or fully
    // disable authentication, so fail closed at startup rather than boot with
    // broken auth. Length-0 only: a password of literal spaces is unusual but
    // legitimate, so we do not trim before checking.
    if val.is_empty() {
        anyhow::bail!("required env var {key} is set but empty");
    }
    Ok(val)
}

impl Config {
    pub fn from_env() -> Result<Self> {
        // Endpoint can be given directly, or derived from the account id.
        let endpoint = match env::var("R2_ENDPOINT") {
            Ok(ep) => ep,
            Err(_) => {
                let account_id =
                    required("R2_ACCOUNT_ID").context("set either R2_ENDPOINT or R2_ACCOUNT_ID")?;
                format!("https://{account_id}.r2.cloudflarestorage.com")
            }
        };

        Ok(Config {
            endpoint,
            access_key_id: required("R2_ACCESS_KEY_ID")?,
            secret_access_key: required("R2_SECRET_ACCESS_KEY")?,
            bucket: required("R2_BUCKET")?,
            username: required("WEBDAV_USERNAME")?,
            password: required("WEBDAV_PASSWORD")?,
            bind_addr: env::var("BIND_ADDR").unwrap_or_else(|_| "0.0.0.0:4918".to_string()),
            public_base_url: env::var("R2_PUBLIC_BASE_URL")
                .ok()
                .map(|s| s.trim().trim_end_matches('/').to_string())
                .filter(|s| !s.is_empty()),
            max_connections: positive_env(
                "MAX_CONNECTIONS",
                DEFAULT_MAX_CONNECTIONS as u64,
                MAX_MAX_CONNECTIONS as u64,
            )? as usize,
            idle_timeout: Duration::from_secs(positive_env(
                "IDLE_TIMEOUT_SECS",
                DEFAULT_IDLE_TIMEOUT_SECS,
                MAX_IDLE_TIMEOUT_SECS,
            )?),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::{parse_positive, required};
    use std::env;

    #[test]
    fn positive_setting_default_and_validation() {
        let parse = |raw| parse_positive("KEY", raw, 512, 1000);
        assert_eq!(parse(None).unwrap(), 512);
        assert_eq!(parse(Some(" 64 ")).unwrap(), 64);
        assert_eq!(parse(Some("1000")).unwrap(), 1000);
        // 0 would block every connection (or time out instantly); above the
        // maximum would panic later. Both must be clean startup errors.
        assert!(parse(Some("0")).is_err());
        assert!(parse(Some("1001")).is_err());
        assert!(parse(Some("many")).is_err());
        assert!(parse(Some("")).is_err());
    }

    // Each test uses a unique env var name so the default parallel test runner
    // cannot race on shared process environment state.

    #[test]
    fn present_and_non_empty_is_ok() {
        let key = "R2_WEBDAV_TEST_REQUIRED_OK";
        env::set_var(key, "value");
        assert_eq!(required(key).unwrap(), "value");
        env::remove_var(key);
    }

    #[test]
    fn present_but_empty_is_rejected() {
        // Guards against the fail-open case: an empty credential must not boot.
        let key = "R2_WEBDAV_TEST_REQUIRED_EMPTY";
        env::set_var(key, "");
        assert!(required(key).is_err());
        env::remove_var(key);
    }

    #[test]
    fn missing_is_rejected() {
        let key = "R2_WEBDAV_TEST_REQUIRED_MISSING";
        env::remove_var(key);
        assert!(required(key).is_err());
    }

    #[test]
    fn whitespace_only_is_accepted() {
        // A password of literal spaces is unusual but legitimate; only length-0
        // is rejected, so this must succeed.
        let key = "R2_WEBDAV_TEST_REQUIRED_SPACES";
        env::set_var(key, "   ");
        assert_eq!(required(key).unwrap(), "   ");
        env::remove_var(key);
    }
}
