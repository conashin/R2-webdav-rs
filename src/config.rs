use std::env;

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
}

/// Default for `MAX_CONNECTIONS`. Kept well under the common 1024 soft fd
/// limit, leaving room for the outbound connections to R2.
const DEFAULT_MAX_CONNECTIONS: usize = 512;

fn parse_max_connections(raw: Option<&str>) -> Result<usize> {
    let Some(raw) = raw else {
        return Ok(DEFAULT_MAX_CONNECTIONS);
    };
    match raw.trim().parse::<usize>() {
        Ok(n) if n > 0 => Ok(n),
        _ => anyhow::bail!("MAX_CONNECTIONS must be a positive integer, got {raw:?}"),
    }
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
            max_connections: parse_max_connections(env::var("MAX_CONNECTIONS").ok().as_deref())?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::{parse_max_connections, required, DEFAULT_MAX_CONNECTIONS};
    use std::env;

    #[test]
    fn max_connections_default_and_validation() {
        assert_eq!(
            parse_max_connections(None).unwrap(),
            DEFAULT_MAX_CONNECTIONS
        );
        assert_eq!(parse_max_connections(Some(" 64 ")).unwrap(), 64);
        // 0 would block every connection forever; reject it at startup.
        assert!(parse_max_connections(Some("0")).is_err());
        assert!(parse_max_connections(Some("many")).is_err());
        assert!(parse_max_connections(Some("")).is_err());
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
