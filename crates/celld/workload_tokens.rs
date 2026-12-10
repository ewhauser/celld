// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Loopback-only access to workload identity tokens.
//!
//! A Worker cannot read files, so it cannot present a Kubernetes projected
//! ServiceAccount token that the kubelet writes into the Pod. When
//! `CELLD_WORKLOAD_TOKEN_DIR` is set, celld serves each named token at
//! `http://<CELLD_WORKLOAD_TOKEN_LISTEN>/tokens/<name>` and reads
//! `<dir>/<name>/token` on every request, so a token the kubelet rotated is
//! served as soon as it is written.
//!
//! The listener must be a loopback address. It is a separate socket from the
//! public and peer listeners, so neither of those can reach it. Only the names
//! in `CELLD_WORKLOAD_TOKENS` are served, which keeps a request from naming any
//! other file under the directory.
//!
//! A request must carry `Celld-Workload-Token: 1` and a `Host` of the listen
//! address, the same defence cloud metadata servers use. A Worker that is
//! tricked into following a redirect to this URL, or into fetching a name
//! that resolves to loopback, sends neither, so it cannot be used to read a
//! token on an attacker's behalf.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{anyhow, bail, Context};
use axum::extract::{Path, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::Router;

pub const DEFAULT_LISTEN: &str = "127.0.0.1:9095";
/// The file name the kubelet writes inside each projected volume.
pub const TOKEN_FILE: &str = "token";
/// A projected ServiceAccount token is a JWT of a few kilobytes. Refuse to
/// serve anything far larger than that rather than stream an arbitrary file.
const MAX_TOKEN_BYTES: u64 = 64 * 1024;
const MAX_TOKENS: usize = 16;
/// The header a caller must send with the value `1`.
pub const REQUEST_HEADER: &str = "celld-workload-token";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Config {
    pub listen: SocketAddr,
    pub dir: PathBuf,
    pub names: Vec<String>,
}

impl Config {
    pub fn from_env() -> anyhow::Result<Option<Config>> {
        Self::from_lookup(crate::env_vars::value)
    }

    #[doc(hidden)]
    pub fn from_lookup(
        get: impl Fn(&str) -> anyhow::Result<Option<String>>,
    ) -> anyhow::Result<Option<Config>> {
        let dir = get("CELLD_WORKLOAD_TOKEN_DIR")?;
        let names = get("CELLD_WORKLOAD_TOKENS")?;
        let listen = get("CELLD_WORKLOAD_TOKEN_LISTEN")?;
        let Some(dir) = dir.filter(|dir| !dir.is_empty()) else {
            if names.is_some() || listen.is_some() {
                bail!(
                    "CELLD_WORKLOAD_TOKENS and CELLD_WORKLOAD_TOKEN_LISTEN need CELLD_WORKLOAD_TOKEN_DIR"
                );
            }
            return Ok(None);
        };
        let dir = PathBuf::from(dir);
        if !dir.is_absolute() {
            bail!("CELLD_WORKLOAD_TOKEN_DIR must be an absolute path, not {dir:?}");
        }
        let names = names.ok_or_else(|| {
            anyhow!("CELLD_WORKLOAD_TOKEN_DIR needs CELLD_WORKLOAD_TOKENS, a comma-separated list of token names")
        })?;
        let mut parsed: Vec<String> = Vec::new();
        for name in names
            .split(',')
            .map(str::trim)
            .filter(|name| !name.is_empty())
        {
            if !valid_name(name) {
                bail!(
                    "CELLD_WORKLOAD_TOKENS: {name:?} must be 1-63 lowercase letters, digits or '-', starting with a letter"
                );
            }
            if parsed.iter().any(|seen| seen == name) {
                bail!("CELLD_WORKLOAD_TOKENS names {name:?} twice");
            }
            parsed.push(name.to_string());
        }
        if parsed.is_empty() {
            bail!("CELLD_WORKLOAD_TOKENS must name at least one token");
        }
        if parsed.len() > MAX_TOKENS {
            bail!("CELLD_WORKLOAD_TOKENS may name at most {MAX_TOKENS} tokens");
        }
        let listen_text = listen.unwrap_or_else(|| DEFAULT_LISTEN.to_string());
        let listen: SocketAddr = listen_text.parse().map_err(|error| {
            anyhow!("CELLD_WORKLOAD_TOKEN_LISTEN has invalid value {listen_text:?}: {error}")
        })?;
        if !listen.ip().is_loopback() {
            bail!("CELLD_WORKLOAD_TOKEN_LISTEN must be a loopback address, not {listen}");
        }
        if listen.port() == 0 {
            bail!("CELLD_WORKLOAD_TOKEN_LISTEN needs a fixed port, so scripts can be configured with its URL");
        }
        Ok(Some(Config {
            listen,
            dir,
            names: parsed,
        }))
    }

    fn path(&self, name: &str) -> Option<PathBuf> {
        self.names
            .iter()
            .any(|known| known == name)
            .then(|| self.dir.join(name).join(TOKEN_FILE))
    }
}

fn valid_name(name: &str) -> bool {
    let bytes = name.as_bytes();
    (1..=63).contains(&bytes.len())
        && bytes[0].is_ascii_lowercase()
        && bytes[bytes.len() - 1] != b'-'
        && bytes
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-')
}

/// Bind the loopback listener. Call before the node reports ready, so a bind
/// failure fails startup instead of leaving Workers with a refused connection.
pub async fn bind(config: &Config) -> anyhow::Result<tokio::net::TcpListener> {
    tokio::net::TcpListener::bind(config.listen)
        .await
        .with_context(|| format!("bind CELLD_WORKLOAD_TOKEN_LISTEN {}", config.listen))
}

pub fn router(config: Config) -> Router {
    Router::new()
        .route("/tokens/:name", get(token))
        .with_state(Arc::new(config))
}

pub async fn serve(listener: tokio::net::TcpListener, config: Config) -> anyhow::Result<()> {
    axum::serve(listener, router(config))
        .await
        .context("serve workload tokens")
}

async fn token(
    State(config): State<Arc<Config>>,
    Path(name): Path<String>,
    headers: HeaderMap,
) -> Response {
    if headers.get(REQUEST_HEADER).map(HeaderValue::as_bytes) != Some(b"1") {
        return (
            StatusCode::FORBIDDEN,
            "send the header Celld-Workload-Token: 1\n",
        )
            .into_response();
    }
    if !host_allowed(&config, headers.get(header::HOST)) {
        return (StatusCode::FORBIDDEN, "wrong host\n").into_response();
    }
    let Some(path) = config.path(&name) else {
        return (StatusCode::NOT_FOUND, "unknown token\n").into_response();
    };
    match read_token(&path).await {
        Ok(token) => {
            let mut response = token.into_response();
            let headers = response.headers_mut();
            headers.insert(
                header::CONTENT_TYPE,
                HeaderValue::from_static("text/plain; charset=utf-8"),
            );
            headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
            response
        }
        Err(error) => {
            tracing::warn!(token = %name, error = %format!("{error:#}"), "workload token unavailable");
            (StatusCode::SERVICE_UNAVAILABLE, "token unavailable\n").into_response()
        }
    }
}

/// Only the listen address itself, or `localhost` on its port, may be named.
/// A DNS name that resolves to loopback arrives with its own `Host`.
fn host_allowed(config: &Config, host: Option<&HeaderValue>) -> bool {
    let Some(host) = host.and_then(|host| host.to_str().ok()) else {
        return false;
    };
    let port = config.listen.port();
    host == config.listen.to_string()
        || host == format!("localhost:{port}")
        || (port == 80 && (host == config.listen.ip().to_string() || host == "localhost"))
}

#[allow(clippy::disallowed_methods)] // Kubelet-projected credentials are a host path, not node storage.
async fn read_token(path: &std::path::Path) -> anyhow::Result<String> {
    use tokio::io::AsyncReadExt;
    // The kubelet swaps an atomic symlink on rotation, so a fresh open always
    // sees a complete token, never a partial write. Check and read the same
    // open file, and never read past the cap, so neither a file that grows
    // nor a FIFO or device under a misconfigured directory can stall or
    // exhaust the node.
    let file = tokio::fs::File::open(path)
        .await
        .with_context(|| format!("open {}", path.display()))?;
    let metadata = file
        .metadata()
        .await
        .with_context(|| format!("stat {}", path.display()))?;
    if !metadata.is_file() {
        bail!("{} is not a regular file", path.display());
    }
    let mut bytes = Vec::new();
    file.take(MAX_TOKEN_BYTES + 1)
        .read_to_end(&mut bytes)
        .await
        .with_context(|| format!("read {}", path.display()))?;
    if bytes.len() as u64 > MAX_TOKEN_BYTES {
        bail!("{} is larger than {MAX_TOKEN_BYTES} bytes", path.display());
    }
    let token = String::from_utf8(bytes).map_err(|_| anyhow!("{} is not UTF-8", path.display()))?;
    let token = token.trim();
    if token.is_empty() {
        bail!("{} is empty", path.display());
    }
    Ok(token.to_string())
}

#[cfg(test)]
#[allow(clippy::disallowed_methods)] // Tests stand in for the kubelet's host files and process.
mod tests {
    use super::*;

    fn lookup<'a>(
        vars: &'a [(&'a str, &'a str)],
    ) -> impl Fn(&str) -> anyhow::Result<Option<String>> + 'a {
        move |name| {
            Ok(vars
                .iter()
                .find(|(key, _)| *key == name)
                .map(|(_, value)| value.to_string()))
        }
    }

    fn error(vars: &[(&str, &str)]) -> String {
        format!("{:#}", Config::from_lookup(lookup(vars)).unwrap_err())
    }

    #[test]
    fn disabled_without_a_directory() {
        assert_eq!(Config::from_lookup(lookup(&[])).unwrap(), None);
        assert!(error(&[("CELLD_WORKLOAD_TOKENS", "callback")])
            .contains("need CELLD_WORKLOAD_TOKEN_DIR"));
    }

    #[test]
    fn parses_names_and_default_listener() {
        let config = Config::from_lookup(lookup(&[
            ("CELLD_WORKLOAD_TOKEN_DIR", "/var/run/celld/tokens"),
            ("CELLD_WORKLOAD_TOKENS", "callback, audit"),
        ]))
        .unwrap()
        .unwrap();
        assert_eq!(config.listen, DEFAULT_LISTEN.parse().unwrap());
        assert_eq!(config.names, vec!["callback", "audit"]);
        assert_eq!(
            config.path("callback").unwrap(),
            PathBuf::from("/var/run/celld/tokens/callback/token")
        );
        assert_eq!(config.path("other"), None);
        assert_eq!(config.path("../callback"), None);
    }

    #[test]
    fn rejects_unsafe_settings() {
        let base = [
            ("CELLD_WORKLOAD_TOKEN_DIR", "/t"),
            ("CELLD_WORKLOAD_TOKENS", "callback"),
        ];
        let with = |extra: (&'static str, &'static str)| {
            let mut vars = base.to_vec();
            vars.retain(|(key, _)| *key != extra.0);
            vars.push(extra);
            error(&vars)
        };
        assert!(with(("CELLD_WORKLOAD_TOKEN_LISTEN", "0.0.0.0:9095")).contains("loopback"));
        assert!(with(("CELLD_WORKLOAD_TOKEN_LISTEN", "127.0.0.1:0")).contains("fixed port"));
        assert!(with(("CELLD_WORKLOAD_TOKEN_DIR", "tokens")).contains("absolute"));
        assert!(with(("CELLD_WORKLOAD_TOKENS", "../etc")).contains("lowercase"));
        assert!(with(("CELLD_WORKLOAD_TOKENS", "a,a")).contains("twice"));
        assert!(with(("CELLD_WORKLOAD_TOKENS", " , ")).contains("at least one"));
        assert!(
            error(&[("CELLD_WORKLOAD_TOKEN_DIR", "/t")]).contains("needs CELLD_WORKLOAD_TOKENS")
        );
    }

    async fn spawn(mut config: Config) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        config.listen = listener.local_addr().unwrap();
        let base = format!("http://{}", config.listen);
        tokio::spawn(serve(listener, config));
        base
    }

    async fn get(base: &str, path: &str) -> (StatusCode, Option<String>, String) {
        let response = reqwest::Client::new()
            .get(format!("{base}{path}"))
            .header(REQUEST_HEADER, "1")
            .send()
            .await
            .unwrap();
        let status = StatusCode::from_u16(response.status().as_u16()).unwrap();
        let cache = response
            .headers()
            .get("cache-control")
            .map(|value| value.to_str().unwrap().to_string());
        (status, cache, response.text().await.unwrap())
    }

    #[tokio::test]
    async fn serves_the_current_token_and_follows_rotation() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("callback")).unwrap();
        std::fs::write(dir.path().join("callback/token"), "first\n").unwrap();
        std::fs::write(dir.path().join("secret"), "not a token").unwrap();
        let config = Config {
            listen: DEFAULT_LISTEN.parse().unwrap(),
            dir: dir.path().to_path_buf(),
            names: vec!["callback".into(), "missing".into()],
        };

        let base = spawn(config).await;
        let (status, cache, body) = get(&base, "/tokens/callback").await;
        assert_eq!(
            (status, cache.as_deref(), body.as_str()),
            (StatusCode::OK, Some("no-store"), "first")
        );

        std::fs::write(dir.path().join("callback/token"), "second").unwrap();
        let (_, _, body) = get(&base, "/tokens/callback").await;
        assert_eq!(body, "second");

        let (status, _, _) = get(&base, "/tokens/missing").await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        let (status, _, _) = get(&base, "/tokens/secret").await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        let (status, _, _) = get(&base, "/tokens/..%2Fsecret").await;
        assert_eq!(status, StatusCode::NOT_FOUND);

        // A redirected or naive fetch carries no request header.
        let plain = reqwest::get(format!("{base}/tokens/callback"))
            .await
            .unwrap();
        assert_eq!(plain.status().as_u16(), 403);
        // A name that resolves to loopback carries its own Host.
        let rebound = reqwest::Client::new()
            .get(format!("{base}/tokens/callback"))
            .header(REQUEST_HEADER, "1")
            .header("host", "evil.example")
            .send()
            .await
            .unwrap();
        assert_eq!(rebound.status().as_u16(), 403);
    }

    #[tokio::test]
    async fn refuses_oversized_and_irregular_files() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("big")).unwrap();
        std::fs::write(
            dir.path().join("big/token"),
            vec![b'a'; MAX_TOKEN_BYTES as usize + 1],
        )
        .unwrap();
        std::fs::create_dir_all(dir.path().join("dir/token")).unwrap();
        assert!(read_token(&dir.path().join("big/token")).await.is_err());
        assert!(read_token(&dir.path().join("dir/token")).await.is_err());
    }
}
