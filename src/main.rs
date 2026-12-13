mod auth;
mod config;
mod r2;

use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use bytes::Bytes;
use dav_server::fakels::FakeLs;
use dav_server::DavHandler;
use http_body_util::combinators::UnsyncBoxBody;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::{TokioIo, TokioTimer};
use tokio::net::TcpListener;
use tokio::sync::Semaphore;

use config::Config;
use r2::R2FileSystem;

/// Pause after `accept()` fails for lack of resources (e.g. fd exhaustion), so
/// a persistent shortage does not turn the accept loop into a busy loop.
const ACCEPT_ERROR_BACKOFF: Duration = Duration::from_millis(100);

type BoxedBody = UnsyncBoxBody<Bytes, std::io::Error>;

fn text_body(s: &'static str) -> BoxedBody {
    Full::new(Bytes::from_static(s.as_bytes()))
        .map_err(|never| match never {})
        .boxed_unsync()
}

async fn handle(
    req: Request<Incoming>,
    dav: DavHandler,
    cfg: Arc<Config>,
) -> Result<Response<BoxedBody>, Infallible> {
    if !auth::check(req.headers(), &cfg) {
        let resp = Response::builder()
            .status(StatusCode::UNAUTHORIZED)
            .header("WWW-Authenticate", "Basic realm=\"webdav\"")
            .body(text_body("Unauthorized"))
            .expect("valid 401 response");
        return Ok(resp);
    }

    // COPY/MOVE onto the bucket root: with the default `Overwrite: T`,
    // dav-server first deletes the destination, i.e. every object in the
    // bucket, before the operation itself is even attempted.
    if matches!(req.method().as_str(), "COPY" | "MOVE")
        && req
            .headers()
            .get("Destination")
            .and_then(|v| v.to_str().ok())
            .is_some_and(destination_is_root)
    {
        let resp = Response::builder()
            .status(StatusCode::FORBIDDEN)
            .body(text_body("Destination must not be the root collection"))
            .expect("valid 403 response");
        return Ok(resp);
    }

    let resp = dav.handle(req).await;
    Ok(resp.map(|body| body.map_err(std::io::Error::other).boxed_unsync()))
}

/// Whether a `Destination` header (absolute URI or absolute path) resolves to
/// the root collection once `.`/`..` segments and percent-encoding are
/// applied, mirroring dav-server's own path normalization.
fn destination_is_root(destination: &str) -> bool {
    let Ok(uri) = destination.trim().parse::<hyper::Uri>() else {
        // Not something we can interpret; dav-server will reject it.
        return false;
    };
    let path = percent_encoding::percent_decode_str(uri.path()).collect::<Vec<u8>>();
    let mut depth = 0usize;
    for segment in path.split(|&b| b == b'/') {
        match segment {
            b"" | b"." => {}
            b".." => depth = depth.saturating_sub(1),
            _ => depth += 1,
        }
    }
    depth == 0
}

/// Accept errors that concern a single connection rather than the server.
fn is_connection_error(e: &std::io::Error) -> bool {
    use std::io::ErrorKind::{ConnectionAborted, ConnectionRefused, ConnectionReset};
    matches!(
        e.kind(),
        ConnectionRefused | ConnectionAborted | ConnectionReset
    )
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let cfg = Arc::new(Config::from_env()?);
    let fs = R2FileSystem::new(&cfg);
    let mut builder = DavHandler::builder()
        .filesystem(Box::new(fs))
        .locksystem(FakeLs::new());
    if let Some(base) = &cfg.public_base_url {
        // Offload file GETs to R2's public endpoint via 302 redirects.
        builder = builder.redirect(true);
        tracing::info!("GET redirect enabled -> {base}");
    }
    let dav = builder.build_handler();

    let addr: SocketAddr = cfg
        .bind_addr
        .parse()
        .with_context(|| format!("invalid BIND_ADDR: {}", cfg.bind_addr))?;
    let listener = TcpListener::bind(addr).await?;
    tracing::info!(
        "WebDAV server (bucket {}) listening on http://{addr}",
        cfg.bucket
    );

    // Cap concurrent connections so a flood cannot exhaust file descriptors.
    let slots = Arc::new(Semaphore::new(cfg.max_connections));

    loop {
        // Take a slot *before* accepting: when full, new connections queue in
        // the kernel backlog instead of consuming an fd here.
        let permit = slots
            .clone()
            .acquire_owned()
            .await
            .expect("connection semaphore is never closed");

        // An accept error must never stop the server.
        let (stream, peer) = match listener.accept().await {
            Ok(conn) => conn,
            // The client went away before we dequeued it: nothing is wrong
            // with the server, so carry on at once. Backing off here would
            // let a SYN+RST flood throttle accepts for everyone.
            Err(e) if is_connection_error(&e) => {
                tracing::debug!(error = ?e, "connection lost before accept");
                continue;
            }
            // Resource shortage (EMFILE, ENFILE, ENOMEM, ...): wait for
            // connections to finish and free something up.
            Err(e) => {
                tracing::warn!(error = ?e, "accept failed");
                tokio::time::sleep(ACCEPT_ERROR_BACKOFF).await;
                continue;
            }
        };
        let io = TokioIo::new(stream);
        let dav = dav.clone();
        let cfg = cfg.clone();
        tokio::spawn(async move {
            // Released when the connection task ends, however it ends.
            let _permit = permit;
            let idle_timeout = cfg.idle_timeout;
            let service = service_fn(move |req| handle(req, dav.clone(), cfg.clone()));
            let conn = http1::Builder::new()
                // hyper's header-read timeout is inert without a timer. It
                // is re-armed whenever a keep-alive connection goes idle, so
                // it bounds both slow request heads (Slowloris) and idle
                // connections, which would otherwise hold a slot forever.
                // Body streaming is never timed.
                .timer(TokioTimer::new())
                .header_read_timeout(idle_timeout)
                .serve_connection(io, service);
            if let Err(e) = conn.await {
                tracing::debug!(?peer, error = ?e, "connection error");
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::destination_is_root;

    #[test]
    fn detects_root_destinations() {
        for root in [
            "/",
            "http://host:4918/",
            "http://host:4918",
            "//",
            "/.",
            "/a/..",
            "/%2e",
            "/a/%2E%2E/",
            "/?x=1",
        ] {
            assert!(destination_is_root(root), "{root} should be root");
        }
        for other in ["/a", "/a/", "http://host/a/b", "/a/../b", "/a/%2e"] {
            assert!(!destination_is_root(other), "{other} should not be root");
        }
    }
}
