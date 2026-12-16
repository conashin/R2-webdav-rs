mod auth;
mod config;
mod r2;

use std::convert::Infallible;
use std::net::SocketAddr;
use std::pin::pin;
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
use hyper_util::server::graceful::GracefulShutdown;
use tokio::net::TcpListener;
use tokio::sync::Semaphore;
use tokio::task::JoinSet;

use config::Config;
use r2::R2FileSystem;

/// Pause after `accept()` fails for lack of resources (e.g. fd exhaustion), so
/// a persistent shortage does not turn the accept loop into a busy loop.
const ACCEPT_ERROR_BACKOFF: Duration = Duration::from_millis(100);

/// After a shutdown signal, how long in-flight requests may keep running.
/// Together with `ABORT_GRACE` this stays under Docker's default 10 s stop
/// timeout, so the process exits on its own instead of being SIGKILLed.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(7);

/// How long to wait for interrupted multipart uploads to be aborted on R2.
const ABORT_GRACE: Duration = Duration::from_secs(2);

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
    let graceful = GracefulShutdown::new();
    let mut connections = JoinSet::new();
    let mut shutdown = pin!(shutdown_signal());

    loop {
        // Take a slot *before* accepting: when full, new connections queue in
        // the kernel backlog instead of consuming an fd here.
        let permit = tokio::select! {
            permit = slots.clone().acquire_owned() => {
                permit.expect("connection semaphore is never closed")
            }
            _ = &mut shutdown => break,
        };

        // An accept error must never stop the server.
        let accepted = tokio::select! {
            accepted = listener.accept() => accepted,
            _ = &mut shutdown => break,
        };
        let (stream, peer) = match accepted {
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
        let idle_timeout = cfg.idle_timeout;
        let service = service_fn(move |req| handle(req, dav.clone(), cfg.clone()));
        let conn = http1::Builder::new()
            // hyper's header-read timeout is inert without a timer. It is
            // re-armed whenever a keep-alive connection goes idle, so it
            // bounds both slow request heads (Slowloris) and idle connections,
            // which would otherwise hold a slot forever. Body streaming is
            // never timed.
            .timer(TokioTimer::new())
            .header_read_timeout(idle_timeout)
            .serve_connection(io, service);
        let conn = graceful.watch(conn);
        connections.spawn(async move {
            // Released when the connection task ends, however it ends.
            let _permit = permit;
            if let Err(e) = conn.await {
                tracing::debug!(?peer, error = ?e, "connection error");
            }
        });
        // Reap finished tasks so the set does not grow without bound.
        while connections.try_join_next().is_some() {}
    }

    // Stop accepting, let in-flight requests finish, then cut what is left.
    drop(listener);
    tracing::info!("shutdown signal received, draining connections");
    if tokio::time::timeout(SHUTDOWN_GRACE, graceful.shutdown())
        .await
        .is_err()
    {
        tracing::warn!("grace period elapsed, closing remaining connections");
    }
    // Aborting a connection drops any upload in progress, which starts the
    // abort of its multipart upload; wait for those before exiting.
    connections.shutdown().await;
    r2::drain_aborts(ABORT_GRACE).await;
    tracing::info!("shutdown complete");
    Ok(())
}

/// Resolves on SIGTERM (what `docker stop` and Kubernetes send) or Ctrl-C.
/// The server usually runs as PID 1 in a container, where a signal without a
/// handler is ignored and the process is only ever SIGKILLed.
async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        match signal(SignalKind::terminate()) {
            Ok(mut term) => {
                tokio::select! {
                    _ = term.recv() => {}
                    _ = tokio::signal::ctrl_c() => {}
                }
            }
            Err(e) => {
                tracing::warn!(error = ?e, "cannot listen for SIGTERM");
                let _ = tokio::signal::ctrl_c().await;
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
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
