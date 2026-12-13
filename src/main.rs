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

/// How long a client may take to send a complete request head. Bounds only the
/// header phase (Slowloris), never body streaming, so large transfers are
/// unaffected.
const HEADER_READ_TIMEOUT: Duration = Duration::from_secs(30);

/// Pause after a failed `accept()` so a persistent error (e.g. fd exhaustion)
/// does not turn the accept loop into a busy loop.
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

    let resp = dav.handle(req).await;
    Ok(resp.map(|body| body.map_err(std::io::Error::other).boxed_unsync()))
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

        // An accept error (EMFILE, ECONNABORTED, ...) concerns one connection
        // or a transient resource shortage; it must never stop the server.
        let (stream, peer) = match listener.accept().await {
            Ok(conn) => conn,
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
            let service = service_fn(move |req| handle(req, dav.clone(), cfg.clone()));
            let conn = http1::Builder::new()
                // hyper's header-read timeout is inert without a timer.
                .timer(TokioTimer::new())
                .header_read_timeout(HEADER_READ_TIMEOUT)
                .serve_connection(io, service);
            if let Err(e) = conn.await {
                tracing::debug!(?peer, error = ?e, "connection error");
            }
        });
    }
}
