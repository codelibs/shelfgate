//! Listeners, and what all of them share: health, logs, metrics, limits.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::Router;
use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use hyper_util::server::conn::auto;
use hyper_util::server::graceful::GracefulShutdown;
use hyper_util::service::TowerToHyperService;
use tokio::net::TcpListener;
use tokio::sync::watch;

use crate::config::Users;
use crate::metrics::Metrics;
use crate::stall;
use crate::storage::{Storage, blocking};

/// How long a client may take to send its request headers.
const HEADER_TIMEOUT: Duration = Duration::from_secs(30);
/// How long running requests may take to finish after a shutdown signal.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(25);
const UPLOAD_EXPIRY_INTERVAL: Duration = Duration::from_secs(60 * 60);

pub struct App {
    pub storage: Arc<Storage>,
    pub users: Users,
    pub metrics: Metrics,
    /// Base domain for virtual-hosted-style S3 requests.
    pub domain: Option<String>,
}

pub struct Listeners {
    pub s3: TcpListener,
    pub gcs: Option<TcpListener>,
    pub metrics: Option<TcpListener>,
}

/// Serves until `shutdown` resolves, then lets running requests finish.
pub async fn run(
    app: Arc<App>,
    listeners: Listeners,
    shutdown: impl Future<Output = ()>,
) -> Result<(), String> {
    let (stop, stopped) = watch::channel(());
    let mut servers = tokio::task::JoinSet::new();
    servers.spawn(accept(listeners.s3, instrument(crate::s3::router(&app)?, &app, "s3"), stopped.clone()));
    if let Some(listener) = listeners.gcs {
        servers.spawn(accept(listener, instrument(crate::gcs::router(&app), &app, "gcs"), stopped.clone()));
    }
    if let Some(listener) = listeners.metrics {
        let router = Router::new()
            .route("/healthz", get(health))
            .route("/metrics", get(async |State(app): State<Arc<App>>| app.metrics.render()))
            .with_state(app.clone());
        servers.spawn(accept(listener, router, stopped));
    }
    let housekeeping = tokio::spawn(expire_uploads(app.storage.clone()));
    shutdown.await;
    tracing::info!("shutting down");
    housekeeping.abort();
    drop(stop);
    servers.join_all().await;
    Ok(())
}

async fn accept(listener: TcpListener, router: Router, mut stopped: watch::Receiver<()>) {
    // Without TLS, SDKs and proxies speak HTTP/1.1. In HTTP/2 a client could stop
    // reading one response without the connection noticing.
    let mut builder = auto::Builder::new(TokioExecutor::new()).http1_only();
    builder.http1().timer(TokioTimer::new()).header_read_timeout(HEADER_TIMEOUT);
    let graceful = GracefulShutdown::new();
    loop {
        let (stream, peer) = tokio::select! {
            // The sender is dropped to stop.
            _ = stopped.changed() => break,
            accepted = listener.accept() => match accepted {
                Ok(connection) => connection,
                Err(e) => {
                    // Most likely out of file descriptors; give connections time to close.
                    tracing::error!(error = %e, "cannot accept connections");
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    continue;
                }
            },
        };
        let _ = stream.set_nodelay(true);
        let service = TowerToHyperService::new(router.clone().layer(axum::Extension(peer)));
        let connection =
            builder.serve_connection(TokioIo::new(stall::Connection::new(stream)), service).into_owned();
        let connection = graceful.watch(connection);
        tokio::spawn(async move {
            if let Err(e) = connection.await {
                tracing::debug!(error = %e, "connection ended early");
            }
        });
    }
    drop(listener);
    if tokio::time::timeout(SHUTDOWN_GRACE, graceful.shutdown()).await.is_err() {
        tracing::warn!("some requests did not finish in time");
    }
}

async fn expire_uploads(storage: Arc<Storage>) {
    let mut interval = tokio::time::interval(UPLOAD_EXPIRY_INTERVAL);
    loop {
        interval.tick().await;
        let storage = storage.clone();
        match blocking(move || storage.expire_uploads()).await {
            Ok(0) => {}
            Ok(count) => tracing::info!(count, "removed unfinished uploads older than seven days"),
            Err(e) => tracing::error!(error = %e, "could not remove old uploads"),
        }
    }
}

pub async fn health(State(app): State<Arc<App>>) -> Response {
    let storage = app.storage.clone();
    let check = blocking(move || storage.health());
    match tokio::time::timeout(Duration::from_secs(5), check).await {
        Ok(Ok(())) => "ok\n".into_response(),
        Ok(Err(e)) => {
            tracing::error!(error = %e, "health check failed");
            (StatusCode::SERVICE_UNAVAILABLE, "data directory not available\n").into_response()
        }
        Err(_) => (StatusCode::SERVICE_UNAVAILABLE, "data directory not responding\n").into_response(),
    }
}

fn instrument(router: Router, app: &Arc<App>, protocol: &'static str) -> Router {
    let router = router.layer(middleware::from_fn_with_state(app.clone(), cors));
    router.layer(middleware::from_fn_with_state((app.clone(), protocol), observe))
}

/// Lets scripts from the configured sites read responses. This grants no access:
/// requests still need a signature or token, and browsers send no cookies.
async fn cors(State(app): State<Arc<App>>, request: Request, next: Next) -> Response {
    let origin = request.headers().get(header::ORIGIN).cloned();
    let wanted = request.headers().get(header::ACCESS_CONTROL_REQUEST_METHOD);
    let is_preflight = *request.method() == Method::OPTIONS && origin.is_some() && wanted.is_some();
    let allowed = origin.filter(|o| o.to_str().is_ok_and(|o| app.users.allows_origin(o)));

    let mut response = if !is_preflight {
        next.run(request).await
    } else if allowed.is_some() {
        let mut response = StatusCode::OK.into_response();
        let headers = response.headers_mut();
        let methods = HeaderValue::from_static("GET, HEAD, PUT, POST, PATCH, DELETE");
        headers.insert(header::ACCESS_CONTROL_ALLOW_METHODS, methods);
        // A wildcard would leave out `Authorization`.
        if let Some(names) = request.headers().get(header::ACCESS_CONTROL_REQUEST_HEADERS) {
            headers.insert(header::ACCESS_CONTROL_ALLOW_HEADERS, names.clone());
        }
        headers.insert(header::ACCESS_CONTROL_MAX_AGE, HeaderValue::from_static("3600"));
        response
    } else {
        (StatusCode::FORBIDDEN, "this origin is not in the [cors] section of the configuration file\n")
            .into_response()
    };
    if app.users.has_origins() {
        response.headers_mut().append(header::VARY, HeaderValue::from_static("Origin"));
    }
    if let Some(origin) = allowed {
        let headers = response.headers_mut();
        headers.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, origin);
        headers.insert(header::ACCESS_CONTROL_EXPOSE_HEADERS, HeaderValue::from_static("*"));
    }
    response
}

async fn observe(
    State((app, protocol)): State<(Arc<App>, &'static str)>,
    axum::Extension(peer): axum::Extension<SocketAddr>,
    request: Request,
    next: Next,
) -> Response {
    let started = Instant::now();
    let method = request.method().clone();
    // Without the query string: it can contain a signature.
    let path = request.uri().path().to_owned();
    let received = content_length(request.headers());
    let in_flight = app.metrics.begin(protocol);
    let request = request.map(|body| Body::new(stall::RequestBody::new(body)));
    let response = next.run(request).await;
    drop(in_flight);

    let time = started.elapsed();
    let status = response.status().as_u16();
    let sent = if method == Method::HEAD { 0 } else { content_length(response.headers()) };
    app.metrics.finish(protocol, &method, status, time, received, sent);
    if path != "/healthz" {
        let ms = u64::try_from(time.as_millis()).unwrap_or(u64::MAX);
        tracing::info!(protocol, %method, path, status, ms, received, sent, %peer, "request");
    }
    response
}

fn content_length(headers: &HeaderMap) -> u64 {
    headers.get(header::CONTENT_LENGTH).and_then(|v| v.to_str().ok()?.parse().ok()).unwrap_or(0)
}
