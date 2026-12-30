mod admin;
#[cfg(test)]
mod auth_tests;
mod catalog;
mod d1;
mod hrana;
mod metrics;
mod routes;

use super::manager::{RuntimeLease, RuntimeManager};
use crate::keeper::rpc::auth::{now_secs, RpcAuthKeys};
use axum::extract::{DefaultBodyLimit, Request, State};
use axum::http::{header, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde_json::json;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use subtle::ConstantTimeEq;
use tokio::sync::Semaphore;

const MAX_D1_JOBS: usize = 256;
type WriteQueue = Arc<tokio::sync::Mutex<()>>;

const MAX_REQUEST_BYTES: usize = 4 * 1024 * 1024;

struct Databases {
    manager: RuntimeManager,
    lease: RuntimeLease,
}

struct Service<D = Databases> {
    databases: D,
    routes: routes::Routes,
    catalog: Option<Arc<catalog::Catalog>>,
    sessions: hrana::Sessions,
    bootstrap_writer: WriteQueue,
    waiting_writers: Semaphore,
    ready_slot: Arc<Semaphore>,
    token: String,
    auth_keys: Option<RpcAuthKeys>,
    tenant_limit: usize,
    tenant_jobs: Mutex<HashMap<String, Arc<Semaphore>>>,
    d1_jobs: Arc<Semaphore>,
    http_requests_total: AtomicU64,
    http_errors_total: AtomicU64,
    started_at: Instant,
    last_activity_ms: AtomicU64,
}

impl<D> Service<D> {
    fn new(databases: D, routes: routes::Routes, token: String) -> Self {
        Self {
            databases,
            routes,
            catalog: None,
            sessions: hrana::Sessions::new(),
            bootstrap_writer: Default::default(),
            waiting_writers: Semaphore::new(MAX_D1_JOBS),
            ready_slot: Arc::new(Semaphore::new(1)),
            token,
            auth_keys: None,
            tenant_limit: 64,
            tenant_jobs: Mutex::new(HashMap::new()),
            d1_jobs: Arc::new(Semaphore::new(MAX_D1_JOBS)),
            http_requests_total: AtomicU64::new(0),
            http_errors_total: AtomicU64::new(0),
            started_at: Instant::now(),
            last_activity_ms: AtomicU64::new(0),
        }
    }

    fn tenant_semaphore(&self, account: &str) -> Arc<Semaphore> {
        let mut jobs = self.tenant_jobs.lock().unwrap_or_else(|e| e.into_inner());
        // Remove idle accounts so arbitrary account names cannot grow this map forever.
        jobs.retain(|_, semaphore| Arc::strong_count(semaphore) > 1);
        jobs.entry(account.to_owned())
            .or_insert_with(|| Arc::new(Semaphore::new(self.tenant_limit)))
            .clone()
    }

    #[inline]
    fn touch_activity(&self) {
        let ms = self.started_at.elapsed().as_millis().min(u64::MAX as u128) as u64;
        self.last_activity_ms.store(ms, Ordering::Relaxed);
    }

    #[inline]
    fn idle_duration(&self) -> Duration {
        let now_ms = self.started_at.elapsed().as_millis().min(u64::MAX as u128) as u64;
        let last_ms = self.last_activity_ms.load(Ordering::Relaxed);
        Duration::from_millis(now_ms.saturating_sub(last_ms))
    }
}

impl Service {
    // Park contenders before taking a blocking worker or an execution permit.
    // Dropping a waiting HTTP future also removes it from Tokio's FIFO mutex.
    async fn queue_write(&self, queue: &WriteQueue) -> Option<tokio::sync::OwnedMutexGuard<()>> {
        if let Ok(owner) = queue.clone().try_lock_owned() {
            return Some(owner);
        }
        let _pending = self.waiting_writers.try_acquire().ok()?;
        Some(queue.clone().lock_owned().await)
    }
}

pub(super) fn serve(
    manager: RuntimeManager,
    lease: RuntimeLease,
    listen: SocketAddr,
    token: String,
) -> Result<(), String> {
    if token.is_empty() || !token.bytes().all(|byte| byte.is_ascii_graphic()) {
        return Err("GRANATUM_HTTP_TOKEN must contain a nonempty bearer token".into());
    }
    // Keeper and the Compute lease are initialized on the caller's thread.
    let routes = routes::load(lease.identity())?;
    let mut service = Service::new(Databases { manager, lease }, routes, token);
    service.catalog = catalog::Catalog::from_env(&service)?;
    service.auth_keys = match std::env::var("GRANATUM_HTTP_AUTH_KEYS") {
        Ok(value) => RpcAuthKeys::parse(&value)?,
        Err(std::env::VarError::NotPresent) => None,
        Err(error) => return Err(format!("read HTTP auth keys: {error}")),
    };
    service.tenant_limit = match std::env::var("GRANATUM_MAX_D1_JOBS_PER_TENANT") {
        Ok(value) => value
            .parse::<usize>()
            .map_err(|e| format!("invalid tenant concurrency limit: {e}"))?
            .clamp(1, MAX_D1_JOBS),
        Err(std::env::VarError::NotPresent) => 64,
        Err(error) => return Err(format!("read tenant concurrency limit: {error}")),
    };
    super::shutdown::install()?;
    let service = Arc::new(service);
    let metrics_public = std::env::var("GRANATUM_METRICS_PUBLIC").as_deref() == Ok("1");
    let app = router(service.clone(), metrics_public);

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(|error| error.to_string())?;
    let result = runtime.block_on(async {
        let listener = tokio::net::TcpListener::bind(listen)
            .await
            .map_err(|e| e.to_string())?;
        let maintenance = Arc::downgrade(&service);
        let (stop_tx, stop_rx) = std::sync::mpsc::channel::<()>();
        let worker = std::thread::Builder::new()
            .name("granatum-sql-wal".into())
            .spawn(move || {
                let mut bootstrap_db = None;
                loop {
                    if !matches!(
                        stop_rx.recv_timeout(Duration::from_millis(250)),
                        Err(std::sync::mpsc::RecvTimeoutError::Timeout)
                    ) {
                        break;
                    }
                    let Some(service) = maintenance.upgrade() else {
                        break;
                    };
                    let idle_for = service.idle_duration();
                    if let Err(error) = service
                        .databases
                        .lease
                        .maintain_wal(&mut bootstrap_db, idle_for)
                    {
                        eprintln!("SQL HTTP WAL maintenance: {error}");
                    }
                    if service.catalog.is_some() || !service.routes.local.is_empty() {
                        let manager = &service.databases.manager;
                        let bootstrap = crate::model::protocol::StreamKeyV1::from(
                            service.databases.lease.identity(),
                        );
                        for key in manager.resident_keys() {
                            if key == bootstrap {
                                continue;
                            }
                            let route = (key.tenant_id.clone(), key.db_id.clone());
                            let gate = service
                                .catalog
                                .as_ref()
                                .and_then(|c| c.lookup(&route))
                                .map(|t| t.gate);
                            let _access = match &gate {
                                Some(g) => match catalog::admit(g) {
                                    Ok(guard) => Some(guard),
                                    Err(_) => continue,
                                },
                                None if service.routes.local.contains_key(&route) => None,
                                None => continue,
                            };
                            if let Some((lease, idle_for)) = manager.maintenance_lease(&key) {
                                if let Err(error) = lease.maintain_wal(&mut None, idle_for) {
                                    eprintln!("SQL HTTP WAL maintenance {}: {error}", key.db_id);
                                }
                            }
                        }
                    }
                }
            })
            .map_err(|e| e.to_string())?;
        eprintln!(
            "Granatum SQL HTTP listening on {}",
            listener.local_addr().map_err(|e| e.to_string())?
        );
        let result = axum::serve(listener, app)
            .with_graceful_shutdown(super::shutdown::wait_async())
            .await
            .map_err(|e| e.to_string());
        let _ = stop_tx.send(());
        worker
            .join()
            .map_err(|_| "WAL maintenance thread panicked".to_string())?;
        result
    });
    drop(runtime);
    service.sessions.shutdown();
    drop(service);
    result
}

fn router(service: Arc<Service>, metrics_public: bool) -> Router {
    let sql = Router::new()
        .route("/v2/pipeline", post(hrana::pipeline))
        .route("/v3/pipeline", post(hrana::pipeline))
        .route("/v3/cursor", post(hrana::cursor))
        .route(
            "/client/v4/accounts/{account}/d1/database/{database}/query",
            post(d1::query),
        )
        .route(
            "/client/v4/accounts/{account}/d1/database/{database}/raw",
            post(d1::raw),
        )
        .route(
            "/client/v4/accounts/{account}/d1/database/{database}/request-status",
            post(d1::request_status),
        )
        .layer(DefaultBodyLimit::max(MAX_REQUEST_BYTES));
    let admin = service
        .catalog
        .as_ref()
        .map(|_| admin::router(service.clone()));
    let app = http_router(sql, service, metrics_public);
    match admin {
        Some(routes) => app.merge(routes),
        None => app,
    }
}

fn http_router<D: metrics::Source>(
    sql: Router<Arc<Service<D>>>,
    service: Arc<Service<D>>,
    metrics_public: bool,
) -> Router {
    let api = sql
        .route("/v2", get(|| async { StatusCode::OK }))
        .route("/v3", get(|| async { StatusCode::OK }))
        .route_layer(middleware::from_fn_with_state(
            service.clone(),
            authenticate::<D, true>,
        ));
    let mut metrics = get(metrics::scrape::<D>);
    if !metrics_public {
        metrics = metrics.layer(middleware::from_fn_with_state(
            service.clone(),
            authenticate::<D, false>,
        ));
    }
    api.route("/metrics", metrics)
        .route("/healthz", get(metrics::healthz::<D>))
        .route("/readyz", get(metrics::readyz::<D>))
        .with_state(service)
}

fn bearer(request: &Request) -> Option<&str> {
    request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|value| {
            let (scheme, token) = value.to_str().ok()?.split_once(' ')?;
            scheme.eq_ignore_ascii_case("Bearer").then_some(token)
        })
}

// Keep the existing cluster/tenant claims wire-compatible. Database grants
// are specific to HTTP and cannot deserialize as a Keeper RPC scope.
#[derive(Clone, serde::Serialize, serde::Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum HttpScope {
    Cluster,
    Tenant { tenant_id: String },
    Database { tenant_id: String, db_id: String },
}

pub(super) fn database_token(tenant_id: String, db_id: String, ttl: u64) -> Result<String, String> {
    catalog::validate_ids(&tenant_id, &db_id)?;
    if !(1..=86400).contains(&ttl) {
        return Err("database token TTL must be 1..86400 seconds".into());
    }
    let keys = std::env::var("GRANATUM_HTTP_AUTH_KEYS").map_err(|e| e.to_string())?;
    RpcAuthKeys::parse(&keys)?
        .ok_or("GRANATUM_HTTP_AUTH_KEYS is required")?
        .mint_scoped(HttpScope::Database { tenant_id, db_id }, Some(ttl))
}

fn verify_http(keys: &RpcAuthKeys, token: &str, now: u64) -> Option<HttpScope> {
    let claims = keys.verify_claims::<HttpScope>(token, now).ok()?;
    let skew = crate::model::request::MAX_CLOCK_SKEW_MICROS as u64 / 1_000_000;
    if matches!(claims.scope, HttpScope::Database { .. })
        && claims.exp?.saturating_sub(now) > 86400 + skew
    {
        return None;
    }
    Some(claims.scope)
}

async fn authenticate<D: metrics::Source, const SQL_ACTIVITY: bool>(
    State(service): State<Arc<Service<D>>>,
    mut request: Request,
    next: Next,
) -> Response {
    let token = bearer(&request);
    let scope: Option<HttpScope> = token.and_then(|token| {
        if bool::from(token.as_bytes().ct_eq(service.token.as_bytes())) {
            Some(HttpScope::Cluster)
        } else {
            verify_http(service.auth_keys.as_ref()?, token, now_secs().ok()?)
        }
    });
    if let Some(scope) = scope {
        if !matches!(scope, HttpScope::Cluster)
            && !request.uri().path().starts_with("/client/v4/accounts/")
        {
            return failure(
                StatusCode::FORBIDDEN,
                "FORBIDDEN",
                "Tenant authorization denied".into(),
            );
        }
        request.extensions_mut().insert(scope);
        service.http_requests_total.fetch_add(1, Ordering::Relaxed);
        if SQL_ACTIVITY {
            service.touch_activity();
        }
        let response = next.run(request).await;
        if SQL_ACTIVITY {
            service.touch_activity();
        }
        if response.status().is_client_error() || response.status().is_server_error() {
            service.http_errors_total.fetch_add(1, Ordering::Relaxed);
        }
        return response;
    }
    if request.uri().path().starts_with("/client/v4/") {
        d1::failure(
            StatusCode::UNAUTHORIZED,
            10000,
            "Authentication error".into(),
        )
    } else {
        failure(
            StatusCode::UNAUTHORIZED,
            "AUTH_REQUIRED",
            "Authentication error".into(),
        )
    }
}

fn failure(status: StatusCode, code: &str, message: String) -> Response {
    (
        status,
        Json(json!({ "message": bounded_error(message), "code": code })),
    )
        .into_response()
}

fn bounded_error(mut message: String) -> String {
    let mut end = message.len().min(2048);
    while !message.is_char_boundary(end) {
        end -= 1;
    }
    message.truncate(end);
    message
}
