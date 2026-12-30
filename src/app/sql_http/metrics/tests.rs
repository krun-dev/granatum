use super::*;
use axum::body::{to_bytes, Body};
use axum::handler::Handler;
use axum::routing::any_service;
use serde_json::Value;

struct Fixture(fn() -> Result<Ready, String>);

fn healthy() -> Result<Ready, String> {
    Ok(Ready {
        commit_lsn: 27,
        writer_epoch: 3,
        raft_committed_index: 42,
    })
}

impl Source for Fixture {
    fn readiness(&self) -> Result<Ready, String> {
        (self.0)()
    }

    fn snapshot(&self) -> Result<Snapshot, String> {
        Ok(Snapshot {
            runtime: Status {
                commit_lsn: 27,
                applied_lsn: 26,
                writer_epoch: 3,
                page_cache_hits: 4,
                page_cache_misses: 5,
                page_cache_bytes: 6,
                page_cache_max_bytes: 7,
                logical_db_bytes: 8,
                ..Default::default()
            },
            wal_bytes: 9,
            archive: ReadStats {
                base_range_requests: 10,
                base_cache_hits: 11,
                object_cache_downloads: 12,
                object_cache_download_bytes: 13,
                object_cache_hits: 14,
                ..Default::default()
            },
            keeper: KeeperMetrics {
                identity: crate::model::protocol::WalIdentityV1 {
                    tenant_id: "account".into(),
                    db_id: "db".into(),
                    timeline_id: "main".into(),
                    storage_shard_id: 1,
                    shard_incarnation: 1,
                    placement_epoch: 1,
                },
                node_id: 1,
                current_leader: Some(1),
                term: 1,
                last_log_index: Some(43),
                committed_index: Some(42),
                applied_index: Some(41),
                meta_applied_index: None,
                client_writes: 18,
                rpc_requests: 19,
                page_read_requests: 20,
                metadata_image_bytes: 21,
                payload_memory_bytes: 22,
                page_index_bytes: 23,
                compacted_lsn: 0,
                retained_records: 24,
                retained_bytes: 25,
                oldest_retained_lsn: None,
            },
        })
    }
}

fn app(metrics_public: bool, fixture: Fixture) -> (Router, Arc<Service<Fixture>>) {
    let mut service = Service::new(fixture, routes::Routes::default(), "secret".into());
    service.started_at -= Duration::from_secs(10);
    let service = Arc::new(service);
    let app = http_router(Router::new(), service.clone(), metrics_public);
    (app, service)
}

async fn request(app: &Router, method: &str, path: &str, token: Option<&str>) -> Response {
    let mut req = Request::builder().method(method).uri(path);
    if let Some(token) = token {
        req = req.header(header::AUTHORIZATION, format!("Bearer {token}"));
    }
    // Dispatch through Axum's Handler interface without a listener or a Tower dependency.
    any_service(app.clone())
        .call(req.body(Body::empty()).unwrap(), ())
        .await
}

async fn body(response: Response) -> String {
    String::from_utf8(
        to_bytes(response.into_body(), 64 * 1024)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap()
}

fn run(f: impl std::future::Future<Output = ()>) {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap()
        .block_on(f)
}

#[test]
fn probes_report_uptime_and_keeper_readiness_without_auth() {
    run(async {
        let (app, _) = app(false, Fixture(healthy));
        let health = request(&app, "GET", "/healthz", None).await;
        assert_eq!(health.status(), StatusCode::OK);
        let health: Value = serde_json::from_str(&body(health).await).unwrap();
        assert_eq!(health["status"], "ok");
        assert!(health["uptime_seconds"].as_u64().unwrap() >= 10);
        let ready = request(&app, "GET", "/readyz", None).await;
        assert_eq!(ready.status(), StatusCode::OK);
        let ready: Value = serde_json::from_str(&body(ready).await).unwrap();
        assert_eq!(
            ready,
            json!({"status":"ready","commit_lsn":27,"writer_epoch":3,"raft_committed_index":42})
        );
    });
}

#[test]
fn readiness_reports_keeper_errors_and_timeouts() {
    run(async {
        for (source, expected) in [
            (
                Fixture(|| Err("Keeper unavailable".into())),
                "Keeper unavailable",
            ),
            (
                Fixture(|| {
                    std::thread::sleep(READY_TIMEOUT + Duration::from_millis(200));
                    healthy()
                }),
                "Keeper check timed out",
            ),
        ] {
            let (app, _) = app(false, source);
            let response = request(&app, "GET", "/readyz", None).await;
            assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
            let value: Value = serde_json::from_str(&body(response).await).unwrap();
            assert_eq!(value, json!({"status":"not_ready","error":expected}));
        }
    });
}

#[test]
fn protected_metrics_require_a_valid_token_and_expose_typed_samples() {
    run(async {
        let (app, service) = app(false, Fixture(healthy));
        let _job = service.d1_jobs.try_acquire().unwrap();
        for token in [None, Some("wrong")] {
            assert_eq!(
                request(&app, "GET", "/metrics", token).await.status(),
                StatusCode::UNAUTHORIZED
            );
        }
        let response = request(&app, "GET", "/metrics", Some("secret")).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers()[header::CONTENT_TYPE],
            "text/plain; version=0.0.4; charset=utf-8"
        );
        assert_eq!(service.last_activity_ms.load(Ordering::Relaxed), 0);
        let text = body(response).await;
        assert!(text.ends_with('\n'));
        let mut families = std::collections::HashMap::new();
        let mut lines = text.lines();
        while let Some(help) = lines.next() {
            let (name, description) = help
                .strip_prefix("# HELP granatum_")
                .unwrap()
                .split_once(' ')
                .unwrap();
            assert!(!description.is_empty());
            let kind = if name.ends_with("_total") {
                "counter"
            } else {
                "gauge"
            };
            assert_eq!(
                lines.next().unwrap(),
                format!("# TYPE granatum_{name} {kind}")
            );
            let (sample, value) = lines.next().unwrap().split_once(' ').unwrap();
            assert_eq!(sample, format!("granatum_{name}"));
            assert!(families
                .insert(name, value.parse::<u64>().unwrap())
                .is_none());
        }
        assert!(families.remove("process_uptime_seconds").is_some());
        for (name, value) in [
            ("http_requests_total", 1),
            ("http_errors_total", 0),
            ("d1_jobs_in_flight", 1),
            ("d1_jobs_max", MAX_D1_JOBS as u64),
            ("commit_lsn", 27),
            ("applied_lsn", 26),
            ("writer_epoch", 3),
            ("page_cache_hits_total", 4),
            ("page_cache_misses_total", 5),
            ("page_cache_bytes", 6),
            ("page_cache_max_bytes", 7),
            ("logical_db_bytes", 8),
            ("compute_wal_bytes", 9),
            ("archive_base_range_requests_total", 10),
            ("archive_base_cache_hits_total", 11),
            ("object_cache_downloads_total", 12),
            ("object_cache_download_bytes_total", 13),
            ("object_cache_hits_total", 14),
            ("keeper_raft_last_log_index", 43),
            ("keeper_raft_committed_index", 42),
            ("keeper_raft_applied_index", 41),
            ("keeper_client_writes_total", 18),
            ("keeper_rpc_requests_total", 19),
            ("keeper_page_read_requests_total", 20),
            ("keeper_region_metadata_bytes", 21),
            ("keeper_region_payload_bytes", 22),
            ("keeper_region_page_index_bytes", 23),
            ("keeper_retained_records", 24),
            ("keeper_retained_bytes", 25),
        ] {
            assert_eq!(families.remove(name), Some(value), "{name}");
        }
        assert!(families.is_empty());
    });
}

#[test]
fn public_scrapes_measure_only_authenticated_api_traffic() {
    run(async {
        let (app, _) = app(true, Fixture(healthy));
        for (method, path, token, expected) in [
            ("GET", "/metrics", None, StatusCode::OK),
            ("GET", "/healthz", None, StatusCode::OK),
            ("GET", "/readyz", None, StatusCode::OK),
            ("GET", "/v3", None, StatusCode::UNAUTHORIZED),
            ("GET", "/v3", Some("secret"), StatusCode::OK),
            (
                "POST",
                "/v3",
                Some("secret"),
                StatusCode::METHOD_NOT_ALLOWED,
            ),
        ] {
            assert_eq!(request(&app, method, path, token).await.status(), expected);
        }
        let text = body(request(&app, "GET", "/metrics", None).await).await;
        assert!(text
            .lines()
            .any(|line| line == "granatum_http_requests_total 2"));
        assert!(text
            .lines()
            .any(|line| line == "granatum_http_errors_total 1"));
    });
}
