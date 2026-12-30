use super::*;
use crate::app::manager::RuntimeManagerConfig;
use crate::model::protocol::WalIdentityV1;
use crate::model::request::{new_key, now_micros};
use crate::runtime::engine::StoragePolicy;

#[test]
fn queued_writer_yields_the_last_job_to_reads_and_status() {
    let root = std::env::temp_dir().join(format!("granatum-d1-queue-{}", std::process::id()));
    std::fs::create_dir(&root).unwrap();
    let identity = WalIdentityV1 {
        tenant_id: "a".into(),
        db_id: "hot".into(),
        timeline_id: "main".into(),
        storage_shard_id: 1,
        shard_incarnation: 1,
        placement_epoch: 1,
    };
    let mut config = RuntimeManagerConfig::production_defaults("d1-queue".into());
    config.storage_policy = StoragePolicy::UnsafeLocal;
    let manager = RuntimeManager::open(&root, config, identity.clone()).unwrap();
    let lease = manager.acquire_owner(identity.clone()).unwrap();
    let mut routes = routes::Routes::default();
    let cold = ("b".to_string(), "cold".to_string());
    routes.local.insert(
        cold.clone(),
        routes::Target {
            identity: WalIdentityV1 {
                tenant_id: cold.0.clone(),
                db_id: cold.1.clone(),
                ..identity
            },
            writer: Default::default(),
        },
    );
    let mut service = Service::new(Databases { manager, lease }, routes, "test".into());
    service.d1_jobs = Arc::new(Semaphore::new(1));
    service.tenant_limit = 1;
    let service = Arc::new(service);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let hot = ("a".to_string(), "hot".to_string());
        let mut headers = HeaderMap::new();
        let key = hex::encode(new_key(now_micros().unwrap()).unwrap());
        headers.insert("idempotency-key", key.parse().unwrap());
        let body = Bytes::from_static(br#"{"sql":"SELECT 1"}"#);
        let park_writer = || async {
            let owner = service.bootstrap_writer.lock().await;
            let pending = tokio::spawn(run(
                service.clone(),
                hot.clone(),
                HttpScope::Cluster,
                headers.clone(),
                body.clone(),
                Operation::Query,
            ));
            tokio::time::timeout(Duration::from_secs(5), async {
                while service.waiting_writers.available_permits() == MAX_D1_JOBS {
                    assert!(!pending.is_finished());
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            (owner, pending)
        };
        let (owner, pending) = park_writer().await;
        assert_eq!(service.d1_jobs.available_permits(), 1);
        assert_eq!(service.tenant_semaphore("a").available_permits(), 0);
        let status = run(
            service.clone(),
            cold.clone(),
            HttpScope::Cluster,
            headers.clone(),
            body.clone(),
            Operation::Status,
        )
        .await;
        assert_eq!(status.status(), StatusCode::ACCEPTED);
        let read = run(
            service.clone(),
            cold,
            HttpScope::Cluster,
            HeaderMap::new(),
            body.clone(),
            Operation::Query,
        )
        .await;
        assert_eq!(read.status(), StatusCode::OK);
        drop(owner);
        assert_eq!(pending.await.unwrap().status(), StatusCode::OK);
        // A queued request must reacquire admission after the owner releases.
        let (owner, pending) = park_writer().await;
        let held = service.d1_jobs.try_acquire().unwrap();
        drop(owner);
        assert_eq!(
            pending.await.unwrap().status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
        drop(held);

        let (owner, pending) = park_writer().await;
        pending.abort();
        assert!(pending.await.unwrap_err().is_cancelled());
        drop(owner);
        assert_eq!(service.tenant_semaphore("a").available_permits(), 1);
        assert_eq!(service.d1_jobs.available_permits(), 1);
        assert_eq!(service.waiting_writers.available_permits(), MAX_D1_JOBS);
    });
    drop(runtime);
    drop(service);
    std::fs::remove_dir_all(root).unwrap();
}
