use super::*;
use crate::keeper::rpc::auth::RpcAuthScope;
use axum::body::{to_bytes, Body};
use axum::extract::Path;
use axum::handler::Handler;
use axum::routing::any_service;
use axum::Extension;

struct Fixture;
impl metrics::Source for Fixture {
    fn readiness(&self) -> Result<metrics::Ready, String> {
        Err("unused".into())
    }
    fn snapshot(&self) -> Result<metrics::Snapshot, String> {
        Err("unused".into())
    }
}

async fn guarded(
    State(service): State<Arc<Service<Fixture>>>,
    Path((account, database)): Path<(String, String)>,
    Extension(scope): Extension<HttpScope>,
) -> Response {
    if let Err(error) = d1::authorize_database(&scope, &account, &database) {
        return d1::guard_failure(error);
    }
    match d1::tenant_permit(&service, &account) {
        Ok(_permit) => StatusCode::OK.into_response(),
        Err(error) => d1::guard_failure(error),
    }
}

async fn request(app: &Router, account: &str, token: &str) -> Response {
    let request = Request::builder()
        .method("POST")
        .uri(format!(
            "/client/v4/accounts/{account}/d1/database/db/query"
        ))
        .header(header::AUTHORIZATION, format!("Bearer {token}"))
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(r#"{"sql":"SELECT 1"}"#))
        .unwrap();
    any_service(app.clone()).call(request, ()).await
}

#[test]
fn scoped_auth_and_tenant_quotas() {
    let keys = RpcAuthKeys::parse("test:secret").unwrap().unwrap();
    let tenant = keys
        .mint(RpcAuthScope::Tenant("acct-a".into()), None)
        .unwrap();
    let expired = keys.mint(RpcAuthScope::Cluster, Some(0)).unwrap();
    let mut service = Service::new(Fixture, routes::Routes::default(), "static".into());
    service.auth_keys = Some(keys);
    service.tenant_limit = 1;
    let service = Arc::new(service);
    let sql = Router::new().route(
        "/client/v4/accounts/{account}/d1/database/{database}/query",
        post(guarded),
    );
    let app = http_router(sql, service.clone(), false);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        for account in ["acct-a", "acct-b"] {
            assert_eq!(
                request(&app, account, "static").await.status(),
                StatusCode::OK
            );
        }
        assert_eq!(
            request(&app, "acct-a", &tenant).await.status(),
            StatusCode::OK
        );
        let denied = request(&app, "acct-b", &tenant).await;
        assert_eq!(denied.status(), StatusCode::FORBIDDEN);
        let body = to_bytes(denied.into_body(), 4096).await.unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&body).unwrap()["errors"][0]["message"],
            "Tenant authorization denied"
        );
        assert_eq!(
            request(&app, "acct-a", &expired).await.status(),
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            request(&app, "acct-a", &(tenant.clone() + "x"))
                .await
                .status(),
            StatusCode::UNAUTHORIZED
        );
        let _held = service
            .tenant_semaphore("acct-a")
            .try_acquire_owned()
            .unwrap();
        let limited = request(&app, "acct-a", "static").await;
        assert_eq!(limited.status(), StatusCode::TOO_MANY_REQUESTS);
        let body = to_bytes(limited.into_body(), 4096).await.unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&body).unwrap()["errors"][0]["message"],
            "Tenant concurrency limit exceeded"
        );
        assert_eq!(
            request(&app, "acct-b", "static").await.status(),
            StatusCode::OK
        );
    });
    drop(app);
    drop(runtime);
    drop(service);
}

#[test]
fn database_tokens_require_expiry_and_cannot_authorize_keeper() {
    let keys = RpcAuthKeys::parse("current:secret").unwrap().unwrap();
    let scope = HttpScope::Database {
        tenant_id: "org".into(),
        db_id: "db".into(),
    };
    let full_day = keys.mint_scoped(scope.clone(), Some(86400)).unwrap();
    let exp = keys
        .verify_claims::<HttpScope>(&full_day, now_secs().unwrap())
        .unwrap()
        .exp
        .unwrap();
    assert!(verify_http(&keys, &full_day, exp - 86405).is_some());
    assert!(verify_http(&keys, &full_day, exp - 86406).is_none());
    assert!(verify_http(&keys, &full_day, exp).is_none());
    let token = keys.mint_scoped(scope.clone(), Some(60)).unwrap();
    let now = now_secs().unwrap();
    assert!(keys.verify(&token, now).is_err());
    assert!(verify_http(&keys, &token, now + 60).is_none());
    assert!(verify_http(&keys, &keys.mint_scoped(scope.clone(), None).unwrap(), now).is_none());
    assert!(verify_http(&keys, &keys.mint_scoped(scope, Some(90000)).unwrap(), now).is_none());
    let granted = verify_http(&keys, &token, now).unwrap();
    assert!(d1::authorize_database(&granted, "org", "db").is_ok());
    assert!(d1::authorize_database(&granted, "org", "other").is_err());
    assert!(d1::authorize_database(&granted, "other", "db").is_err());
}
