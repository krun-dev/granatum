//! Management endpoints have their own credential and are opt-in.
use super::*;
use axum::extract::{Path, Query};
use catalog::{Change, Error, Key};
use serde::Deserialize;

pub(super) fn router(service: Arc<Service>) -> Router {
    Router::new()
        .route("/admin/v1/databases", post(create).get(list))
        .route(
            "/admin/v1/databases/{tenant}/{db}",
            get(get_database).delete(disable),
        )
        .route("/admin/v1/databases/{tenant}/{db}/enable", post(enable))
        .route("/admin/v1/databases/{tenant}/{db}/usage", get(usage))
        .layer(DefaultBodyLimit::max(4096))
        .route_layer(middleware::from_fn_with_state(
            service.clone(),
            authenticate_admin,
        ))
        .with_state(service)
}

async fn authenticate_admin(
    State(service): State<Arc<Service>>,
    request: Request,
    next: Next,
) -> Response {
    let catalog = service.catalog.as_ref().unwrap();
    if !bearer(&request)
        .is_some_and(|token| bool::from(token.as_bytes().ct_eq(catalog.admin_token.as_bytes())))
    {
        return failure(
            StatusCode::UNAUTHORIZED,
            "AUTH_REQUIRED",
            "Admin authorization required".into(),
        );
    }
    next.run(request).await
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Create {
    tenant_id: String,
    db_id: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct List {
    tenant_id: String,
    #[serde(default)]
    after: String,
}

async fn list(State(service): State<Arc<Service>>, Query(query): Query<List>) -> Response {
    if let Err(msg) = catalog::validate_id(&query.tenant_id) {
        return failure(StatusCode::BAD_REQUEST, "INVALID_ID", msg);
    }
    if !query.after.is_empty() {
        if let Err(msg) = catalog::validate_id(&query.after) {
            return failure(StatusCode::BAD_REQUEST, "INVALID_ID", msg);
        }
    }
    let mut records = service
        .catalog
        .as_ref()
        .unwrap()
        .list(query.tenant_id, query.after);
    let more = records.len() > 100;
    records.truncate(100);
    let next = more.then(|| &records[99].db_id);
    Json(json!({"databases": records, "next_after": next})).into_response()
}

async fn get_database(State(service): State<Arc<Service>>, Path(key): Path<Key>) -> Response {
    match service.catalog.as_ref().unwrap().get(&key) {
        Some(record) => Json(record).into_response(),
        None => missing(),
    }
}

fn missing() -> Response {
    failure(
        StatusCode::NOT_FOUND,
        "DATABASE_NOT_FOUND",
        "Managed database not found".into(),
    )
}

async fn create(State(service): State<Arc<Service>>, Json(db): Json<Create>) -> Response {
    change(service, (db.tenant_id, db.db_id), Change::Create).await
}

async fn disable(State(service): State<Arc<Service>>, Path(key): Path<Key>) -> Response {
    change(service, key, Change::Disable).await
}

async fn enable(State(service): State<Arc<Service>>, Path(key): Path<Key>) -> Response {
    change(service, key, Change::Enable).await
}

async fn change(service: Arc<Service>, key: Key, change: Change) -> Response {
    if let Err(msg) = catalog::validate_ids(&key.0, &key.1) {
        return failure(StatusCode::BAD_REQUEST, "INVALID_ID", msg);
    }
    blocking(
        &service,
        &service.catalog.as_ref().unwrap().change_slots,
        move |service| match service.catalog.as_ref().unwrap().change(
            &service.routes,
            &service.databases.manager,
            key,
            change,
        ) {
            Ok((record, created)) => {
                let status = if created {
                    StatusCode::CREATED
                } else {
                    StatusCode::OK
                };
                (status, Json(record)).into_response()
            }
            Err(Error::Missing) => missing(),
            Err(Error::Conflict) => failure(
                StatusCode::CONFLICT,
                "DATABASE_CONFLICT",
                "Reserved or disabled database".into(),
            ),
            Err(Error::Full) => failure(
                StatusCode::CONFLICT,
                "CATALOG_FULL",
                "Managed database limit reached".into(),
            ),
            Err(Error::Storage(e)) => {
                eprintln!("D1 catalog update: {e}");
                failure(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "CATALOG_IO",
                    "Cannot persist catalog change".into(),
                )
            }
        },
    )
    .await
}

async fn usage(State(service): State<Arc<Service>>, Path(key): Path<Key>) -> Response {
    blocking(&service, &service.catalog.as_ref().unwrap().usage_slots, move |service| {
        let Some(target) = service.catalog.as_ref().unwrap().lookup(&key) else {
            return missing();
        };
        let Ok(_access) = catalog::admit(&target.gate) else {
            return missing();
        };
        let Ok(lease) = service.databases.manager.acquire_owner(target.identity) else {
            return failure(
                StatusCode::SERVICE_UNAVAILABLE,
                "DATABASE_UNAVAILABLE",
                "Cannot open database".into(),
            );
        };
        let status = lease.status();
        Json(json!({"logical_db_bytes": status.logical_db_bytes, "commit_lsn": status.commit_lsn}))
            .into_response()
    })
    .await
}

async fn blocking(
    service: &Arc<Service>,
    slots: &Arc<Semaphore>,
    job: impl FnOnce(&Service) -> Response + Send + 'static,
) -> Response {
    let service = service.clone();
    let Ok(slot) = slots.clone().try_acquire_owned() else {
        return failure(
            StatusCode::SERVICE_UNAVAILABLE,
            "ADMIN_BUSY",
            "Admin service is busy".into(),
        );
    };
    tokio::task::spawn_blocking(move || {
        let _slot = slot;
        job(&service)
    })
    .await
    .unwrap_or_else(|_| {
        failure(
            StatusCode::INTERNAL_SERVER_ERROR,
            "ADMIN_ERROR",
            "Admin worker stopped".into(),
        )
    })
}
