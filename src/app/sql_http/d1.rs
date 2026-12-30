mod idempotency;

use super::*;
use crate::model::request::{SqlStatement, SqlValue};
use crate::sqlite::connection::QueryResult;
use axum::body::Bytes;
use axum::extract::Path;
use axum::http::HeaderMap;
use axum::Extension;
use serde::Deserialize;
use serde_json::Value;

#[derive(Deserialize)]
#[serde(untagged)]
enum Input {
    Batch { batch: Vec<Statement> },
    Single(Statement),
}

#[derive(Deserialize)]
struct Statement {
    sql: String,
    #[serde(default)]
    params: Option<Vec<Value>>,
}

#[derive(Clone, Copy, PartialEq)]
enum Operation {
    Query,
    Raw,
    Status,
}

pub(super) async fn request_status(
    State(service): State<Arc<Service>>,
    Path(path): Path<(String, String)>,
    Extension(scope): Extension<HttpScope>,
    headers: HeaderMap,
    bytes: Bytes,
) -> Response {
    run(service, path, scope, headers, bytes, Operation::Status).await
}

pub(super) async fn query(
    State(service): State<Arc<Service>>,
    Path(path): Path<(String, String)>,
    Extension(scope): Extension<HttpScope>,
    headers: HeaderMap,
    bytes: Bytes,
) -> Response {
    run(service, path, scope, headers, bytes, Operation::Query).await
}

pub(super) async fn raw(
    State(service): State<Arc<Service>>,
    Path(path): Path<(String, String)>,
    Extension(scope): Extension<HttpScope>,
    headers: HeaderMap,
    bytes: Bytes,
) -> Response {
    run(service, path, scope, headers, bytes, Operation::Raw).await
}

pub(super) type GuardError = (StatusCode, u16, &'static str);

pub(super) fn guard_failure((status, code, message): GuardError) -> Response {
    failure(status, code, message.into())
}

pub(super) fn authorize_database(
    scope: &HttpScope,
    account: &str,
    database: &str,
) -> Result<(), GuardError> {
    match scope {
        HttpScope::Cluster => Ok(()),
        HttpScope::Tenant { tenant_id } if tenant_id == account => Ok(()),
        HttpScope::Database { tenant_id, db_id } if tenant_id == account && db_id == database => {
            Ok(())
        }
        HttpScope::Database { .. } => Err((
            StatusCode::FORBIDDEN,
            10000,
            "Database authorization denied",
        )),
        _ => Err((StatusCode::FORBIDDEN, 10000, "Tenant authorization denied")),
    }
}

pub(super) fn tenant_permit<D>(
    service: &Service<D>,
    account: &str,
) -> Result<tokio::sync::OwnedSemaphorePermit, GuardError> {
    service
        .tenant_semaphore(account)
        .try_acquire_owned()
        .map_err(|_| {
            (
                StatusCode::TOO_MANY_REQUESTS,
                7500,
                "Tenant concurrency limit exceeded",
            )
        })
}

async fn run(
    service: Arc<Service>,
    (account, database): (String, String),
    scope: HttpScope,
    headers: HeaderMap,
    bytes: Bytes,
    operation: Operation,
) -> Response {
    if let Err(error) = authorize_database(&scope, &account, &database) {
        return guard_failure(error);
    }
    let identity = service.databases.lease.identity();
    let key = (account.clone(), database);
    let (routed, writer, gate) = if account == identity.tenant_id && key.1 == identity.db_id {
        (None, service.bootstrap_writer.clone(), None)
    } else if let Some(route) = service.routes.local.get(&key) {
        (Some(route.identity.clone()), route.writer.clone(), None)
    } else if let Some(route) = service.catalog.as_ref().and_then(|c| c.lookup(&key)) {
        (Some(route.identity), route.writer, Some(route.gate))
    } else {
        return failure(StatusCode::NOT_FOUND, 7404, "Database not found".into());
    };
    let (inputs, token) = match parse(&bytes)
        .and_then(|inputs| idempotency::prepare(&headers, inputs, operation == Operation::Status))
    {
        Ok(inputs) => inputs,
        Err(error) => return failure(StatusCode::BAD_REQUEST, 7500, error),
    };
    let tenant_slot = match tenant_permit(&service, &account) {
        Ok(slot) => slot,
        Err(error) => return guard_failure(error),
    };
    // Keyed execution also serializes at the runtime request gate. Queue it
    // before taking a blocking thread, but let status checks bypass the queue.
    let owner = if operation != Operation::Status
        && (token.is_some()
            || matches!(inputs.as_slice(), [s] if crate::sqlite::connection::starts_with_dml(&s.sql)))
    {
        let Some(owner) = service.queue_write(&writer).await else {
            return failure(
                StatusCode::SERVICE_UNAVAILABLE,
                7500,
                "SQL service is busy".into(),
            );
        };
        Some(owner)
    } else {
        None
    };
    let Ok(slot) = service.d1_jobs.clone().try_acquire_owned() else {
        return failure(
            StatusCode::SERVICE_UNAVAILABLE,
            7500,
            "SQL service is busy".into(),
        );
    };
    let result = tokio::task::spawn_blocking(move || {
        let _slot = slot;
        let _tenant_slot = tenant_slot;
        // Recheck admission after queueing. A disable drains executing SQL and
        // revokes even queued requests which captured the old route.
        let _access = gate.as_ref().map(|g| catalog::admit(g)).transpose()?;
        let lease = match routed {
            Some(identity) => service
                .databases
                .manager
                .acquire_owner(identity)
                .map_err(|e| (StatusCode::SERVICE_UNAVAILABLE, e.to_string()))?,
            None => service.databases.lease.clone(),
        };
        if let Some(token) = token {
            let response = idempotency::run(&lease, token, &inputs, operation);
            drop(owner);
            return response;
        }
        let raw = operation == Operation::Raw;
        let results = execute_d1(&lease, &inputs, !raw)?;
        drop(owner);
        success(&results, raw, None)
    })
    .await;
    match result {
        Ok(Ok(response)) => response,
        Ok(Err((StatusCode::NOT_FOUND, error))) => failure(StatusCode::NOT_FOUND, 7404, error),
        Ok(Err((status, error))) => failure(status, 7500, error),
        Err(_) => failure(
            StatusCode::INTERNAL_SERVER_ERROR,
            7500,
            "SQL worker stopped".into(),
        ),
    }
}

fn execute_d1(
    lease: &RuntimeLease,
    inputs: &[SqlStatement],
    object_rows: bool,
) -> Result<Vec<QueryResult>, (StatusCode, String)> {
    let unavailable = |error| (StatusCode::SERVICE_UNAVAILABLE, error);
    let bad_request = |error| (StatusCode::BAD_REQUEST, error);
    if let [input] = inputs {
        let db = lease.take_d1().map_err(unavailable)?;
        if let Some(results) = db
            .try_stateless_d1(input, object_rows)
            .map_err(bad_request)?
        {
            lease.park_d1(db);
            return Ok(results);
        }
    }
    let db = lease.open_database().map_err(unavailable)?;
    db.exec("PRAGMA foreign_keys = ON").map_err(unavailable)?;
    db.http_atomic_batch(inputs, object_rows)
        .map_err(bad_request)
}

fn parse(bytes: &[u8]) -> Result<Vec<SqlStatement>, String> {
    let input: Input = serde_json::from_slice(bytes).map_err(|error| error.to_string())?;
    let inputs = match input {
        Input::Batch { batch } => batch,
        Input::Single(statement) => vec![statement],
    };
    if inputs.is_empty() || inputs.len() > 1024 {
        return Err("request requires 1..1024 statements".into());
    }
    inputs
        .into_iter()
        .map(|input| {
            let params = input
                .params
                .unwrap_or_default()
                .into_iter()
                .map(param)
                .collect::<Result<_, _>>()?;
            Ok(SqlStatement {
                sql: input.sql,
                params,
            })
        })
        .collect()
}

fn param(value: Value) -> Result<SqlValue, String> {
    match value {
        Value::Null => Ok(SqlValue::Null),
        Value::Bool(value) => Ok(SqlValue::Integer(i64::from(value))),
        Value::Number(number) if number.is_i64() => Ok(SqlValue::Integer(number.as_i64().unwrap())),
        Value::Number(number) if number.is_f64() => Ok(SqlValue::Real(number.as_f64().unwrap())),
        Value::String(value) => Ok(SqlValue::Text(value)),
        Value::Array(bytes) => bytes
            .into_iter()
            .map(|byte| {
                byte.as_u64()
                    .and_then(|n| u8::try_from(n).ok())
                    .ok_or("invalid D1 BLOB byte".to_string())
            })
            .collect::<Result<Vec<_>, _>>()
            .map(SqlValue::Blob),
        _ => Err("invalid D1 SQL parameter".into()),
    }
}

struct D1SqlValue<'a>(&'a SqlValue);
impl serde::Serialize for D1SqlValue<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self.0 {
            SqlValue::Null => serializer.serialize_none(),
            SqlValue::Integer(v) => serializer.serialize_i64(*v),
            SqlValue::Real(v) => serializer.serialize_f64(*v),
            SqlValue::Text(v) => serializer.serialize_str(v),
            SqlValue::Blob(v) => {
                use serde::ser::SerializeSeq;
                let mut seq = serializer.serialize_seq(Some(v.len()))?;
                for &b in v {
                    seq.serialize_element(&b)?;
                }
                seq.end()
            }
        }
    }
}

struct D1ObjectRow<'a> {
    cols: &'a [crate::sqlite::connection::Column],
    row: &'a [SqlValue],
}
impl serde::Serialize for D1ObjectRow<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        let len = self.cols.len().min(self.row.len());
        let mut map = serializer.serialize_map(Some(len))?;
        for (col, val) in self.cols.iter().zip(self.row.iter()) {
            map.serialize_entry(&col.name, &D1SqlValue(val))?;
        }
        map.end()
    }
}

struct D1ArrayRow<'a>(&'a [SqlValue]);
impl serde::Serialize for D1ArrayRow<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeSeq;
        let mut seq = serializer.serialize_seq(Some(self.0.len()))?;
        for val in self.0 {
            seq.serialize_element(&D1SqlValue(val))?;
        }
        seq.end()
    }
}

struct D1ResultsBody<'a> {
    result: &'a QueryResult,
    raw: bool,
}
impl serde::Serialize for D1ResultsBody<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        if self.raw {
            use serde::ser::SerializeMap;
            struct ColNames<'a>(&'a [crate::sqlite::connection::Column]);
            impl serde::Serialize for ColNames<'_> {
                fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
                    use serde::ser::SerializeSeq;
                    let mut seq = s.serialize_seq(Some(self.0.len()))?;
                    for c in self.0 {
                        seq.serialize_element(&c.name)?;
                    }
                    seq.end()
                }
            }
            struct RawRows<'a>(&'a [Vec<SqlValue>]);
            impl serde::Serialize for RawRows<'_> {
                fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
                    use serde::ser::SerializeSeq;
                    let mut seq = s.serialize_seq(Some(self.0.len()))?;
                    for row in self.0 {
                        seq.serialize_element(&D1ArrayRow(row))?;
                    }
                    seq.end()
                }
            }
            let mut map = serializer.serialize_map(Some(2))?;
            map.serialize_entry("columns", &ColNames(&self.result.cols))?;
            map.serialize_entry("rows", &RawRows(&self.result.rows))?;
            map.end()
        } else {
            use serde::ser::SerializeSeq;
            let mut seq = serializer.serialize_seq(Some(self.result.rows.len()))?;
            for row in &self.result.rows {
                seq.serialize_element(&D1ObjectRow {
                    cols: &self.result.cols,
                    row,
                })?;
            }
            seq.end()
        }
    }
}

#[derive(serde::Serialize)]
struct D1Meta {
    duration: f64,
    changes: i64,
    last_row_id: i64,
}

#[derive(serde::Serialize)]
struct D1Item<'a> {
    success: bool,
    results: D1ResultsBody<'a>,
    meta: D1Meta,
}

#[derive(serde::Serialize)]
struct D1ResponseEnvelope<'a> {
    success: bool,
    errors: [(); 0],
    messages: [(); 0],
    result: Vec<D1Item<'a>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    receipt: Option<idempotency::Receipt>,
}

fn success(
    results: &[QueryResult],
    raw: bool,
    receipt: Option<idempotency::Receipt>,
) -> Result<Response, (StatusCode, String)> {
    let items: Vec<D1Item<'_>> = results
        .iter()
        .map(|result| D1Item {
            success: true,
            results: D1ResultsBody { result, raw },
            meta: D1Meta {
                duration: result.duration_ms,
                changes: result.changed_rows,
                last_row_id: result.last_insert_rowid.unwrap_or_default(),
            },
        })
        .collect();
    let body = serde_json::to_vec(&D1ResponseEnvelope {
        success: true,
        errors: [],
        messages: [],
        result: items,
        receipt,
    })
    .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    Ok((
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json")],
        body,
    )
        .into_response())
}

pub(super) fn failure(status: StatusCode, code: u16, message: String) -> Response {
    (status, Json(json!({"success": false, "errors": [{"code": code, "message": bounded_error(message)}], "messages": [], "result": null}))).into_response()
}
