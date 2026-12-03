use super::*;
use crate::model::request::{SqlStatement, SqlValue};
use crate::sqlite::connection::QueryResult;
use axum::body::Bytes;
use axum::extract::Path;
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

pub(super) async fn query(
    State(service): State<Arc<Service>>,
    Path(path): Path<(String, String)>,
    bytes: Bytes,
) -> Response {
    run(service, path, bytes, false).await
}

pub(super) async fn raw(
    State(service): State<Arc<Service>>,
    Path(path): Path<(String, String)>,
    bytes: Bytes,
) -> Response {
    run(service, path, bytes, true).await
}

async fn run(
    service: Arc<Service>,
    (account, database): (String, String),
    bytes: Bytes,
    raw: bool,
) -> Response {
    let identity = service.lease.identity();
    let (routed, writer) = if account == identity.tenant_id && database == identity.db_id {
        (None, &service.bootstrap_writer)
    } else if let Some(route) = service.routes.get(&(account, database)) {
        (Some(route.identity.clone()), &route.writer)
    } else {
        return failure(StatusCode::NOT_FOUND, 7404, "Database not found".into());
    };
    let inputs = match parse(&bytes) {
        Ok(inputs) => inputs,
        Err(error) => return failure(StatusCode::BAD_REQUEST, 7500, error),
    };
    // Multi-statement requests already amortize a commit. Let SQLite schedule
    // those transactions so the next batch can prepare while its peer finishes.
    let owner = if matches!(inputs.as_slice(), [s] if crate::sqlite::connection::starts_with_dml(&s.sql))
    {
        let Some(owner) = service.queue_write(writer).await else {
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
        let lease = match routed {
            Some(identity) => service
                .manager
                .acquire_owner(identity)
                .map_err(|e| (StatusCode::SERVICE_UNAVAILABLE, e.to_string()))?,
            None => service.lease.clone(),
        };
        let results = execute_d1(&lease, &inputs, !raw)?;
        drop(owner);
        Ok::<_, (StatusCode, String)>(
            results
                .into_iter()
                .map(|result| format(result, raw))
                .collect::<Vec<_>>(),
        )
    })
    .await;
    match result {
        Ok(Ok(result)) => {
            Json(json!({"success": true, "errors": [], "messages": [], "result": result}))
                .into_response()
        }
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
        db.exec("PRAGMA foreign_keys = ON").map_err(unavailable)?;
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

fn value(sql: SqlValue) -> Value {
    match sql {
        SqlValue::Null => Value::Null,
        SqlValue::Integer(value) => json!(value),
        SqlValue::Real(value) => json!(value),
        SqlValue::Text(value) => json!(value),
        SqlValue::Blob(value) => json!(value),
    }
}

fn format(result: QueryResult, raw: bool) -> Value {
    let columns: Vec<_> = result.cols.into_iter().map(|col| col.name).collect();
    let rows = result
        .rows
        .into_iter()
        .map(|row| {
            if raw {
                Value::Array(row.into_iter().map(value).collect())
            } else {
                Value::Object(
                    columns
                        .iter()
                        .cloned()
                        .zip(row.into_iter().map(value))
                        .collect(),
                )
            }
        })
        .collect::<Vec<_>>();
    let results = if raw {
        json!({"columns": columns, "rows": rows})
    } else {
        json!(rows)
    };
    json!({"success": true, "results": results,
        "meta": {"duration": result.duration_ms, "changes": result.changed_rows,
            "last_row_id": result.last_insert_rowid.unwrap_or_default()}})
}

pub(super) fn failure(status: StatusCode, code: u16, message: String) -> Response {
    (status, Json(json!({"success": false, "errors": [{"code": code, "message": bounded_error(message)}], "messages": [], "result": null}))).into_response()
}
