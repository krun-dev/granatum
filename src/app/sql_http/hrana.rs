use super::{failure, Json, Response, Service, State};
use crate::app::manager::{ManagedDatabase, RuntimeLease};
use crate::model::request::SqlValue;
use crate::sqlite::connection::{QueryResult, ResultBudget};
use axum::body::Bytes;
use axum::http::{header, StatusCode};
use axum::response::IntoResponse;
use base64::engine::general_purpose::{STANDARD, STANDARD_NO_PAD, URL_SAFE_NO_PAD};
use base64::Engine;
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::io::Read;
use std::sync::{mpsc, Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::{oneshot, OwnedSemaphorePermit, Semaphore};

const STREAM_IDLE: Duration = Duration::from_secs(30);
const MAX_STEPS: usize = 1024;

pub(super) struct Sessions {
    active: Mutex<HashMap<String, Session>>,
    slots: Arc<Semaphore>,
    workers: Mutex<Vec<std::thread::JoinHandle<()>>>,
}

struct Session {
    send: mpsc::Sender<Job>,
    expires: Instant,
}

struct Job {
    requests: Vec<StreamRequest>,
    done: oneshot::Sender<Result<PipelineOutput, String>>,
}

struct PipelineOutput {
    results: Vec<Value>,
    closed: bool,
}

impl Sessions {
    pub(super) fn new() -> Self {
        Self {
            active: Mutex::new(HashMap::new()),
            slots: Arc::new(Semaphore::new(32)),
            workers: Mutex::new(Vec::new()),
        }
    }

    pub(super) fn shutdown(&self) {
        self.active.lock().unwrap().clear();
        for worker in self.workers.lock().unwrap().drain(..) {
            let _ = worker.join();
        }
    }

    async fn execute(
        &self,
        service: &Service,
        baton: Option<String>,
        requests: Vec<StreamRequest>,
    ) -> Result<(Option<String>, Vec<Value>), StreamError> {
        let lease = &service.databases.lease;
        // Common SDK autocommit calls send execute + close in one request.
        // Reuse the blocking pool when the connection need not outlive the request.
        if baton.is_none() && requests.iter().any(|r| matches!(r, StreamRequest::Close)) {
            let owner = match requests.as_slice() {
                [StreamRequest::Execute { stmt }, StreamRequest::Close]
                    if stmt
                        .sql
                        .as_deref()
                        .is_some_and(crate::sqlite::connection::starts_with_dml) =>
                {
                    Some(
                        service
                            .queue_write(&service.bootstrap_writer)
                            .await
                            .ok_or_else(too_many_streams)?,
                    )
                }
                _ => None,
            };
            let slot = self.acquire_slot()?;
            let lease = lease.clone();
            let output = tokio::task::spawn_blocking(move || {
                let _slot = slot;
                let _owner = owner;
                let mut stream = Stream::open(&lease)?;
                Ok::<_, String>(stream.run(requests))
            })
            .await
            .map_err(|_| {
                StreamError(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "INTERNAL",
                    "SQL worker stopped".into(),
                )
            })?
            .map_err(cant_open)?;
            return Ok((None, output.results));
        }
        let next = new_baton().map_err(|error| {
            StreamError(
                StatusCode::INTERNAL_SERVER_ERROR,
                "INTERNAL",
                error.to_string(),
            )
        })?;
        let send = {
            let mut active = self.active.lock().unwrap();
            active.retain(|_, stream| stream.expires > Instant::now());
            match baton {
                Some(baton) => active
                    .remove(&baton)
                    .map(|session| session.send)
                    .ok_or_else(stream_expired)?,
                None => self.start(lease.clone())?,
            }
        };
        let (done, receiver) = oneshot::channel();
        send.send(Job { requests, done })
            .map_err(|_| stream_expired())?;
        let output = receiver
            .await
            .map_err(|_| stream_expired())?
            .map_err(cant_open)?;
        let baton = if output.closed {
            None
        } else {
            self.active.lock().unwrap().insert(
                next.clone(),
                Session {
                    send,
                    expires: Instant::now() + STREAM_IDLE,
                },
            );
            Some(next)
        };
        Ok((baton, output.results))
    }

    fn acquire_slot(&self) -> Result<OwnedSemaphorePermit, StreamError> {
        self.slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| too_many_streams())
    }

    fn start(&self, lease: RuntimeLease) -> Result<mpsc::Sender<Job>, StreamError> {
        let slot = self.acquire_slot()?;
        let (send, receive) = mpsc::channel::<Job>();
        let worker = std::thread::Builder::new()
            .name("granatum-sql-stream".into())
            .spawn(move || {
                let _slot = slot;
                // SQLite is opened in NOMUTEX mode. Keep it on this thread for the stream's lifetime.
                let mut stream = match Stream::open(&lease) {
                    Ok(stream) => stream,
                    Err(error) => {
                        if let Ok(job) = receive.recv_timeout(STREAM_IDLE) {
                            let _ = job.done.send(Err(error));
                        }
                        return;
                    }
                };
                while let Ok(job) = receive.recv_timeout(STREAM_IDLE) {
                    let output = stream.run(job.requests);
                    let closed = output.closed;
                    if job.done.send(Ok(output)).is_err() || closed {
                        break;
                    }
                }
            })
            .map_err(|error| {
                StreamError(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "INTERNAL",
                    error.to_string(),
                )
            })?;
        let mut workers = self.workers.lock().unwrap();
        workers.retain(|worker| !worker.is_finished());
        workers.push(worker);
        Ok(send)
    }
}

struct Stream {
    db: Option<ManagedDatabase>,
    stored: HashMap<i32, String>,
}

impl Stream {
    fn open(lease: &RuntimeLease) -> Result<Self, String> {
        Ok(Self {
            db: Some(lease.open_database()?),
            stored: HashMap::new(),
        })
    }

    fn run(&mut self, requests: Vec<StreamRequest>) -> PipelineOutput {
        let mut budget = ResultBudget::default();
        let results = requests
            .into_iter()
            .map(|request| {
                if matches!(request, StreamRequest::Close) {
                    self.db.take();
                    return ok(json!({"type": "close"}));
                }
                let Some(db) = self.db.as_ref() else {
                    return err(wire_error("STREAM_CLOSED", "Stream is closed".into()));
                };
                match execute(db, &mut self.stored, request, &mut budget) {
                    Ok(response) => ok(response),
                    Err(error) => err(error),
                }
            })
            .collect();
        PipelineOutput {
            results,
            closed: self.db.is_none(),
        }
    }
}

struct StreamError(StatusCode, &'static str, String);
impl IntoResponse for StreamError {
    fn into_response(self) -> Response {
        failure(self.0, self.1, self.2)
    }
}

fn too_many_streams() -> StreamError {
    StreamError(
        StatusCode::SERVICE_UNAVAILABLE,
        "STREAM_LIMIT",
        "Too many SQL streams".into(),
    )
}

fn cant_open(error: String) -> StreamError {
    StreamError(StatusCode::SERVICE_UNAVAILABLE, "SQLITE_CANTOPEN", error)
}

fn new_baton() -> std::io::Result<String> {
    let mut bytes = [0; 24];
    std::fs::File::open("/dev/urandom")?.read_exact(&mut bytes)?;
    Ok(URL_SAFE_NO_PAD.encode(bytes))
}

fn stream_expired() -> StreamError {
    StreamError(
        StatusCode::BAD_REQUEST,
        "STREAM_EXPIRED",
        "Invalid or expired baton".into(),
    )
}

#[derive(Deserialize)]
struct Pipeline {
    baton: Option<String>,
    requests: Vec<StreamRequest>,
}

#[derive(Deserialize)]
struct Cursor {
    baton: Option<String>,
    batch: Batch,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum StreamRequest {
    Close,
    Execute {
        stmt: Stmt,
    },
    Batch {
        batch: Batch,
    },
    Sequence {
        sql: Option<String>,
        sql_id: Option<i32>,
    },
    Describe {
        sql: Option<String>,
        sql_id: Option<i32>,
    },
    StoreSql {
        sql_id: i32,
        sql: String,
    },
    CloseSql {
        sql_id: i32,
    },
    GetAutocommit,
}

#[derive(Deserialize)]
struct Stmt {
    sql: Option<String>,
    sql_id: Option<i32>,
    #[serde(default)]
    args: Vec<WireValue>,
    #[serde(default)]
    named_args: Vec<NamedArg>,
    want_rows: Option<bool>,
}

#[derive(Deserialize)]
struct NamedArg {
    name: String,
    value: WireValue,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum WireValue {
    Null,
    Integer { value: String },
    Float { value: f64 },
    Text { value: String },
    Blob { base64: String },
}

#[derive(Deserialize)]
struct Batch {
    steps: Vec<Step>,
}

#[derive(Deserialize)]
struct Step {
    condition: Option<Condition>,
    stmt: Stmt,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Condition {
    Ok { step: usize },
    Error { step: usize },
    Not { cond: Box<Condition> },
    And { conds: Vec<Condition> },
    Or { conds: Vec<Condition> },
    IsAutocommit,
}

impl Condition {
    fn matches(&self, db: &ManagedDatabase, previous: &[Option<Result<Value, Value>>]) -> bool {
        match self {
            Self::Ok { step } => previous
                .get(*step)
                .is_some_and(|r| matches!(r, Some(Ok(_)))),
            Self::Error { step } => previous
                .get(*step)
                .is_some_and(|r| matches!(r, Some(Err(_)))),
            Self::Not { cond } => !cond.matches(db, previous),
            Self::And { conds } => conds.iter().all(|c| c.matches(db, previous)),
            Self::Or { conds } => conds.iter().any(|c| c.matches(db, previous)),
            Self::IsAutocommit => db.is_autocommit(),
        }
    }
}

pub(super) async fn pipeline(State(service): State<Arc<Service>>, bytes: Bytes) -> Response {
    let input: Pipeline = match serde_json::from_slice(&bytes) {
        Ok(input) => input,
        Err(error) => return bad_request(error.to_string()),
    };
    let steps = input
        .requests
        .iter()
        .map(|request| match request {
            StreamRequest::Batch { batch } => batch.steps.len().max(1),
            _ => 1,
        })
        .sum::<usize>();
    if steps > MAX_STEPS {
        return bad_request("Request exceeds 1024 steps".into());
    }
    match service
        .sessions
        .execute(&service, input.baton, input.requests)
        .await
    {
        Ok((baton, results)) => {
            Json(json!({"baton": baton, "base_url": null, "results": results})).into_response()
        }
        Err(error) => error.into_response(),
    }
}

pub(super) async fn cursor(State(service): State<Arc<Service>>, bytes: Bytes) -> Response {
    let input: Cursor = match serde_json::from_slice(&bytes) {
        Ok(input) => input,
        Err(error) => return bad_request(error.to_string()),
    };
    if input.batch.steps.len() > MAX_STEPS {
        return bad_request("Request exceeds 1024 steps".into());
    }
    let (baton, mut results) = match service
        .sessions
        .execute(
            &service,
            input.baton,
            vec![StreamRequest::Batch { batch: input.batch }],
        )
        .await
    {
        Ok(output) => output,
        Err(error) => return error.into_response(),
    };
    let mut lines = String::new();
    line(&mut lines, json!({"baton": baton, "base_url": null}));
    let mut response = results.remove(0);
    if response["type"] == "error" {
        line(
            &mut lines,
            json!({"type": "error", "error": response["error"].take()}),
        );
    } else {
        let result = &mut response["response"]["result"];
        let Value::Array(steps) = result["step_results"].take() else {
            unreachable!()
        };
        let Value::Array(errors) = result["step_errors"].take() else {
            unreachable!()
        };
        for (step, (mut result, error)) in steps.into_iter().zip(errors).enumerate() {
            if !error.is_null() {
                line(
                    &mut lines,
                    json!({"type": "step_error", "step": step, "error": error}),
                );
            } else if !result.is_null() {
                line(
                    &mut lines,
                    json!({"type": "step_begin", "step": step, "cols": result["cols"].take()}),
                );
                let Value::Array(rows) = result["rows"].take() else {
                    unreachable!()
                };
                for row in rows {
                    line(&mut lines, json!({"type": "row", "row": row}));
                }
                line(
                    &mut lines,
                    json!({
                        "type": "step_end", "affected_row_count": result["affected_row_count"].take(),
                        "last_insert_rowid": result["last_insert_rowid"].take(),
                    "query_duration_ms": result["query_duration_ms"].take(),
                    }),
                );
            }
        }
    }
    ([(header::CONTENT_TYPE, "application/x-ndjson")], lines).into_response()
}

fn line(lines: &mut String, value: Value) {
    use std::fmt::Write;
    writeln!(lines, "{value}").unwrap();
}

fn bad_request(message: String) -> Response {
    failure(StatusCode::BAD_REQUEST, "INVALID_REQUEST", message)
}

fn wire_error(code: &str, message: String) -> Value {
    json!({"message": super::bounded_error(message), "code": code})
}

fn ok(response: Value) -> Value {
    json!({"type": "ok", "response": response})
}

fn err(error: Value) -> Value {
    json!({"type": "error", "error": error})
}

fn execute(
    db: &ManagedDatabase,
    stored: &mut HashMap<i32, String>,
    request: StreamRequest,
    budget: &mut ResultBudget,
) -> Result<Value, Value> {
    match request {
        StreamRequest::Close => unreachable!("worker handles stream close"),
        StreamRequest::Execute { stmt } => {
            let result = statement(db, stored, stmt, budget)?;
            Ok(json!({"type": "execute", "result": result}))
        }
        StreamRequest::Batch { batch } => {
            let mut previous = Vec::with_capacity(batch.steps.len());
            for step in batch.steps {
                let run = step
                    .condition
                    .is_none_or(|condition| condition.matches(db, &previous));
                previous.push(run.then(|| statement(db, stored, step.stmt, budget)));
            }
            let (results, errors): (Vec<_>, Vec<_>) = previous
                .into_iter()
                .map(|result| match result {
                    Some(Ok(result)) => (Some(result), None),
                    Some(Err(error)) => (None, Some(error)),
                    None => (None, None),
                })
                .unzip();
            Ok(json!({"type": "batch", "result": {"step_results": results, "step_errors": errors}}))
        }
        StreamRequest::Sequence { sql, sql_id } => {
            db.exec(resolve_sql(stored, &sql, sql_id)?)
                .map_err(|error| wire_error(db.http_error_code(), error))?;
            Ok(json!({"type": "sequence"}))
        }
        StreamRequest::Describe { sql, sql_id } => {
            let desc = db
                .http_describe(resolve_sql(stored, &sql, sql_id)?)
                .map_err(|error| wire_error(db.http_error_code(), error))?;
            budget
                .add_bytes(
                    desc.params.iter().flatten().map(String::len).sum::<usize>()
                        + desc
                            .cols
                            .iter()
                            .map(|c| c.name.len() + c.decltype.as_ref().map_or(0, String::len))
                            .sum::<usize>()
                        + 32 * (desc.params.len() + desc.cols.len()),
                )
                .map_err(|error| wire_error("RESPONSE_TOO_LARGE", error))?;
            Ok(json!({"type": "describe", "result": {
                "params": desc.params.into_iter().map(|name| json!({"name": name})).collect::<Vec<_>>(),
                "cols": desc.cols, "is_explain": desc.is_explain, "is_readonly": desc.is_readonly,
            }}))
        }
        StreamRequest::StoreSql { sql_id, sql } => {
            if stored.contains_key(&sql_id) {
                return Err(wire_error(
                    "SQL_ID_EXISTS",
                    "SQL id is already stored".into(),
                ));
            }
            if stored.len() >= 128
                || stored.values().map(String::len).sum::<usize>() + sql.len()
                    > super::MAX_REQUEST_BYTES
            {
                return Err(wire_error(
                    "SQL_STORE_LIMIT",
                    "Stored SQL limit exceeded".into(),
                ));
            }
            stored.insert(sql_id, sql);
            Ok(json!({"type": "store_sql"}))
        }
        StreamRequest::CloseSql { sql_id } => {
            if stored.remove(&sql_id).is_none() {
                return Err(wire_error("SQL_ID_NOT_FOUND", "Unknown SQL id".into()));
            }
            Ok(json!({"type": "close_sql"}))
        }
        StreamRequest::GetAutocommit => {
            Ok(json!({"type": "get_autocommit", "is_autocommit": db.is_autocommit()}))
        }
    }
}

fn resolve_sql<'a>(
    stored: &'a HashMap<i32, String>,
    sql: &'a Option<String>,
    sql_id: Option<i32>,
) -> Result<&'a str, Value> {
    match (sql, sql_id) {
        (Some(sql), None) => Ok(sql),
        (None, Some(id)) => stored
            .get(&id)
            .map(String::as_str)
            .ok_or_else(|| wire_error("SQL_ID_NOT_FOUND", "Unknown SQL id".into())),
        _ => Err(wire_error(
            "INVALID_REQUEST",
            "Expected exactly one of sql or sql_id".into(),
        )),
    }
}

fn statement(
    db: &ManagedDatabase,
    stored: &HashMap<i32, String>,
    stmt: Stmt,
    budget: &mut ResultBudget,
) -> Result<Value, Value> {
    let sql = resolve_sql(stored, &stmt.sql, stmt.sql_id)?;
    let args = stmt
        .args
        .into_iter()
        .map(decode)
        .collect::<Result<Vec<_>, _>>()?;
    let named = stmt
        .named_args
        .into_iter()
        .map(|arg| Ok((arg.name, decode(arg.value)?)))
        .collect::<Result<Vec<_>, Value>>()?;
    db.http_statement(sql, &args, &named, stmt.want_rows.unwrap_or(true), budget)
        .map(format)
        .map_err(|(code, error)| wire_error(code, error))
}

fn decode(value: WireValue) -> Result<SqlValue, Value> {
    match value {
        WireValue::Null => Ok(SqlValue::Null),
        WireValue::Integer { value } => value
            .parse::<i64>()
            .map(SqlValue::Integer)
            .map_err(|_| wire_error("INVALID_ARGUMENT", "Invalid 64-bit integer".into())),
        WireValue::Float { value } => Ok(SqlValue::Real(value)),
        WireValue::Text { value } => Ok(SqlValue::Text(value)),
        WireValue::Blob { base64 } => STANDARD
            .decode(&base64)
            .or_else(|_| STANDARD_NO_PAD.decode(&base64))
            .map(SqlValue::Blob)
            .map_err(|_| wire_error("INVALID_ARGUMENT", "Invalid Base64 BLOB".into())),
    }
}

fn encode(value: SqlValue) -> Value {
    match value {
        SqlValue::Null => json!({"type": "null"}),
        SqlValue::Integer(value) => json!({"type": "integer", "value": value.to_string()}),
        SqlValue::Real(value) => json!({"type": "float", "value": value}),
        SqlValue::Text(value) => json!({"type": "text", "value": value}),
        SqlValue::Blob(value) => json!({"type": "blob", "base64": STANDARD_NO_PAD.encode(value)}),
    }
}

fn format(result: QueryResult) -> Value {
    let rows: Vec<Vec<_>> = result
        .rows
        .into_iter()
        .map(|row| row.into_iter().map(encode).collect())
        .collect();
    json!({
        "cols": result.cols,
        "rows": rows,
        "affected_row_count": result.changed_rows,
        "last_insert_rowid": result.last_insert_rowid.map(|id| id.to_string()),
        "query_duration_ms": result.duration_ms,
    })
}
