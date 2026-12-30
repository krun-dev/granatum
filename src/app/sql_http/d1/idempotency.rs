//! Optional D1 extension. Only the receipt survives a retry, never result rows.
use super::*;
use crate::model::request::{
    request_digest, RequestOutcome, RequestReceipt, RequestToken, SqlRequest,
};

pub(super) fn prepare(
    headers: &HeaderMap,
    statements: Vec<SqlStatement>,
    status_only: bool,
) -> Result<(Vec<SqlStatement>, Option<RequestToken>), String> {
    let mut values = headers.get_all("idempotency-key").iter();
    let Some(value) = values.next() else {
        if status_only {
            return Err("request-status requires Idempotency-Key".into());
        }
        return Ok((statements, None));
    };
    if values.next().is_some() || value.as_bytes().len() != 32 {
        return Err("expected one 32-digit hexadecimal Idempotency-Key".into());
    }
    let request = SqlRequest {
        key: value
            .to_str()
            .map_err(|_| "invalid Idempotency-Key")?
            .to_owned(),
        statements,
    };
    let mut token = request.token()?;
    // D1 supports multiple statements per SQL string and enables foreign keys.
    // Keep its receipts distinct from the typed SQL API, across query/raw/status.
    let mut bytes = b"granatum-d1-request-v1\0".to_vec();
    bytes.extend_from_slice(&token.digest);
    token.digest = request_digest(&bytes);
    Ok((request.statements, Some(token)))
}

#[derive(serde::Serialize)]
pub(super) struct Receipt {
    state: &'static str,
    commit_lsn: u64,
    had_wal: bool,
    replayed: bool,
}

fn receipt(r: &RequestReceipt, replayed: bool) -> Receipt {
    Receipt {
        state: if r.error.is_some() {
            "rejected"
        } else {
            "completed"
        },
        commit_lsn: r.commit_lsn,
        had_wal: r.had_wal,
        replayed,
    }
}

fn request_error(error: String) -> (StatusCode, String) {
    let reason = error
        .strip_prefix("Keeper rejected commit: ")
        .unwrap_or(&error);
    let status = match reason {
        "IdempotencyConflict" => StatusCode::CONFLICT,
        "IdempotencyExpired" => StatusCode::GONE,
        "IdempotencyClockSkew" => StatusCode::BAD_REQUEST,
        "IdempotencyCapacityExceeded" => StatusCode::TOO_MANY_REQUESTS,
        _ => return (
            StatusCode::SERVICE_UNAVAILABLE,
            "Outcome unknown. Check request-status or retry with the same Idempotency-Key and body"
                .into(),
        ),
    };
    (status, reason.to_owned())
}

pub(super) fn status(
    known: Result<Option<RequestReceipt>, String>,
) -> Result<Response, (StatusCode, String)> {
    Ok(match known.map_err(request_error)? {
        Some(r) => Json(json!({"receipt": receipt(&r, false), "error": r.error})).into_response(),
        // Absence is not proof of rollback: another attempt can still commit.
        None => (
            StatusCode::ACCEPTED,
            Json(json!({"receipt": {"state": "unknown"}})),
        )
            .into_response(),
    })
}

pub(super) fn execute(
    lease: &RuntimeLease,
    token: RequestToken,
    inputs: &[SqlStatement],
    operation: Operation,
) -> Result<RequestOutcome<QueryResult>, (StatusCode, String)> {
    let db = lease.take_d1().map_err(unavailable)?;
    let (outcome, park) = db
        .execute_d1_once(token, inputs, operation == Operation::Query)
        .map_err(request_error)?;
    if park {
        lease.park_d1(db);
    }
    Ok(outcome)
}

pub(super) fn response(
    outcome: RequestOutcome<QueryResult>,
    operation: Operation,
) -> Result<Response, (StatusCode, String)> {
    let summary = receipt(&outcome.receipt, outcome.replayed);
    if let Some(error) = outcome.receipt.error {
        return Ok((
            StatusCode::BAD_REQUEST,
            Json(json!({
                "success": false, "errors": [{"code": 7500, "message": error}],
                "messages": [], "result": null, "receipt": summary,
            })),
        )
            .into_response());
    }
    success(&outcome.results, operation == Operation::Raw, Some(summary))
}
