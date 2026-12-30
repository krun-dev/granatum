//! Borrow JSON fragments from the bounded body. Decode one array element at
//! a time so neither scalar parameters nor BLOB bytes build a JSON DOM.
use super::{SqlStatement, SqlValue};
use serde::de::{Error, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer};
use serde_json::value::RawValue;

const MAX_PARAMS: usize = 65_536;

#[derive(Deserialize)]
struct Input<'a> {
    #[serde(borrow)]
    batch: Option<&'a RawValue>,
    sql: Option<String>,
    #[serde(borrow)]
    params: Option<&'a RawValue>,
}

pub(super) fn parse(bytes: &[u8]) -> Result<Vec<SqlStatement>, String> {
    let input: Input = serde_json::from_slice(bytes).map_err(|e| e.to_string())?;
    let mut remaining = MAX_PARAMS;
    let mut statements = Vec::new();
    if let Some(batch) = input.batch {
        each(batch, |item| {
            if statements.len() == 1024 {
                return Err("request requires 1..1024 statements".into());
            }
            let item = serde_json::from_str(item.get()).map_err(|e| e.to_string())?;
            statements.push(statement(item, &mut remaining)?);
            Ok(())
        })?;
    } else {
        statements.push(statement(input, &mut remaining)?);
    }
    if statements.is_empty() {
        return Err("request requires 1..1024 statements".into());
    }
    Ok(statements)
}

fn statement(input: Input<'_>, remaining: &mut usize) -> Result<SqlStatement, String> {
    let sql = input.sql.ok_or("missing SQL statement")?;
    let mut params = Vec::new();
    if let Some(raw) = input.params {
        each(raw, |value| {
            *remaining = remaining
                .checked_sub(1)
                .ok_or("request exceeds 65536 SQL parameters")?;
            params.push(param(value.get())?);
            Ok(())
        })?;
    }
    Ok(SqlStatement { sql, params })
}

fn each(raw: &RawValue, visit: impl FnMut(&RawValue) -> Result<(), String>) -> Result<(), String> {
    struct Array<F>(F);
    impl<'de, F: FnMut(&RawValue) -> Result<(), String>> Visitor<'de> for Array<F> {
        type Value = ();
        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("a JSON array")
        }
        fn visit_seq<A: SeqAccess<'de>>(mut self, mut seq: A) -> Result<(), A::Error> {
            while let Some(item) = seq.next_element::<&RawValue>()? {
                (self.0)(item).map_err(A::Error::custom)?;
            }
            Ok(())
        }
    }
    serde_json::Deserializer::from_str(raw.get())
        .deserialize_seq(Array(visit))
        .map_err(|e| e.to_string())
}

fn param(raw: &str) -> Result<SqlValue, String> {
    use serde_json::Value;
    match raw.as_bytes()[0] {
        b'[' => {
            return serde_json::from_str::<Vec<u8>>(raw)
                .map(SqlValue::Blob)
                .map_err(|_| "invalid D1 BLOB byte".into())
        }
        b'{' => return Err("invalid D1 SQL parameter".into()),
        _ => {}
    }
    match serde_json::from_str(raw).map_err(|e| e.to_string())? {
        Value::Null => Ok(SqlValue::Null),
        Value::Bool(value) => Ok(SqlValue::Integer(i64::from(value))),
        Value::Number(n) if n.is_i64() => Ok(SqlValue::Integer(n.as_i64().unwrap())),
        Value::Number(n) if n.is_f64() => Ok(SqlValue::Real(n.as_f64().unwrap())),
        Value::String(value) => Ok(SqlValue::Text(value)),
        _ => Err("invalid D1 SQL parameter".into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bounded_arrays_preserve_d1_types_and_limit_the_whole_batch() {
        let parsed = parse(br#"{"sql":"s","params":[true,null,1,-1,1.0,"x",[0,255],[]]}"#).unwrap();
        assert_eq!(
            parsed[0].params,
            vec![
                SqlValue::Integer(1),
                SqlValue::Null,
                SqlValue::Integer(1),
                SqlValue::Integer(-1),
                SqlValue::Real(1.0),
                SqlValue::Text("x".into()),
                SqlValue::Blob(vec![0, 255]),
                SqlValue::Blob(vec![])
            ]
        );
        for invalid in ["[256]", "[-1]", "[null]", "{}", "9223372036854775808"] {
            let body = format!(r#"{{"sql":"s","params":[{invalid}]}}"#);
            assert!(parse(body.as_bytes()).is_err());
        }
        let half = serde_json::json!({"sql":"s", "params":vec![0; MAX_PARAMS / 2]});
        let batch = serde_json::json!({"batch":[half,half]});
        assert!(parse(batch.to_string().as_bytes()).is_ok());
        let batch = serde_json::json!({"batch":[half,half,{"sql":"s","params":[0]}]});
        assert!(parse(batch.to_string().as_bytes())
            .unwrap_err()
            .contains("65536"));
    }
}
