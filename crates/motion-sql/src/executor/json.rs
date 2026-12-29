//! PostgreSQL JSON operators over MotionDB's text-backed JSON values.

use serde_json::Value as Json;

use super::{EvalError, Value};

fn parse(value: &Value) -> Result<Json, EvalError> {
    let Value::String(text) = value else {
        return Err(EvalError::InvalidArgument(
            "expected a JSON document".into(),
        ));
    };
    serde_json::from_str(text)
        .map_err(|err| EvalError::InvalidArgument(format!("invalid JSON: {err}")))
}

// An array can contain a scalar directly only at the top level. Nested
// comparisons must preserve the structure of the right-hand document.
fn contains(document: &Json, pattern: &Json, root: bool) -> bool {
    match (document, pattern) {
        (Json::Object(obj), Json::Object(fields)) => fields.iter().all(|(key, expected)| {
            obj.get(key)
                .is_some_and(|actual| contains(actual, expected, false))
        }),
        (Json::Array(items), Json::Array(required)) => required
            .iter()
            .all(|expected| items.iter().any(|item| contains(item, expected, false))),
        (Json::Array(items), scalar) if root && !scalar.is_object() => {
            items.iter().any(|item| contains(item, scalar, false))
        }
        (Json::Number(a), Json::Number(b)) if a.is_f64() != b.is_f64() => {
            let (float, int) = if a.is_f64() { (a, b) } else { (b, a) };
            let n = float.as_f64().unwrap();
            n.fract() == 0.0
                && Some(n as i128)
                    == int
                        .as_i64()
                        .map(i128::from)
                        .or_else(|| int.as_u64().map(i128::from))
        }
        _ => document == pattern,
    }
}

pub(super) fn evaluate(op: &str, args: &[Value]) -> Result<Value, EvalError> {
    let [source, key] = args else {
        return Err(EvalError::InvalidArgument(format!(
            "{op} expects two arguments"
        )));
    };
    if source.is_null() || key.is_null() {
        return Ok(Value::Null);
    }
    let document = parse(source)?;
    if op == "json_contains" {
        return Ok(Value::Boolean(contains(&document, &parse(key)?, true)));
    }
    let found = match key {
        Value::String(name) => document.get(name),
        Value::TinyInt(_) | Value::SmallInt(_) | Value::Int(_) | Value::BigInt(_) => {
            let index = key.to_i64().ok_or(EvalError::TypeMismatch)?;
            document.as_array().and_then(|items| {
                let offset = if index < 0 {
                    items.len().checked_sub(index.unsigned_abs() as usize)?
                } else {
                    index as usize
                };
                items.get(offset)
            })
        }
        _ => {
            return Err(EvalError::InvalidArgument(
                "expected a JSON key or integer index".into(),
            ))
        }
    };
    Ok(match found {
        None => Value::Null,
        Some(Json::Null) if op == "json_get_text" => Value::Null,
        Some(Json::String(text)) if op == "json_get_text" => Value::String(text.clone()),
        Some(json) => Value::String(json.to_string()),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_json_containment() {
        for (source, pattern, expected) in [
            (r#"{"x":[{"a":1,"b":2}]}"#, r#"{"x":[{"a":1}]}"#, true),
            (r#"{"a":[1]}"#, r#"{"a":1}"#, false),
            ("[1,2,3]", "[3,1,1]", true),
            ("[1,2,3]", "2", true),
            ("[[1,2]]", "[1]", false),
            ("[1,2]", "[3]", false),
            ("1", "1.0", true),
            ("null", "null", true),
            ("{}", r#"{"x":null}"#, false),
        ] {
            let args = [Value::string(source), Value::string(pattern)];
            assert_eq!(
                evaluate("json_contains", &args).unwrap(),
                Value::Boolean(expected),
                "{source} @> {pattern}"
            );
        }
    }

    #[test]
    fn test_json_missing_indices_and_invalid_documents() {
        for key in [Value::Int(1), Value::BigInt(i64::MIN), Value::string("0")] {
            assert_eq!(
                evaluate("json_get", &[Value::string("[1]"), key]).unwrap(),
                Value::Null
            );
        }
        assert!(evaluate("json_get", &[Value::string("{"), Value::string("x")]).is_err());
        assert!(evaluate("json_contains", &[Value::string("{}"), Value::string("?")]).is_err());
    }
}
