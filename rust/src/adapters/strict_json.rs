//! Deterministic RFC 8785 JCS serializer (integer/string/bool/null/array/object subset,
//! rejecting floating-point values) and strict duplicate-key-rejecting JSON parser.

use std::collections::BTreeMap;
use std::fmt;

use serde::de::{DeserializeSeed, MapAccess, SeqAccess, Visitor};
use serde_json::{Map, Value};

use crate::error::BotError;

/// Parse UTF-8 JSON up to `max_bytes`, rejecting duplicate object keys at every nesting depth
/// and rejecting non-UTF-8 or oversized inputs.
pub fn parse_json_no_duplicate_keys(raw: &[u8], max_bytes: usize) -> Result<Value, BotError> {
    if raw.len() > max_bytes {
        return Err(BotError::PolymarketApi {
            code: "size".to_owned(),
            status: None,
            ambiguous: false,
        });
    }
    let text = std::str::from_utf8(raw).map_err(|_| BotError::PolymarketApi {
        code: "schema".to_owned(),
        status: None,
        ambiguous: false,
    })?;
    let mut de = serde_json::Deserializer::from_str(text);
    let val = StrictJsonSeed { depth: 0 }
        .deserialize(&mut de)
        .map_err(|_| BotError::PolymarketApi {
            code: "schema".to_owned(),
            status: None,
            ambiguous: false,
        })?;
    de.end().map_err(|_| BotError::PolymarketApi {
        code: "schema".to_owned(),
        status: None,
        ambiguous: false,
    })?;
    Ok(val)
}

const MAX_JSON_DEPTH: usize = 32;

struct StrictJsonSeed {
    depth: usize,
}

impl<'de> DeserializeSeed<'de> for StrictJsonSeed {
    type Value = Value;

    fn deserialize<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        if self.depth > MAX_JSON_DEPTH {
            return Err(serde::de::Error::custom("json depth exceeded"));
        }
        deserializer.deserialize_any(StrictJsonVisitor { depth: self.depth })
    }
}

struct StrictJsonVisitor {
    depth: usize,
}

impl<'de> Visitor<'de> for StrictJsonVisitor {
    type Value = Value;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("strict JSON value without duplicate object keys")
    }

    fn visit_bool<E>(self, v: bool) -> Result<Self::Value, E> {
        Ok(Value::Bool(v))
    }

    fn visit_i64<E>(self, v: i64) -> Result<Self::Value, E> {
        Ok(Value::Number(v.into()))
    }

    fn visit_u64<E>(self, v: u64) -> Result<Self::Value, E> {
        Ok(Value::Number(v.into()))
    }

    fn visit_f64<E: serde::de::Error>(self, v: f64) -> Result<Self::Value, E> {
        serde_json::Number::from_f64(v)
            .map(Value::Number)
            .ok_or_else(|| E::custom("non-finite JSON number"))
    }

    fn visit_str<E>(self, v: &str) -> Result<Self::Value, E> {
        Ok(Value::String(v.to_owned()))
    }

    fn visit_string<E>(self, v: String) -> Result<Self::Value, E> {
        Ok(Value::String(v))
    }

    fn visit_unit<E>(self) -> Result<Self::Value, E> {
        Ok(Value::Null)
    }

    fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
    where
        A: SeqAccess<'de>,
    {
        let mut items = Vec::new();
        while let Some(elem) = seq.next_element_seed(StrictJsonSeed {
            depth: self.depth + 1,
        })? {
            if items.len() >= 10_000 {
                return Err(serde::de::Error::custom("json array too large"));
            }
            items.push(elem);
        }
        Ok(Value::Array(items))
    }

    fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
    where
        A: MapAccess<'de>,
    {
        let mut out = Map::new();
        while let Some(key) = map.next_key::<String>()? {
            if out.len() >= 10_000 {
                return Err(serde::de::Error::custom("json object too large"));
            }
            if out.contains_key(&key) {
                return Err(serde::de::Error::custom("duplicate_json_key"));
            }
            // Note: with `serde_json/arbitrary_precision`, serde_json represents arbitrary numbers
            // internally via a single-key `$serde_json::private::Number` map when deserializing `Value`.
            if key == "$serde_json::private::Number" {
                let raw_num: String = map.next_value()?;
                let num: serde_json::Number = raw_num
                    .parse()
                    .map_err(|_| serde::de::Error::custom("invalid number"))?;
                return Ok(Value::Number(num));
            }
            let val = map.next_value_seed(StrictJsonSeed {
                depth: self.depth + 1,
            })?;
            out.insert(key, val);
        }
        Ok(Value::Object(out))
    }
}

/// Serialize `value` into compact sorted-key canonical JSON matching Python
/// `json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)`,
/// rejecting non-integer floating-point numbers.
pub fn canonicalize_jcs_no_floats(value: &Value) -> Result<String, BotError> {
    let mut out = String::new();
    write_canonical(value, &mut out, true)?;
    Ok(out)
}

/// Serialize `value` into compact sorted-key canonical JSON.
pub fn canonicalize_sorted_json(value: &Value) -> Result<String, BotError> {
    let mut out = String::new();
    write_canonical(value, &mut out, false)?;
    Ok(out)
}

fn write_canonical(value: &Value, out: &mut String, reject_floats: bool) -> Result<(), BotError> {
    match value {
        Value::Null => out.push_str("null"),
        Value::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        Value::Number(n) => {
            let s = n.to_string();
            if reject_floats && (s.contains('.') || s.contains('e') || s.contains('E')) {
                return Err(BotError::Signer(
                    "floating_point_forbidden_in_canonical_json".to_owned(),
                ));
            }
            out.push_str(&s);
        }
        Value::String(s) => {
            let escaped = serde_json::to_string(s)
                .map_err(|_| BotError::Signer("json_string_escape_failed".to_owned()))?;
            out.push_str(&escaped);
        }
        Value::Array(items) => {
            out.push('[');
            for (idx, item) in items.iter().enumerate() {
                if idx > 0 {
                    out.push(',');
                }
                write_canonical(item, out, reject_floats)?;
            }
            out.push(']');
        }
        Value::Object(map) => {
            let sorted: BTreeMap<&str, &Value> = map.iter().map(|(k, v)| (k.as_str(), v)).collect();
            out.push('{');
            for (idx, (k, v)) in sorted.into_iter().enumerate() {
                if idx > 0 {
                    out.push(',');
                }
                let escaped_key = serde_json::to_string(k)
                    .map_err(|_| BotError::Signer("json_key_escape_failed".to_owned()))?;
                out.push_str(&escaped_key);
                out.push(':');
                write_canonical(v, out, reject_floats)?;
            }
            out.push('}');
        }
    }
    Ok(())
}
