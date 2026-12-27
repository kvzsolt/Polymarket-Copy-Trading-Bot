//! Strict wire-level JSON & scalar validation.

use std::collections::HashSet;
use std::hash::Hash;

use num_bigint::BigInt;
use num_traits::Signed;
use rust_decimal::Decimal;
use serde_json::{Map, Value};

use crate::adapters::strict_json::parse_json_no_duplicate_keys;
use crate::error::BotError;
use crate::math::units::ExactDecimal;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Page<T> {
    pub items: Vec<T>,
    pub next_cursor: Option<String>,
}

/// Bounds paginated scans (`1..=20` pages) and rejects repeated item identities or repeated cursors.
pub struct PageGuard<I> {
    max_pages: usize,
    pages_seen: usize,
    cursors: HashSet<String>,
    identities: HashSet<I>,
}

impl<I: Eq + Hash> PageGuard<I> {
    pub fn new(max_pages: usize) -> Result<Self, BotError> {
        if !(1..=20).contains(&max_pages) {
            return Err(api_err("input"));
        }
        Ok(Self {
            max_pages,
            pages_seen: 0,
            cursors: HashSet::new(),
            identities: HashSet::new(),
        })
    }

    pub fn observe(
        &mut self,
        item_ids: impl IntoIterator<Item = I>,
        next_cursor: Option<&str>,
    ) -> Result<(), BotError> {
        self.pages_seen += 1;
        if self.pages_seen > self.max_pages {
            return Err(api_err("page_limit"));
        }
        for id in item_ids {
            if !self.identities.insert(id) {
                return Err(api_err("duplicate"));
            }
        }
        if let Some(cur) = next_cursor
            && !self.cursors.insert(cur.to_owned())
        {
            return Err(api_err("cursor"));
        }
        Ok(())
    }
}

#[inline]
pub fn api_err(code: &str) -> BotError {
    BotError::PolymarketApi {
        code: code.to_owned(),
        status: None,
        ambiguous: code == "ambiguous",
    }
}

pub struct Wire;

impl Wire {
    pub fn decode(raw: &[u8], max_bytes: usize) -> Result<Value, BotError> {
        parse_json_no_duplicate_keys(raw, max_bytes)
    }

    pub fn mapping(val: Option<&Value>) -> Result<&Map<String, Value>, BotError> {
        val.and_then(Value::as_object)
            .ok_or_else(|| api_err("schema"))
    }

    pub fn array(val: Option<&Value>, max_len: usize) -> Result<&Vec<Value>, BotError> {
        let arr = val
            .and_then(Value::as_array)
            .ok_or_else(|| api_err("schema"))?;
        if arr.len() > max_len {
            return Err(api_err("schema"));
        }
        Ok(arr)
    }

    pub fn text(
        val: Option<&Value>,
        max_len: usize,
        allow_empty: bool,
    ) -> Result<String, BotError> {
        let s = val
            .and_then(Value::as_str)
            .ok_or_else(|| api_err("schema"))?;
        if s.len() > max_len
            || (!allow_empty && s.is_empty())
            || s.bytes().any(|b| b < 32 || b == 127)
        {
            return Err(api_err("schema"));
        }
        Ok(s.to_owned())
    }

    pub fn header(raw: &str, max_len: usize) -> Result<String, BotError> {
        if raw.is_empty()
            || raw.len() > max_len
            || !raw.is_ascii()
            || raw.bytes().any(|b| b <= 32 || b == 127)
        {
            return Err(api_err("schema"));
        }
        Ok(raw.to_owned())
    }

    pub fn boolean(val: Option<&Value>) -> Result<bool, BotError> {
        val.and_then(Value::as_bool)
            .ok_or_else(|| api_err("schema"))
    }

    pub fn integer_u64(val: Option<&Value>, max: u64) -> Result<u64, BotError> {
        let num = val
            .and_then(Value::as_u64)
            .ok_or_else(|| api_err("schema"))?;
        if num > max {
            return Err(api_err("schema"));
        }
        Ok(num)
    }

    /// Validate canonical `uint256` decimal string (`0 | [1-9][0-9]*`, `< 2^256`).
    pub fn uint_str(val: Option<&Value>) -> Result<String, BotError> {
        let s = match val {
            Some(Value::String(s)) => s.clone(),
            Some(Value::Number(n)) => n.to_string(),
            _ => return Err(api_err("schema")),
        };
        if s.is_empty() || s.len() > 78 {
            return Err(api_err("schema"));
        }
        if s != "0" && (s.starts_with('0') || !s.bytes().all(|b| b.is_ascii_digit())) {
            return Err(api_err("schema"));
        }
        let parsed = BigInt::parse_bytes(s.as_bytes(), 10).ok_or_else(|| api_err("schema"))?;
        let limit = BigInt::from(1u8) << 256;
        if parsed.is_negative() || parsed >= limit {
            return Err(api_err("schema"));
        }
        Ok(s)
    }

    pub fn hex_sized(val: Option<&Value>, byte_size: usize) -> Result<String, BotError> {
        let expected_len = byte_size * 2 + 2;
        let s = Self::text(val, expected_len, false)?;
        let rest = s.strip_prefix("0x").ok_or_else(|| api_err("schema"))?;
        if rest.len() != byte_size * 2 || !rest.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(api_err("schema"));
        }
        Ok(s)
    }

    pub fn decimal(val: Option<&Value>, signed: bool) -> Result<Decimal, BotError> {
        let raw_s = match val {
            Some(Value::String(s)) => s.clone(),
            Some(Value::Number(n)) => n.to_string(),
            _ => return Err(api_err("schema")),
        };
        if raw_s.is_empty() || raw_s.len() > 160 {
            return Err(api_err("schema"));
        }
        let ex = ExactDecimal::parse_str(&raw_s).map_err(|_| api_err("schema"))?;
        if !signed && ex.is_negative() {
            return Err(api_err("schema"));
        }
        ex.to_decimal().map_err(|_| api_err("schema"))
    }

    pub fn price(val: Option<&Value>) -> Result<Decimal, BotError> {
        let d = Self::decimal(val, false)?;
        if d > Decimal::ONE {
            return Err(api_err("schema"));
        }
        Ok(d)
    }

    pub fn choice<'a>(val: Option<&Value>, allowed: &[&'a str]) -> Result<&'a str, BotError> {
        let s = val
            .and_then(Value::as_str)
            .ok_or_else(|| api_err("schema"))?;
        for candidate in allowed {
            if s == *candidate {
                return Ok(*candidate);
            }
        }
        Err(api_err("schema"))
    }

    pub fn cursor(val: Option<&Value>) -> Result<Option<String>, BotError> {
        match val {
            None | Some(Value::Null) => Ok(None),
            Some(other) => {
                let s = Self::text(Some(other), 4096, true)?;
                if s.is_empty() { Ok(None) } else { Ok(Some(s)) }
            }
        }
    }
}
