use bytes::Bytes;
use chrono::{DateTime, NaiveDateTime, TimeZone, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

// Standard PostgreSQL built-in Type OIDs
pub const OID_BOOL: u32 = 16;
pub const OID_BYTEA: u32 = 17;
pub const OID_INT8: u32 = 20;
pub const OID_INT2: u32 = 21;
pub const OID_INT4: u32 = 23;
pub const OID_TEXT: u32 = 25;
pub const OID_JSON: u32 = 114;
pub const OID_FLOAT4: u32 = 700;
pub const OID_FLOAT8: u32 = 701;
pub const OID_BPCHAR: u32 = 1042;
pub const OID_VARCHAR: u32 = 1043;
pub const OID_TIMESTAMP: u32 = 1114;
pub const OID_TIMESTAMPTZ: u32 = 1184;
pub const OID_UUID: u32 = 2950;
pub const OID_JSONB: u32 = 3802;

/// PostgreSQL binary epoch is 2000-01-01T00:00:00Z (946,684,800 seconds after Unix epoch).
const PG_EPOCH_UNIX_MICROS: i64 = 946_684_800_000_000;

/// Decoded parameter or DataRow column value extracted off-hot-path from PGv3 wire bytes.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", content = "value")]
pub enum DecodedValue {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    Text(String),
    Uuid(String),
    Timestamp(String),
    Json(serde_json::Value),
    BytesHex(String),
}

impl DecodedValue {
    /// Formats the value as a safe SQL literal for diagnostic query reconstruction on `ErrorResponse`.
    pub fn to_sql_literal(&self) -> String {
        match self {
            DecodedValue::Null => "NULL".to_string(),
            DecodedValue::Bool(b) => if *b { "TRUE" } else { "FALSE" }.to_string(),
            DecodedValue::Int(i) => i.to_string(),
            DecodedValue::Float(f) => f.to_string(),
            DecodedValue::Text(s) => format!("'{}'", s.replace('\'', "''")),
            DecodedValue::Uuid(u) => format!("'{}'::uuid", u),
            DecodedValue::Timestamp(ts) => format!("'{}'::timestamptz", ts),
            DecodedValue::Json(v) => format!("'{}'::jsonb", v.to_string().replace('\'', "''")),
            DecodedValue::BytesHex(h) => format!("'\\x{}'::bytea", h),
        }
    }

    /// Returns a scalar string representation suitable for Causal Value & Foreign-Key Fingerprinting.
    pub fn as_scalar_string(&self) -> Option<String> {
        match self {
            DecodedValue::Null => None,
            DecodedValue::Bool(b) => Some(b.to_string()),
            DecodedValue::Int(i) => Some(i.to_string()),
            DecodedValue::Float(f) => Some(f.to_string()),
            DecodedValue::Text(s) => Some(s.clone()),
            DecodedValue::Uuid(u) => Some(u.clone()),
            DecodedValue::Timestamp(ts) => Some(ts.clone()),
            DecodedValue::Json(_) | DecodedValue::BytesHex(_) => None,
        }
    }
}

/// Resolves the format code (`0` = text, `1` = binary) for parameter `idx` according to PGv3 `Bind` rules:
/// - If `param_formats` is empty, all parameters use text (`0`).
/// - If `param_formats.len() == 1`, that single format code applies to **all** parameters.
/// - Otherwise `param_formats[idx]` applies to parameter `idx`.
#[inline]
pub fn resolve_format_code(param_formats: &[i16], idx: usize) -> i16 {
    match param_formats.len() {
        0 => 0,
        1 => param_formats[0],
        _ => param_formats.get(idx).copied().unwrap_or(0),
    }
}

/// Decodes a full parameter vector from a `Bind` message given its format codes and optional parameter OIDs.
pub fn decode_bind_params(
    param_formats: &[i16],
    raw_params: &[Option<Bytes>],
    param_oids: &[u32],
) -> Vec<DecodedValue> {
    raw_params
        .iter()
        .enumerate()
        .map(|(idx, opt_bytes)| {
            let fmt = resolve_format_code(param_formats, idx);
            let oid = param_oids.get(idx).copied().unwrap_or(0);
            match opt_bytes {
                None => DecodedValue::Null,
                Some(bytes) => decode_wire_value(bytes, fmt, oid),
            }
        })
        .collect()
}

/// Decodes a single parameter or `DataRow` column cell from wire bytes.
pub fn decode_wire_value(bytes: &[u8], format_code: i16, type_oid: u32) -> DecodedValue {
    if format_code == 0 {
        // Text format
        if let Ok(s) = std::str::from_utf8(bytes) {
            return decode_text_value(s, type_oid);
        }
        return DecodedValue::BytesHex(to_hex(bytes));
    }

    // Binary format (`format_code == 1`)
    match type_oid {
        OID_BOOL if bytes.len() == 1 => DecodedValue::Bool(bytes[0] != 0),
        OID_INT2 if bytes.len() == 2 => {
            let v = i16::from_be_bytes([bytes[0], bytes[1]]) as i64;
            DecodedValue::Int(v)
        }
        OID_INT4 if bytes.len() == 4 => {
            let v = i32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]) as i64;
            DecodedValue::Int(v)
        }
        OID_INT8 if bytes.len() == 8 => {
            let v = i64::from_be_bytes([
                bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
            ]);
            DecodedValue::Int(v)
        }
        OID_FLOAT4 if bytes.len() == 4 => {
            let v = f32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]) as f64;
            DecodedValue::Float(v)
        }
        OID_FLOAT8 if bytes.len() == 8 => {
            let v = f64::from_be_bytes([
                bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
            ]);
            DecodedValue::Float(v)
        }
        OID_UUID if bytes.len() == 16 => {
            if let Ok(u) = Uuid::from_slice(bytes) {
                DecodedValue::Uuid(u.to_string())
            } else {
                DecodedValue::BytesHex(to_hex(bytes))
            }
        }
        OID_TIMESTAMP | OID_TIMESTAMPTZ if bytes.len() == 8 => {
            let pg_micros = i64::from_be_bytes([
                bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
            ]);
            let unix_micros = PG_EPOCH_UNIX_MICROS.saturating_add(pg_micros);
            let secs = unix_micros.div_euclid(1_000_000);
            let nsecs = (unix_micros.rem_euclid(1_000_000) * 1000) as u32;
            if let Some(dt) = DateTime::from_timestamp(secs, nsecs) {
                DecodedValue::Timestamp(dt.to_rfc3339())
            } else {
                DecodedValue::Int(pg_micros)
            }
        }
        OID_JSONB if !bytes.is_empty() => {
            // PostgreSQL JSONB binary format starts with a 1-byte version header (1) followed by UTF-8 JSON
            let json_slice = if bytes[0] == 1 { &bytes[1..] } else { bytes };
            if let Ok(val) = serde_json::from_slice::<serde_json::Value>(json_slice) {
                DecodedValue::Json(val)
            } else if let Ok(s) = std::str::from_utf8(json_slice) {
                DecodedValue::Text(s.to_string())
            } else {
                DecodedValue::BytesHex(to_hex(bytes))
            }
        }
        OID_JSON => {
            if let Ok(val) = serde_json::from_slice::<serde_json::Value>(bytes) {
                DecodedValue::Json(val)
            } else if let Ok(s) = std::str::from_utf8(bytes) {
                DecodedValue::Text(s.to_string())
            } else {
                DecodedValue::BytesHex(to_hex(bytes))
            }
        }
        OID_TEXT | OID_VARCHAR | OID_BPCHAR => {
            if let Ok(s) = std::str::from_utf8(bytes) {
                DecodedValue::Text(s.to_string())
            } else {
                DecodedValue::BytesHex(to_hex(bytes))
            }
        }
        _ => {
            // Heuristic binary fallback when OID == 0 (unspecified in Parse)
            if bytes.len() == 16 && bytes.iter().any(|&b| !b.is_ascii_graphic()) {
                if let Ok(u) = Uuid::from_slice(bytes) {
                    return DecodedValue::Uuid(u.to_string());
                }
            }
            if let Ok(s) = std::str::from_utf8(bytes) {
                if s.bytes()
                    .all(|b| b.is_ascii_graphic() || b.is_ascii_whitespace())
                {
                    return decode_text_value(s, 0);
                }
            }
            match bytes.len() {
                1 => DecodedValue::Bool(bytes[0] != 0),
                2 => DecodedValue::Int(i16::from_be_bytes([bytes[0], bytes[1]]) as i64),
                4 => DecodedValue::Int(
                    i32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]) as i64,
                ),
                8 => DecodedValue::Int(i64::from_be_bytes([
                    bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
                ])),
                _ => DecodedValue::BytesHex(to_hex(bytes)),
            }
        }
    }
}

fn decode_text_value(s: &str, type_oid: u32) -> DecodedValue {
    match type_oid {
        OID_BOOL => match s {
            "t" | "true" | "TRUE" | "1" => DecodedValue::Bool(true),
            "f" | "false" | "FALSE" | "0" => DecodedValue::Bool(false),
            _ => DecodedValue::Text(s.to_string()),
        },
        OID_INT2 | OID_INT4 | OID_INT8 => s
            .parse::<i64>()
            .map(DecodedValue::Int)
            .unwrap_or_else(|_| DecodedValue::Text(s.to_string())),
        OID_FLOAT4 | OID_FLOAT8 => s
            .parse::<f64>()
            .map(DecodedValue::Float)
            .unwrap_or_else(|_| DecodedValue::Text(s.to_string())),
        OID_UUID => DecodedValue::Uuid(s.to_string()),
        OID_TIMESTAMP | OID_TIMESTAMPTZ => DecodedValue::Timestamp(s.to_string()),
        OID_JSON | OID_JSONB => serde_json::from_str::<serde_json::Value>(s)
            .map(DecodedValue::Json)
            .unwrap_or_else(|_| DecodedValue::Text(s.to_string())),
        _ => {
            if Uuid::parse_str(s).is_ok() {
                return DecodedValue::Uuid(s.to_string());
            }
            if (s.starts_with('{') && s.ends_with('}')) || (s.starts_with('[') && s.ends_with(']'))
            {
                if let Ok(v) = serde_json::from_str::<serde_json::Value>(s) {
                    return DecodedValue::Json(v);
                }
            }
            if NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S%.f").is_ok()
                || DateTime::parse_from_rfc3339(s).is_ok()
            {
                let _ = Utc.timestamp_opt(0, 0);
                return DecodedValue::Timestamp(s.to_string());
            }
            DecodedValue::Text(s.to_string())
        }
    }
}

/// Reconstructs a parameterized SQL statement (`SELECT * FROM users WHERE id = $1 AND active = $2`)
/// by substituting `$1..$N` with decoded parameter literals for error reporting & slow-query inspection.
pub fn reconstruct_sql_with_params(sql: &str, params: &[DecodedValue]) -> String {
    if params.is_empty() {
        return sql.to_string();
    }
    let mut out = sql.to_string();
    // Replace from highest index ($N) down to $1 so $10 is not corrupted by $1
    for (idx, val) in params.iter().enumerate().rev() {
        let placeholder = format!("${}", idx + 1);
        out = out.replace(&placeholder, &val.to_sql_literal());
    }
    out
}

fn to_hex(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        use std::fmt::Write;
        let _ = write!(&mut s, "{:02x}", b);
    }
    s
}
