use bytes::{BufMut, Bytes, BytesMut};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use thiserror::Error;

pub const PG_PROTOCOL_V3: i32 = 196_608; // (3 << 16) | 0
pub const SSL_REQUEST_CODE: i32 = 80_877_103;
pub const CANCEL_REQUEST_CODE: i32 = 80_877_102;
pub const GSSENC_REQUEST_CODE: i32 = 80_877_104;

#[derive(Debug, Error)]
pub enum ProtocolError {
    #[error("Incomplete frame: need at least {needed} bytes, have {available}")]
    Incomplete { needed: usize, available: usize },
    #[error("Invalid startup packet length: {0}")]
    InvalidStartupLength(usize),
    #[error("Unsupported protocol version or startup code: {0}")]
    UnsupportedStartupCode(i32),
    #[error("Malformed C-string in wire payload")]
    MalformedCString,
    #[error("Invalid UTF-8 in wire string: {0}")]
    InvalidUtf8(#[from] std::str::Utf8Error),
    #[error("Malformed message payload for tag '{tag}': {reason}")]
    MalformedPayload { tag: char, reason: &'static str },
}

/// Initial connection packet sent by a PostgreSQL client before standard tagged frames begin.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StartupPacket {
    SslRequest,
    GssEncRequest,
    CancelRequest {
        process_id: i32,
        secret_key: i32,
    },
    StartupMessage {
        protocol_version: i32,
        params: HashMap<String, String>,
        raw: Bytes,
    },
}

impl StartupPacket {
    /// Attempts to decode a startup packet from `buf`.
    /// Returns `Ok(None)` if `buf` does not yet contain the full startup packet.
    pub fn try_read(buf: &mut BytesMut) -> Result<Option<Self>, ProtocolError> {
        if buf.len() < 8 {
            return Ok(None);
        }
        let len = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]) as usize;
        if !(8..=10_000).contains(&len) {
            return Err(ProtocolError::InvalidStartupLength(len));
        }
        if buf.len() < len {
            return Ok(None);
        }

        let raw = buf.split_to(len).freeze();
        let code = i32::from_be_bytes([raw[4], raw[5], raw[6], raw[7]]);

        match code {
            SSL_REQUEST_CODE => Ok(Some(StartupPacket::SslRequest)),
            GSSENC_REQUEST_CODE => Ok(Some(StartupPacket::GssEncRequest)),
            CANCEL_REQUEST_CODE => {
                if raw.len() < 16 {
                    return Err(ProtocolError::InvalidStartupLength(raw.len()));
                }
                let process_id = i32::from_be_bytes([raw[8], raw[9], raw[10], raw[11]]);
                let secret_key = i32::from_be_bytes([raw[12], raw[13], raw[14], raw[15]]);
                Ok(Some(StartupPacket::CancelRequest {
                    process_id,
                    secret_key,
                }))
            }
            PG_PROTOCOL_V3 => {
                let mut params = HashMap::new();
                let mut cursor = 8;
                while cursor < raw.len() {
                    if raw[cursor] == 0 {
                        break;
                    }
                    let (key, next) = read_cstring(&raw, cursor)?;
                    cursor = next;
                    if cursor >= raw.len() {
                        break;
                    }
                    let (val, next_val) = read_cstring(&raw, cursor)?;
                    cursor = next_val;
                    params.insert(key.to_string(), val.to_string());
                }
                Ok(Some(StartupPacket::StartupMessage {
                    protocol_version: code,
                    params,
                    raw,
                }))
            }
            other => Err(ProtocolError::UnsupportedStartupCode(other)),
        }
    }

    /// Builds a PGv3 `StartupMessage` byte frame from parameters.
    pub fn encode_startup(params: &[(&str, &str)]) -> Bytes {
        let mut payload = BytesMut::with_capacity(128);
        payload.put_i32(0); // length placeholder
        payload.put_i32(PG_PROTOCOL_V3);
        for (k, v) in params {
            payload.put_slice(k.as_bytes());
            payload.put_u8(0);
            payload.put_slice(v.as_bytes());
            payload.put_u8(0);
        }
        payload.put_u8(0);
        let total_len = payload.len() as i32;
        payload[0..4].copy_from_slice(&total_len.to_be_bytes());
        payload.freeze()
    }

    /// Builds a 16-byte PGv3 `CancelRequest` packet (`80877102`).
    pub fn encode_cancel_request(process_id: i32, secret_key: i32) -> Bytes {
        let mut buf = BytesMut::with_capacity(16);
        buf.put_i32(16);
        buf.put_i32(CANCEL_REQUEST_CODE);
        buf.put_i32(process_id);
        buf.put_i32(secret_key);
        buf.freeze()
    }
}

/// Zero-copy representation of a standard tagged PGv3 wire frame (Frontend or Backend).
/// Format on the wire: `[tag: u8][length: i32 (includes 4-byte length, excludes tag)][body: length - 4 bytes]`
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WireFrame {
    pub tag: u8,
    /// Complete wire frame including the 5-byte header (`[tag][len][body]`), enabling zero-copy forwarding.
    pub raw: Bytes,
}

pub type FrontendFrame = WireFrame;
pub type BackendFrame = WireFrame;

impl WireFrame {
    /// Attempts to slice the next complete `WireFrame` from `buf` in O(1) time.
    pub fn try_read(buf: &mut BytesMut) -> Result<Option<Self>, ProtocolError> {
        if buf.len() < 5 {
            return Ok(None);
        }
        let tag = buf[0];
        let body_len = u32::from_be_bytes([buf[1], buf[2], buf[3], buf[4]]) as usize;
        if body_len < 4 {
            return Err(ProtocolError::MalformedPayload {
                tag: tag as char,
                reason: "frame length smaller than 4 bytes",
            });
        }
        let total_len = 1 + body_len;
        if buf.len() < total_len {
            return Ok(None);
        }
        let raw = buf.split_to(total_len).freeze();
        Ok(Some(Self { tag, raw }))
    }

    /// Returns the payload slice after the 5-byte `[tag][length]` header.
    #[inline]
    pub fn body(&self) -> &[u8] {
        &self.raw[5..]
    }

    /// Returns the payload as a zero-copy `Bytes` sub-slice.
    #[inline]
    pub fn body_bytes(&self) -> Bytes {
        self.raw.slice(5..)
    }
}

/// Parsed Frontend (Client -> Proxy/Postgres) message views.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FrontendMessage {
    /// `'Q'` Simple Query
    SimpleQuery { sql: String },
    /// `'P'` Parse (Extended Query Protocol)
    Parse {
        stmt_name: String,
        query: String,
        param_oids: Vec<u32>,
    },
    /// `'B'` Bind (Extended Query Protocol)
    Bind {
        portal_name: String,
        stmt_name: String,
        param_formats: Vec<i16>,
        params: Vec<Option<Bytes>>,
        result_formats: Vec<i16>,
    },
    /// `'D'` Describe (`target` = `b'S'` for Statement or `b'P'` for Portal)
    Describe { target: u8, name: String },
    /// `'E'` Execute
    Execute { portal_name: String, max_rows: i32 },
    /// `'C'` Close (`target` = `b'S'` or `b'P'`)
    Close { target: u8, name: String },
    /// `'H'` Flush
    Flush,
    /// `'S'` Sync
    Sync,
    /// `'X'` Terminate
    Terminate,
    /// `'p'` PasswordMessage / SASLResponse
    Password { data: Bytes },
    /// Any other frontend frame (e.g., COPY data)
    Other { tag: u8, body: Bytes },
}

impl FrontendMessage {
    pub fn parse(frame: &WireFrame) -> Result<Self, ProtocolError> {
        let body = frame.body();
        match frame.tag {
            b'Q' => {
                let (sql, _) = read_cstring(body, 0)?;
                Ok(FrontendMessage::SimpleQuery {
                    sql: sql.to_string(),
                })
            }
            b'P' => {
                let (stmt_name, mut pos) = read_cstring(body, 0)?;
                let (query, next_pos) = read_cstring(body, pos)?;
                pos = next_pos;
                if pos + 2 > body.len() {
                    return Err(ProtocolError::MalformedPayload {
                        tag: 'P',
                        reason: "missing parameter count",
                    });
                }
                let num_params = u16::from_be_bytes([body[pos], body[pos + 1]]) as usize;
                pos += 2;
                if pos + num_params * 4 > body.len() {
                    return Err(ProtocolError::MalformedPayload {
                        tag: 'P',
                        reason: "truncated parameter OIDs",
                    });
                }
                let mut param_oids = Vec::with_capacity(num_params);
                for _ in 0..num_params {
                    let oid =
                        u32::from_be_bytes([body[pos], body[pos + 1], body[pos + 2], body[pos + 3]]);
                    param_oids.push(oid);
                    pos += 4;
                }
                Ok(FrontendMessage::Parse {
                    stmt_name: stmt_name.to_string(),
                    query: query.to_string(),
                    param_oids,
                })
            }
            b'B' => {
                let (portal_name, mut pos) = read_cstring(body, 0)?;
                let (stmt_name, next_pos) = read_cstring(body, pos)?;
                pos = next_pos;
                if pos + 2 > body.len() {
                    return Err(ProtocolError::MalformedPayload {
                        tag: 'B',
                        reason: "missing param format count",
                    });
                }
                let num_formats = u16::from_be_bytes([body[pos], body[pos + 1]]) as usize;
                pos += 2;
                if pos + num_formats * 2 > body.len() {
                    return Err(ProtocolError::MalformedPayload {
                        tag: 'B',
                        reason: "truncated param formats",
                    });
                }
                let mut param_formats = Vec::with_capacity(num_formats);
                for _ in 0..num_formats {
                    let fmt = i16::from_be_bytes([body[pos], body[pos + 1]]);
                    param_formats.push(fmt);
                    pos += 2;
                }

                if pos + 2 > body.len() {
                    return Err(ProtocolError::MalformedPayload {
                        tag: 'B',
                        reason: "missing param value count",
                    });
                }
                let num_params = u16::from_be_bytes([body[pos], body[pos + 1]]) as usize;
                pos += 2;
                let mut params = Vec::with_capacity(num_params);
                let body_bytes = frame.body_bytes();
                for _ in 0..num_params {
                    if pos + 4 > body.len() {
                        return Err(ProtocolError::MalformedPayload {
                            tag: 'B',
                            reason: "truncated param length",
                        });
                    }
                    let len =
                        i32::from_be_bytes([body[pos], body[pos + 1], body[pos + 2], body[pos + 3]]);
                    pos += 4;
                    if len < 0 {
                        params.push(None);
                    } else {
                        let ulen = len as usize;
                        if pos + ulen > body.len() {
                            return Err(ProtocolError::MalformedPayload {
                                tag: 'B',
                                reason: "truncated param bytes",
                            });
                        }
                        params.push(Some(body_bytes.slice(pos..pos + ulen)));
                        pos += ulen;
                    }
                }

                if pos + 2 > body.len() {
                    return Err(ProtocolError::MalformedPayload {
                        tag: 'B',
                        reason: "missing result format count",
                    });
                }
                let num_res_formats = u16::from_be_bytes([body[pos], body[pos + 1]]) as usize;
                pos += 2;
                if pos + num_res_formats * 2 > body.len() {
                    return Err(ProtocolError::MalformedPayload {
                        tag: 'B',
                        reason: "truncated result formats",
                    });
                }
                let mut result_formats = Vec::with_capacity(num_res_formats);
                for _ in 0..num_res_formats {
                    let fmt = i16::from_be_bytes([body[pos], body[pos + 1]]);
                    result_formats.push(fmt);
                    pos += 2;
                }

                Ok(FrontendMessage::Bind {
                    portal_name: portal_name.to_string(),
                    stmt_name: stmt_name.to_string(),
                    param_formats,
                    params,
                    result_formats,
                })
            }
            b'D' => {
                if body.is_empty() {
                    return Err(ProtocolError::MalformedPayload {
                        tag: 'D',
                        reason: "empty Describe body",
                    });
                }
                let target = body[0];
                let (name, _) = read_cstring(body, 1)?;
                Ok(FrontendMessage::Describe {
                    target,
                    name: name.to_string(),
                })
            }
            b'E' => {
                let (portal_name, pos) = read_cstring(body, 0)?;
                if pos + 4 > body.len() {
                    return Err(ProtocolError::MalformedPayload {
                        tag: 'E',
                        reason: "missing max_rows in Execute",
                    });
                }
                let max_rows =
                    i32::from_be_bytes([body[pos], body[pos + 1], body[pos + 2], body[pos + 3]]);
                Ok(FrontendMessage::Execute {
                    portal_name: portal_name.to_string(),
                    max_rows,
                })
            }
            b'C' => {
                if body.is_empty() {
                    return Err(ProtocolError::MalformedPayload {
                        tag: 'C',
                        reason: "empty Close body",
                    });
                }
                let target = body[0];
                let (name, _) = read_cstring(body, 1)?;
                Ok(FrontendMessage::Close {
                    target,
                    name: name.to_string(),
                })
            }
            b'H' => Ok(FrontendMessage::Flush),
            b'S' => Ok(FrontendMessage::Sync),
            b'X' => Ok(FrontendMessage::Terminate),
            b'p' => Ok(FrontendMessage::Password {
                data: frame.body_bytes(),
            }),
            other => Ok(FrontendMessage::Other {
                tag: other,
                body: frame.body_bytes(),
            }),
        }
    }
}

/// Rewrites a `'P'` (Parse) message with a new backend statement name (e.g., `SPECTRA_<hash>`).
pub fn encode_parse_frame(stmt_name: &str, query: &str, param_oids: &[u32]) -> Bytes {
    let body_len = 4 + stmt_name.len() + 1 + query.len() + 1 + 2 + (param_oids.len() * 4);
    let mut buf = BytesMut::with_capacity(1 + body_len);
    buf.put_u8(b'P');
    buf.put_u32(body_len as u32);
    buf.put_slice(stmt_name.as_bytes());
    buf.put_u8(0);
    buf.put_slice(query.as_bytes());
    buf.put_u8(0);
    buf.put_u16(param_oids.len() as u16);
    for &oid in param_oids {
        buf.put_u32(oid);
    }
    buf.freeze()
}

/// Rewrites the target statement name inside a `'B'` (Bind) frame while preserving the exact
/// binary/text parameter payload bytes without re-encoding them.
pub fn rewrite_bind_frame_stmt(frame: &WireFrame, new_stmt_name: &str) -> Result<Bytes, ProtocolError> {
    let body = frame.body();
    let (portal_name, pos_after_portal) = read_cstring(body, 0)?;
    let (_old_stmt_name, pos_after_stmt) = read_cstring(body, pos_after_portal)?;
    let tail = &body[pos_after_stmt..];

    let body_len = 4 + portal_name.len() + 1 + new_stmt_name.len() + 1 + tail.len();
    let mut buf = BytesMut::with_capacity(1 + body_len);
    buf.put_u8(b'B');
    buf.put_u32(body_len as u32);
    buf.put_slice(portal_name.as_bytes());
    buf.put_u8(0);
    buf.put_slice(new_stmt_name.as_bytes());
    buf.put_u8(0);
    buf.put_slice(tail);
    Ok(buf.freeze())
}

/// Encodes a `'D'` (Describe) frame for either `'S'` (statement) or `'P'` (portal).
pub fn encode_describe_frame(target: u8, name: &str) -> Bytes {
    let body_len = 4 + 1 + name.len() + 1;
    let mut buf = BytesMut::with_capacity(1 + body_len);
    buf.put_u8(b'D');
    buf.put_u32(body_len as u32);
    buf.put_u8(target);
    buf.put_slice(name.as_bytes());
    buf.put_u8(0);
    buf.freeze()
}

/// Encodes a `'C'` (Close) frame for either `'S'` (statement) or `'P'` (portal).
pub fn encode_close_frame(target: u8, name: &str) -> Bytes {
    let body_len = 4 + 1 + name.len() + 1;
    let mut buf = BytesMut::with_capacity(1 + body_len);
    buf.put_u8(b'C');
    buf.put_u32(body_len as u32);
    buf.put_u8(target);
    buf.put_slice(name.as_bytes());
    buf.put_u8(0);
    buf.freeze()
}

/// Encodes a `'Q'` (SimpleQuery) frame.
pub fn encode_simple_query_frame(sql: &str) -> Bytes {
    let body_len = 4 + sql.len() + 1;
    let mut buf = BytesMut::with_capacity(1 + body_len);
    buf.put_u8(b'Q');
    buf.put_u32(body_len as u32);
    buf.put_slice(sql.as_bytes());
    buf.put_u8(0);
    buf.freeze()
}

/// Encodes a `'S'` (Sync) frame.
pub fn encode_sync_frame() -> Bytes {
    Bytes::from_static(&[b'S', 0, 0, 0, 4])
}

/// Backend transaction state reported in `ReadyForQuery ('Z')`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum TxState {
    /// `'I'` — Idle (not in a transaction block; safe to return connection to transaction pool)
    Idle,
    /// `'T'` — In a transaction block
    InTransaction,
    /// `'E'` — In a failed transaction block (queries will be rejected until ROLLBACK)
    FailedTransaction,
}

impl TxState {
    pub fn from_byte(b: u8) -> Option<Self> {
        match b {
            b'I' => Some(TxState::Idle),
            b'T' => Some(TxState::InTransaction),
            b'E' => Some(TxState::FailedTransaction),
            _ => None,
        }
    }

    pub fn as_byte(self) -> u8 {
        match self {
            TxState::Idle => b'I',
            TxState::InTransaction => b'T',
            TxState::FailedTransaction => b'E',
        }
    }
}

/// Column descriptor inside a Backend `RowDescription ('T')` frame.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FieldDescription {
    pub name: String,
    pub table_oid: u32,
    pub column_attr_num: i16,
    pub type_oid: u32,
    pub type_size: i16,
    pub type_modifier: i32,
    pub format_code: i16,
}

/// Structured fields from a Backend `ErrorResponse ('E')` or `NoticeResponse ('N')`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PgWireError {
    pub severity: String,
    pub code: String,
    pub message: String,
    pub detail: Option<String>,
    pub hint: Option<String>,
}

/// Parsed Backend (Postgres -> Proxy/Client) message views.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BackendMessage {
    AuthenticationOk,
    AuthenticationCleartextPassword,
    AuthenticationMd5Password { salt: [u8; 4] },
    AuthenticationSasl { mechanisms: Vec<String> },
    AuthenticationSaslContinue { data: Bytes },
    AuthenticationSaslFinal { data: Bytes },
    ParameterStatus { name: String, value: String },
    BackendKeyData { process_id: i32, secret_key: i32 },
    ReadyForQuery { state: TxState },
    RowDescription { fields: Vec<FieldDescription> },
    DataRow { columns: Vec<Option<Bytes>> },
    CommandComplete { tag: String, rows: Option<u64> },
    ErrorResponse(PgWireError),
    NoticeResponse(PgWireError),
    ParseComplete,
    BindComplete,
    CloseComplete,
    NoData,
    EmptyQueryResponse,
    ParameterDescription { param_oids: Vec<u32> },
    NotificationResponse {
        process_id: i32,
        channel: String,
        payload: String,
    },
    Other { tag: u8, body: Bytes },
}

impl BackendMessage {
    /// Fast-path inspection of `ReadyForQuery ('Z')` without allocating.
    #[inline]
    pub fn fast_ready_for_query(frame: &WireFrame) -> Option<TxState> {
        if frame.tag == b'Z' && frame.raw.len() >= 6 {
            TxState::from_byte(frame.raw[5])
        } else {
            None
        }
    }

    pub fn parse(frame: &WireFrame) -> Result<Self, ProtocolError> {
        let body = frame.body();
        match frame.tag {
            b'R' => {
                if body.len() < 4 {
                    return Err(ProtocolError::MalformedPayload {
                        tag: 'R',
                        reason: "auth payload < 4 bytes",
                    });
                }
                let auth_code = i32::from_be_bytes([body[0], body[1], body[2], body[3]]);
                match auth_code {
                    0 => Ok(BackendMessage::AuthenticationOk),
                    3 => Ok(BackendMessage::AuthenticationCleartextPassword),
                    5 => {
                        if body.len() < 8 {
                            return Err(ProtocolError::MalformedPayload {
                                tag: 'R',
                                reason: "MD5 salt missing",
                            });
                        }
                        Ok(BackendMessage::AuthenticationMd5Password {
                            salt: [body[4], body[5], body[6], body[7]],
                        })
                    }
                    10 => {
                        let mut mechanisms = Vec::new();
                        let mut pos = 4;
                        while pos < body.len() && body[pos] != 0 {
                            let (m, next) = read_cstring(body, pos)?;
                            mechanisms.push(m.to_string());
                            pos = next;
                        }
                        Ok(BackendMessage::AuthenticationSasl { mechanisms })
                    }
                    11 => Ok(BackendMessage::AuthenticationSaslContinue {
                        data: frame.body_bytes().slice(4..),
                    }),
                    12 => Ok(BackendMessage::AuthenticationSaslFinal {
                        data: frame.body_bytes().slice(4..),
                    }),
                    _ => Ok(BackendMessage::Other {
                        tag: b'R',
                        body: frame.body_bytes(),
                    }),
                }
            }
            b'S' => {
                let (name, pos) = read_cstring(body, 0)?;
                let (value, _) = read_cstring(body, pos)?;
                Ok(BackendMessage::ParameterStatus {
                    name: name.to_string(),
                    value: value.to_string(),
                })
            }
            b'K' => {
                if body.len() < 8 {
                    return Err(ProtocolError::MalformedPayload {
                        tag: 'K',
                        reason: "BackendKeyData < 8 bytes",
                    });
                }
                let process_id = i32::from_be_bytes([body[0], body[1], body[2], body[3]]);
                let secret_key = i32::from_be_bytes([body[4], body[5], body[6], body[7]]);
                Ok(BackendMessage::BackendKeyData {
                    process_id,
                    secret_key,
                })
            }
            b'Z' => {
                if body.is_empty() {
                    return Err(ProtocolError::MalformedPayload {
                        tag: 'Z',
                        reason: "empty ReadyForQuery",
                    });
                }
                let state = TxState::from_byte(body[0]).unwrap_or(TxState::Idle);
                Ok(BackendMessage::ReadyForQuery { state })
            }
            b'T' => {
                if body.len() < 2 {
                    return Err(ProtocolError::MalformedPayload {
                        tag: 'T',
                        reason: "RowDescription < 2 bytes",
                    });
                }
                let count = u16::from_be_bytes([body[0], body[1]]) as usize;
                let mut pos = 2;
                let mut fields = Vec::with_capacity(count);
                for _ in 0..count {
                    let (name, next_pos) = read_cstring(body, pos)?;
                    pos = next_pos;
                    if pos + 18 > body.len() {
                        return Err(ProtocolError::MalformedPayload {
                            tag: 'T',
                            reason: "truncated FieldDescription",
                        });
                    }
                    let table_oid =
                        u32::from_be_bytes([body[pos], body[pos + 1], body[pos + 2], body[pos + 3]]);
                    let column_attr_num = i16::from_be_bytes([body[pos + 4], body[pos + 5]]);
                    let type_oid = u32::from_be_bytes([
                        body[pos + 6],
                        body[pos + 7],
                        body[pos + 8],
                        body[pos + 9],
                    ]);
                    let type_size = i16::from_be_bytes([body[pos + 10], body[pos + 11]]);
                    let type_modifier = i32::from_be_bytes([
                        body[pos + 12],
                        body[pos + 13],
                        body[pos + 14],
                        body[pos + 15],
                    ]);
                    let format_code = i16::from_be_bytes([body[pos + 16], body[pos + 17]]);
                    pos += 18;
                    fields.push(FieldDescription {
                        name: name.to_string(),
                        table_oid,
                        column_attr_num,
                        type_oid,
                        type_size,
                        type_modifier,
                        format_code,
                    });
                }
                Ok(BackendMessage::RowDescription { fields })
            }
            b'D' => {
                if body.len() < 2 {
                    return Err(ProtocolError::MalformedPayload {
                        tag: 'D',
                        reason: "DataRow < 2 bytes",
                    });
                }
                let count = u16::from_be_bytes([body[0], body[1]]) as usize;
                let mut pos = 2;
                let mut columns = Vec::with_capacity(count);
                let body_bytes = frame.body_bytes();
                for _ in 0..count {
                    if pos + 4 > body.len() {
                        return Err(ProtocolError::MalformedPayload {
                            tag: 'D',
                            reason: "truncated DataRow column length",
                        });
                    }
                    let len =
                        i32::from_be_bytes([body[pos], body[pos + 1], body[pos + 2], body[pos + 3]]);
                    pos += 4;
                    if len < 0 {
                        columns.push(None);
                    } else {
                        let ulen = len as usize;
                        if pos + ulen > body.len() {
                            return Err(ProtocolError::MalformedPayload {
                                tag: 'D',
                                reason: "truncated DataRow column bytes",
                            });
                        }
                        columns.push(Some(body_bytes.slice(pos..pos + ulen)));
                        pos += ulen;
                    }
                }
                Ok(BackendMessage::DataRow { columns })
            }
            b'C' => {
                let (tag_str, _) = read_cstring(body, 0)?;
                let rows = tag_str
                    .rsplit(' ')
                    .next()
                    .and_then(|tok| tok.parse::<u64>().ok());
                Ok(BackendMessage::CommandComplete {
                    tag: tag_str.to_string(),
                    rows,
                })
            }
            b'E' => Ok(BackendMessage::ErrorResponse(parse_error_fields(body)?)),
            b'N' => Ok(BackendMessage::NoticeResponse(parse_error_fields(body)?)),
            b'1' => Ok(BackendMessage::ParseComplete),
            b'2' => Ok(BackendMessage::BindComplete),
            b'3' => Ok(BackendMessage::CloseComplete),
            b'n' => Ok(BackendMessage::NoData),
            b'I' => Ok(BackendMessage::EmptyQueryResponse),
            b't' => {
                if body.len() < 2 {
                    return Err(ProtocolError::MalformedPayload {
                        tag: 't',
                        reason: "ParameterDescription < 2 bytes",
                    });
                }
                let count = u16::from_be_bytes([body[0], body[1]]) as usize;
                let mut pos = 2;
                let mut param_oids = Vec::with_capacity(count);
                for _ in 0..count {
                    if pos + 4 > body.len() {
                        break;
                    }
                    let oid =
                        u32::from_be_bytes([body[pos], body[pos + 1], body[pos + 2], body[pos + 3]]);
                    param_oids.push(oid);
                    pos += 4;
                }
                Ok(BackendMessage::ParameterDescription { param_oids })
            }
            b'A' => {
                if body.len() < 4 {
                    return Err(ProtocolError::MalformedPayload {
                        tag: 'A',
                        reason: "NotificationResponse < 4 bytes",
                    });
                }
                let process_id = i32::from_be_bytes([body[0], body[1], body[2], body[3]]);
                let (channel, pos) = read_cstring(body, 4)?;
                let (payload, _) = read_cstring(body, pos)?;
                Ok(BackendMessage::NotificationResponse {
                    process_id,
                    channel: channel.to_string(),
                    payload: payload.to_string(),
                })
            }
            other => Ok(BackendMessage::Other {
                tag: other,
                body: frame.body_bytes(),
            }),
        }
    }
}

fn parse_error_fields(body: &[u8]) -> Result<PgWireError, ProtocolError> {
    let mut err = PgWireError::default();
    let mut pos = 0;
    while pos < body.len() {
        let field_type = body[pos];
        if field_type == 0 {
            break;
        }
        pos += 1;
        let (val, next_pos) = read_cstring(body, pos)?;
        pos = next_pos;
        match field_type {
            b'S' | b'V' => {
                if err.severity.is_empty() {
                    err.severity = val.to_string();
                }
            }
            b'C' => err.code = val.to_string(),
            b'M' => err.message = val.to_string(),
            b'D' => err.detail = Some(val.to_string()),
            b'H' => err.hint = Some(val.to_string()),
            _ => {}
        }
    }
    Ok(err)
}

#[inline]
pub fn read_cstring(buf: &[u8], start: usize) -> Result<(&str, usize), ProtocolError> {
    if start >= buf.len() {
        return Err(ProtocolError::MalformedCString);
    }
    let rel_end = buf[start..]
        .iter()
        .position(|&b| b == 0)
        .ok_or(ProtocolError::MalformedCString)?;
    let s = std::str::from_utf8(&buf[start..start + rel_end])?;
    Ok((s, start + rel_end + 1))
}

// ============================================================================
// Wire Frame Encoders (for Pool Handshake, Virtual Admin Console & Tests)
// ============================================================================

pub fn encode_auth_ok() -> Bytes {
    Bytes::from_static(&[b'R', 0, 0, 0, 8, 0, 0, 0, 0])
}

pub fn encode_ssl_rejection() -> Bytes {
    Bytes::from_static(b"N")
}

pub fn encode_parameter_status(name: &str, value: &str) -> Bytes {
    let body_len = 4 + name.len() + 1 + value.len() + 1;
    let mut buf = BytesMut::with_capacity(1 + body_len);
    buf.put_u8(b'S');
    buf.put_u32(body_len as u32);
    buf.put_slice(name.as_bytes());
    buf.put_u8(0);
    buf.put_slice(value.as_bytes());
    buf.put_u8(0);
    buf.freeze()
}

pub fn encode_backend_key_data(process_id: i32, secret_key: i32) -> Bytes {
    let mut buf = BytesMut::with_capacity(13);
    buf.put_u8(b'K');
    buf.put_u32(12);
    buf.put_i32(process_id);
    buf.put_i32(secret_key);
    buf.freeze()
}

pub fn encode_ready_for_query(state: TxState) -> Bytes {
    Bytes::copy_from_slice(&[b'Z', 0, 0, 0, 5, state.as_byte()])
}

pub fn encode_parse_complete() -> Bytes {
    Bytes::from_static(&[b'1', 0, 0, 0, 4])
}

pub fn encode_bind_complete() -> Bytes {
    Bytes::from_static(&[b'2', 0, 0, 0, 4])
}

pub fn encode_close_complete() -> Bytes {
    Bytes::from_static(&[b'3', 0, 0, 0, 4])
}

pub fn encode_no_data() -> Bytes {
    Bytes::from_static(&[b'n', 0, 0, 0, 4])
}

pub fn encode_command_complete(tag: &str) -> Bytes {
    let body_len = 4 + tag.len() + 1;
    let mut buf = BytesMut::with_capacity(1 + body_len);
    buf.put_u8(b'C');
    buf.put_u32(body_len as u32);
    buf.put_slice(tag.as_bytes());
    buf.put_u8(0);
    buf.freeze()
}

pub fn encode_error_response(severity: &str, code: &str, message: &str) -> Bytes {
    encode_error_response_detailed(severity, code, message, None, None)
}

pub fn encode_error_response_detailed(
    severity: &str,
    code: &str,
    message: &str,
    detail: Option<&str>,
    hint: Option<&str>,
) -> Bytes {
    let mut payload = BytesMut::with_capacity(192);
    payload.put_u8(b'S');
    payload.put_slice(severity.as_bytes());
    payload.put_u8(0);
    payload.put_u8(b'V');
    payload.put_slice(severity.as_bytes());
    payload.put_u8(0);
    payload.put_u8(b'C');
    payload.put_slice(code.as_bytes());
    payload.put_u8(0);
    payload.put_u8(b'M');
    payload.put_slice(message.as_bytes());
    payload.put_u8(0);
    if let Some(d) = detail {
        payload.put_u8(b'D');
        payload.put_slice(d.as_bytes());
        payload.put_u8(0);
    }
    if let Some(h) = hint {
        payload.put_u8(b'H');
        payload.put_slice(h.as_bytes());
        payload.put_u8(0);
    }
    payload.put_u8(0);

    let body_len = 4 + payload.len();
    let mut frame = BytesMut::with_capacity(1 + body_len);
    frame.put_u8(b'E');
    frame.put_u32(body_len as u32);
    frame.put_slice(&payload);
    frame.freeze()
}

/// Encodes a complete text-format result set (`RowDescription` + `DataRow`s + `CommandComplete` + `ReadyForQuery`)
/// for virtual `PgBouncer`/`SpectraPG` admin commands (`SHOW POOLS`, `SHOW STATS`, etc.).
pub fn encode_text_result_set(
    columns: &[&str],
    rows: &[Vec<String>],
    command_tag: &str,
    tx_state: TxState,
) -> Bytes {
    let mut out = BytesMut::with_capacity(512);

    // 1. RowDescription ('T')
    let mut rd_body = BytesMut::new();
    rd_body.put_u16(columns.len() as u16);
    for col in columns {
        rd_body.put_slice(col.as_bytes());
        rd_body.put_u8(0);
        rd_body.put_u32(0); // table OID
        rd_body.put_i16(0); // attr num
        rd_body.put_u32(25); // TEXT OID (25)
        rd_body.put_i16(-1); // variable length
        rd_body.put_i32(-1); // type modifier
        rd_body.put_i16(0); // text format (0)
    }
    out.put_u8(b'T');
    out.put_u32((4 + rd_body.len()) as u32);
    out.put_slice(&rd_body);

    // 2. DataRows ('D')
    for row in rows {
        let mut dr_body = BytesMut::new();
        dr_body.put_u16(row.len() as u16);
        for cell in row {
            let bytes = cell.as_bytes();
            dr_body.put_i32(bytes.len() as i32);
            dr_body.put_slice(bytes);
        }
        out.put_u8(b'D');
        out.put_u32((4 + dr_body.len()) as u32);
        out.put_slice(&dr_body);
    }

    // 3. CommandComplete ('C')
    out.put_slice(&encode_command_complete(command_tag));

    // 4. ReadyForQuery ('Z')
    out.put_slice(&encode_ready_for_query(tx_state));

    out.freeze()
}
