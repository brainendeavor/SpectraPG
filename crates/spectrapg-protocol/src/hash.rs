use sha2::{Digest, Sha256};
use std::collections::HashMap;

/// Computes the deterministic global prepared statement identifier (`SPECTRA_<16_hex_chars>`)
/// from the normalized SQL query text and parameter OID list.
pub fn compute_statement_hash(sql: &str, param_oids: &[u32]) -> String {
    compute_statement_hash_scoped(sql, param_oids, None)
}

/// Computes a `search_path`-scoped global prepared statement identifier so clients sharing a
/// transaction pool with different `search_path` schemas never collide on cached backend statements.
pub fn compute_statement_hash_scoped(
    sql: &str,
    param_oids: &[u32],
    search_path: Option<&str>,
) -> String {
    let normalized = normalize_sql(sql);
    let mut hasher = Sha256::new();
    hasher.update(normalized.as_bytes());
    hasher.update([0u8]);
    for &oid in param_oids {
        hasher.update(oid.to_be_bytes());
    }
    if let Some(sp) = search_path {
        let norm_sp: Vec<&str> = sp
            .split(',')
            .map(|s| s.trim().trim_matches('"').trim_matches('\''))
            .filter(|s| !s.is_empty())
            .collect();
        if !norm_sp.is_empty() {
            hasher.update([0u8]);
            hasher.update(norm_sp.join(",").as_bytes());
        }
    }
    let digest = hasher.finalize();
    let mut hex = String::with_capacity(24);
    hex.push_str("SPECTRA_");
    for &b in &digest[0..8] {
        use std::fmt::Write;
        let _ = write!(&mut hex, "{:02x}", b);
    }
    hex
}

/// Normalizes SQL whitespace and strips top-level `/* ... */` comments so that semantically
/// identical queries (even with varying `sqlcommenter` trace comments) share the same global
/// `SPECTRA_<hash>` prepared statement!
pub fn normalize_sql(sql: &str) -> String {
    let mut out = String::with_capacity(sql.len());
    let bytes = sql.as_bytes();
    let mut i = 0;
    let mut in_single_quote = false;
    let mut last_was_space = true;

    while i < bytes.len() {
        if !in_single_quote && i + 1 < bytes.len() && bytes[i] == b'/' && bytes[i + 1] == b'*' {
            // Skip block comment
            i += 2;
            while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                i += 1;
            }
            i = (i + 2).min(bytes.len());
            if !last_was_space {
                out.push(' ');
                last_was_space = true;
            }
            continue;
        }

        let b = bytes[i];
        if b == b'\'' {
            in_single_quote = !in_single_quote;
            out.push('\'');
            last_was_space = false;
            i += 1;
            continue;
        }

        if !in_single_quote && b.is_ascii_whitespace() {
            if !last_was_space {
                out.push(' ');
                last_was_space = true;
            }
            i += 1;
            continue;
        }

        out.push(b as char);
        last_was_space = false;
        i += 1;
    }

    out.trim().trim_end_matches(';').trim().to_string()
}

/// Strips leading whitespace, `/* ... */` block comments, and `-- ...\n` line comments
/// without allocating. Useful for SQL verb detection, ignore-prefix matching, and UI previews.
pub fn strip_leading_sql_comments(sql: &str) -> &str {
    let mut s = sql.trim_start();
    loop {
        if let Some(rest) = s.strip_prefix("/*") {
            if let Some(end) = rest.find("*/") {
                s = rest[end + 2..].trim_start();
                continue;
            }
            break;
        }
        if let Some(rest) = s.strip_prefix("--") {
            if let Some(nl) = rest.find('\n') {
                s = rest[nl + 1..].trim_start();
                continue;
            }
            return "";
        }
        break;
    }
    s
}

/// Strips top-level `/* ... */` block comments outside single-quoted (`'...'`) and
/// dollar-quoted (`$$...$$`) SQL literals while preserving the rest of the SQL text.
///
/// Used when forwarding `SPECTRA_<hash>` `Parse` frames to PostgreSQL backends so a
/// first request's `/* traceparent='...' */` tag is never baked into `pg_prepared_statements`.
pub fn strip_sql_block_comments(sql: &str) -> String {
    let mut out = String::with_capacity(sql.len());
    let bytes = sql.as_bytes();
    let mut i = 0;
    let mut in_single_quote = false;
    let mut in_dollar_quote = false;

    while i < bytes.len() {
        if !in_single_quote && !in_dollar_quote && i + 1 < bytes.len() && bytes[i] == b'/' && bytes[i + 1] == b'*' {
            i += 2;
            while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                i += 1;
            }
            i = (i + 2).min(bytes.len());
            if !out.is_empty() && !out.ends_with(char::is_whitespace) {
                out.push(' ');
            }
            continue;
        }

        if !in_single_quote && i + 1 < bytes.len() && bytes[i] == b'$' && bytes[i + 1] == b'$' {
            in_dollar_quote = !in_dollar_quote;
            out.push_str("$$");
            i += 2;
            continue;
        }

        if !in_dollar_quote && bytes[i] == b'\'' {
            out.push('\'');
            i += 1;
            if in_single_quote && i < bytes.len() && bytes[i] == b'\'' {
                // Escaped '' inside single-quoted string
                out.push('\'');
                i += 1;
            } else {
                in_single_quote = !in_single_quote;
            }
            continue;
        }

        // Preserve UTF-8 characters safely
        let ch = sql[i..].chars().next().unwrap_or(' ');
        out.push(ch);
        i += ch.len_utf8();
    }

    out.trim().to_string()
}

/// Passively extracts optional `/* key='val',traceparent='...' */` (`sqlcommenter` / OpenTelemetry)
/// or `/* key:val,traceparent:00-... */` (Rails `query_log_tags` / Marginalia) metadata tags
/// from top-level SQL block comments.
///
/// Ignores `/* ... */` sequences inside single-quoted (`'...'`) or dollar-quoted (`$$...$$`)
/// SQL string literals to prevent user-data trace spoofing, percent-decodes SQLCommenter values,
/// normalizes keys to lowercase, and bounds extracted tag count and value length.
pub fn extract_optional_trace_tags(sql: &str) -> HashMap<String, String> {
    const MAX_TAGS: usize = 32;
    const MAX_VAL_LEN: usize = 256;

    let mut tags = HashMap::new();
    let bytes = sql.as_bytes();
    let mut i = 0;
    let mut in_single_quote = false;
    let mut in_dollar_quote = false;

    while i < bytes.len() && tags.len() < MAX_TAGS {
        if !in_single_quote && i + 1 < bytes.len() && bytes[i] == b'$' && bytes[i + 1] == b'$' {
            in_dollar_quote = !in_dollar_quote;
            i += 2;
            continue;
        }

        if !in_dollar_quote && bytes[i] == b'\'' {
            i += 1;
            if in_single_quote && i < bytes.len() && bytes[i] == b'\'' {
                i += 1;
            } else {
                in_single_quote = !in_single_quote;
            }
            continue;
        }

        if !in_single_quote && !in_dollar_quote && i + 1 < bytes.len() && bytes[i] == b'/' && bytes[i + 1] == b'*' {
            let start = i + 2;
            let mut end = start;
            let mut closed = false;
            while end + 1 < bytes.len() {
                if bytes[end] == b'*' && bytes[end + 1] == b'/' {
                    closed = true;
                    break;
                }
                end += 1;
            }
            if !closed {
                break;
            }
            let comment = sql[start..end].trim();
            for pair in comment.split(',') {
                if tags.len() >= MAX_TAGS {
                    break;
                }
                let pair = pair.trim();
                let parsed = pair.split_once('=').or_else(|| pair.split_once(':'));
                if let Some((k, v)) = parsed {
                    let raw_key = percent_decode_sqlcommenter(k.trim());
                    let key = raw_key.trim().to_ascii_lowercase();
                    let unquoted_v = v.trim().trim_matches('\'').trim_matches('"');
                    let val = percent_decode_sqlcommenter(unquoted_v);
                    let val = val.trim();
                    if !key.is_empty() && !val.is_empty() && val.len() <= MAX_VAL_LEN {
                        tags.insert(key, val.to_string());
                    }
                }
            }
            i = end + 2;
            continue;
        }

        i += 1;
    }
    tags
}

fn percent_decode_sqlcommenter(input: &str) -> String {
    if !input.contains('%') {
        return input.to_string();
    }
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let (Some(h1), Some(h2)) = (hex_nibble(bytes[i + 1]), hex_nibble(bytes[i + 2])) {
                out.push((h1 << 4) | h2);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8(out).unwrap_or_else(|_| input.to_string())
}

fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

/// Classification of SQL statements that affect session or transaction state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SessionCommand {
    Begin,
    Commit,
    Rollback,
    SetSession { key: String, value: String },
    SetLocal { key: String, value: String },
    ResetAll,
    DeallocateAll,
    Deallocate(String),
    AdminCommand(String),
}

/// Inspects a SQL query string to see if it is a transaction control statement, session `SET`,
/// or `PgBouncer`-compatible admin command (`SHOW POOLS`, `SHOW STATS`, etc.).
pub fn classify_sql_command(sql: &str) -> Option<SessionCommand> {
    let clean = normalize_sql(sql);
    let upper = clean.to_ascii_uppercase();

    if upper == "BEGIN" || upper.starts_with("BEGIN ") || upper.starts_with("START TRANSACTION") {
        return Some(SessionCommand::Begin);
    }
    if upper == "COMMIT" || upper.starts_with("COMMIT ") || upper == "END" {
        return Some(SessionCommand::Commit);
    }
    if upper == "ROLLBACK" || upper.starts_with("ROLLBACK ") {
        return Some(SessionCommand::Rollback);
    }
    if upper == "RESET ALL" || upper == "DISCARD ALL" {
        return Some(SessionCommand::ResetAll);
    }
    if upper == "DEALLOCATE ALL" || upper == "DEALLOCATE PREPARE ALL" {
        return Some(SessionCommand::DeallocateAll);
    }
    if let Some(rest) = clean
        .strip_prefix("DEALLOCATE ")
        .or_else(|| clean.strip_prefix("deallocate "))
    {
        let target = rest
            .trim()
            .strip_prefix("PREPARE ")
            .or_else(|| rest.trim().strip_prefix("prepare "))
            .unwrap_or(rest.trim())
            .trim_matches('"')
            .to_string();
        if !target.is_empty() {
            return Some(SessionCommand::Deallocate(target));
        }
    }

    if matches!(
        upper.as_str(),
        "SHOW POOLS"
            | "SHOW STATS"
            | "SHOW CLIENTS"
            | "SHOW SERVERS"
            | "SHOW VERSION"
            | "SHOW DATABASES"
            | "SHOW CONFIG"
            | "SHOW HA"
            | "PAUSE"
            | "RESUME"
            | "RELOAD"
    ) {
        return Some(SessionCommand::AdminCommand(upper));
    }

    if let Some(rest) = upper.strip_prefix("PAUSE ") {
        let target = clean[clean.len() - rest.len()..].trim().trim_matches('"');
        if !target.is_empty() {
            return Some(SessionCommand::AdminCommand(format!("PAUSE {}", target)));
        }
    }
    if let Some(rest) = upper.strip_prefix("RESUME ") {
        let target = clean[clean.len() - rest.len()..].trim().trim_matches('"');
        if !target.is_empty() {
            return Some(SessionCommand::AdminCommand(format!("RESUME {}", target)));
        }
    }

    if let Some(after_set) = clean
        .strip_prefix("SET ")
        .or_else(|| clean.strip_prefix("set "))
    {
        let after_set = after_set.trim();
        let (is_local, kv_part) = if let Some(rest) = after_set
            .strip_prefix("LOCAL ")
            .or_else(|| after_set.strip_prefix("local "))
        {
            (true, rest.trim())
        } else if let Some(rest) = after_set
            .strip_prefix("SESSION ")
            .or_else(|| after_set.strip_prefix("session "))
        {
            (false, rest.trim())
        } else {
            (false, after_set)
        };

        let parsed = kv_part.split_once('=').or_else(|| {
            // Match ` TO ` case-insensitively
            let up = kv_part.to_ascii_uppercase();
            up.find(" TO ")
                .map(|idx| (&kv_part[..idx], &kv_part[idx + 4..]))
        });

        if let Some((k, v)) = parsed {
            let key = k.trim().to_string();
            let value = v.trim().trim_matches('\'').to_string();
            if is_local {
                return Some(SessionCommand::SetLocal { key, value });
            } else {
                return Some(SessionCommand::SetSession { key, value });
            }
        }
    }

    None
}

/// Canonicalizes a trace identifier so W3C `traceparent` headers (`00-<32-hex>-<16-hex>-01`),
/// bare 32-hex UUIDs, and hyphenated UUIDs all resolve to the same lowercase hyphenated UUID.
///
/// Non-UUID custom trace IDs (e.g. `trace-abc-123`) are returned trimmed and unchanged.
pub fn canonicalize_trace_id(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return String::new();
    }

    // 1. W3C traceparent: VV-<32-hex-trace-id>-<16-hex-parent-id>-FF
    let parts: Vec<&str> = trimmed.split('-').collect();
    if parts.len() == 4
        && parts[0].len() == 2
        && parts[1].len() == 32
        && parts[2].len() == 16
        && parts[3].len() == 2
        && parts.iter().all(|p| p.bytes().all(|b| b.is_ascii_hexdigit()))
    {
        return format_32hex_as_uuid(parts[1]);
    }

    // 2. Bare 32-hex UUID
    if trimmed.len() == 32 && trimmed.bytes().all(|b| b.is_ascii_hexdigit()) {
        return format_32hex_as_uuid(trimmed);
    }

    // 3. Hyphenated UUID (8-4-4-4-12) -> lowercase canonical form
    if trimmed.len() == 36
        && parts.len() == 5
        && parts[0].len() == 8
        && parts[1].len() == 4
        && parts[2].len() == 4
        && parts[3].len() == 4
        && parts[4].len() == 12
        && parts.iter().all(|p| p.bytes().all(|b| b.is_ascii_hexdigit()))
    {
        return trimmed.to_ascii_lowercase();
    }

    trimmed.to_string()
}

fn format_32hex_as_uuid(hex32: &str) -> String {
    let lower = hex32.to_ascii_lowercase();
    format!(
        "{}-{}-{}-{}-{}",
        &lower[0..8],
        &lower[8..12],
        &lower[12..16],
        &lower[16..20],
        &lower[20..32]
    )
}

/// Extracts `(key, value)` from a transaction-local `SELECT set_config(key, value, true)` call
/// (supporting both inline string literals and `$1`/`$2` bind parameters).
///
/// Only matches calls where the 3rd argument (`is_local`) is `true` (or `'t'` / `$3 == true`)
/// so session-scoped `set_config(..., false)` calls are never misclassified as transaction-local.
pub fn extract_set_config_local(
    sql: &str,
    params: &[crate::DecodedValue],
) -> Option<(String, String)> {
    let clean = normalize_sql(sql);
    let lower = clean.to_ascii_lowercase();
    let idx = lower.find("set_config(")?;
    let after = &clean[idx + "set_config(".len()..];
    let end = after.find(')')?;
    let args_str = &after[..end];
    let args: Vec<&str> = args_str.split(',').map(str::trim).collect();
    if args.len() != 3 {
        return None;
    }

    let is_local = resolve_set_config_bool(args[2], params)?;
    if !is_local {
        return None;
    }

    let key = resolve_set_config_str(args[0], params)?;
    let value = resolve_set_config_str(args[1], params)?;
    if key.is_empty() || value.is_empty() {
        return None;
    }
    Some((key, value))
}

fn resolve_set_config_str(arg: &str, params: &[crate::DecodedValue]) -> Option<String> {
    if let Some(num_str) = arg.strip_prefix('$') {
        let idx = num_str.parse::<usize>().ok()?.checked_sub(1)?;
        return params.get(idx)?.as_scalar_string();
    }
    if arg.len() >= 2 && arg.starts_with('\'') && arg.ends_with('\'') {
        return Some(arg[1..arg.len() - 1].replace("''", "'"));
    }
    None
}

fn resolve_set_config_bool(arg: &str, params: &[crate::DecodedValue]) -> Option<bool> {
    if let Some(num_str) = arg.strip_prefix('$') {
        let idx = num_str.parse::<usize>().ok()?.checked_sub(1)?;
        return match params.get(idx)? {
            crate::DecodedValue::Bool(b) => Some(*b),
            crate::DecodedValue::Text(s) => Some(s.eq_ignore_ascii_case("true") || s == "t"),
            _ => None,
        };
    }
    let unquoted = arg.trim_matches('\'');
    if unquoted.eq_ignore_ascii_case("true") || unquoted.eq_ignore_ascii_case("t") {
        Some(true)
    } else if unquoted.eq_ignore_ascii_case("false") || unquoted.eq_ignore_ascii_case("f") {
        Some(false)
    } else {
        None
    }
}
