use sha2::{Digest, Sha256};
use std::collections::HashMap;

/// Computes the deterministic global prepared statement identifier (`SPECTRA_P_<16_hex_chars>`)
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
    let mut hex = String::with_capacity(26);
    hex.push_str("SPECTRA_P_");
    for &b in &digest[0..8] {
        use std::fmt::Write;
        let _ = write!(&mut hex, "{:02x}", b);
    }
    hex
}

/// Normalizes SQL whitespace and strips top-level `/* ... */` comments so that semantically
/// identical queries (even with varying `sqlcommenter` trace comments) share the same global
/// `SPECTRA_P_<hash>` prepared statement!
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

/// Passively extracts optional `/* key='val',traceparent='...' */` (`sqlcommenter` / OpenTelemetry)
/// metadata tags from a SQL string if present. Never required for Standalone mode.
pub fn extract_optional_trace_tags(sql: &str) -> HashMap<String, String> {
    let mut tags = HashMap::new();
    let mut rest = sql;
    while let Some(start) = rest.find("/*") {
        let after_start = &rest[start + 2..];
        let Some(end) = after_start.find("*/") else {
            break;
        };
        let comment = after_start[..end].trim();
        for pair in comment.split(',') {
            let pair = pair.trim();
            if let Some((k, v)) = pair.split_once('=') {
                let key = k.trim().to_string();
                let val = v.trim().trim_matches('\'').trim_matches('"').to_string();
                if !key.is_empty() && !val.is_empty() {
                    tags.insert(key, val);
                }
            }
        }
        rest = &after_start[end + 2..];
    }
    tags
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
