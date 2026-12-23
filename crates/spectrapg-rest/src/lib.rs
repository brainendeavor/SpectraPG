use anyhow::{Result, anyhow};
use base64::Engine;
use bytes::Bytes;
use http::{HeaderMap, Method, Request, Response, StatusCode};
use http_body_util::{BodyExt, Full};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use spectrapg_catalog::{CatalogCache, CatalogSnapshot, JoinCardinality, TableSchema};
use spectrapg_pool::TransactionPool;
use std::collections::BTreeMap;
use std::sync::Arc;

#[derive(Clone, Serialize, Deserialize)]
pub struct RestConfig {
    pub db_schema: String,
    pub max_rows: usize,
    pub anon_role: String,
    pub jwt_secret: String,
}

impl std::fmt::Debug for RestConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let jwt_redacted = if self.jwt_secret.is_empty() {
            ""
        } else {
            "[REDACTED]"
        };
        f.debug_struct("RestConfig")
            .field("db_schema", &self.db_schema)
            .field("max_rows", &self.max_rows)
            .field("anon_role", &self.anon_role)
            .field("jwt_secret", &jwt_redacted)
            .finish()
    }
}

impl Default for RestConfig {
    fn default() -> Self {
        Self {
            db_schema: "public".to_string(),
            max_rows: 1000,
            anon_role: String::new(),
            jwt_secret: String::new(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SelectItem {
    Wildcard,
    Column {
        name: String,
        alias: Option<String>,
    },
    EmbeddedRelation {
        relation_name: String,
        alias: Option<String>,
        columns: Vec<String>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FilterOp {
    Eq(String),
    Neq(String),
    Gt(String),
    Gte(String),
    Lt(String),
    Lte(String),
    Like(String),
    ILike(String),
    Is(String),
    In(Vec<String>),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnFilter {
    pub column: String,
    pub op: FilterOp,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrderSpec {
    pub column: String,
    pub descending: bool,
    pub nulls_last: Option<bool>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ParsedRestQuery {
    pub select: Vec<SelectItem>,
    pub filters: Vec<ColumnFilter>,
    pub order: Vec<OrderSpec>,
    pub limit: Option<usize>,
    pub offset: Option<usize>,
}

/// Parses a PostgREST query string (e.g. `select=id,total,users(id,email)&status=eq.paid&order=created_at.desc&limit=20`).
pub fn parse_postgrest_query(query_str: &str) -> ParsedRestQuery {
    let mut out = ParsedRestQuery::default();
    if query_str.trim().is_empty() {
        out.select.push(SelectItem::Wildcard);
        return out;
    }

    for pair in query_str.split('&') {
        if pair.is_empty() {
            continue;
        }
        let Some((raw_k, raw_v)) = pair.split_once('=') else {
            continue;
        };
        let key = url_decode(raw_k);
        let val = url_decode(raw_v);

        match key.as_str() {
            "select" => {
                out.select = parse_select_clause(&val);
            }
            "order" => {
                for ord_tok in val.split(',') {
                    let parts: Vec<&str> = ord_tok.trim().split('.').collect();
                    if parts.is_empty() || parts[0].is_empty() {
                        continue;
                    }
                    let column = parts[0].to_string();
                    let descending = parts.get(1).is_some_and(|d| d.eq_ignore_ascii_case("desc"));
                    let nulls_last = parts.get(2).and_then(|n| {
                        if n.eq_ignore_ascii_case("nullslast") {
                            Some(true)
                        } else if n.eq_ignore_ascii_case("nullsfirst") {
                            Some(false)
                        } else {
                            None
                        }
                    });
                    out.order.push(OrderSpec {
                        column,
                        descending,
                        nulls_last,
                    });
                }
            }
            "limit" => {
                if let Ok(n) = val.parse::<usize>() {
                    out.limit = Some(n);
                }
            }
            "offset" => {
                if let Ok(n) = val.parse::<usize>() {
                    out.offset = Some(n);
                }
            }
            col_name => {
                if let Some(op) = parse_filter_op(&val) {
                    out.filters.push(ColumnFilter {
                        column: col_name.to_string(),
                        op,
                    });
                }
            }
        }
    }

    if out.select.is_empty() {
        out.select.push(SelectItem::Wildcard);
    }
    out
}

fn parse_select_clause(s: &str) -> Vec<SelectItem> {
    let mut items = Vec::new();
    let mut cur = String::new();
    let mut depth = 0usize;

    for ch in s.chars() {
        match ch {
            '(' => {
                depth += 1;
                cur.push(ch);
            }
            ')' => {
                depth = depth.saturating_sub(1);
                cur.push(ch);
            }
            ',' if depth == 0 => {
                if let Some(item) = parse_single_select_item(cur.trim()) {
                    items.push(item);
                }
                cur.clear();
            }
            _ => cur.push(ch),
        }
    }
    if let Some(item) = parse_single_select_item(cur.trim()) {
        items.push(item);
    }
    items
}

fn parse_single_select_item(token: &str) -> Option<SelectItem> {
    if token.is_empty() {
        return None;
    }
    if token == "*" {
        return Some(SelectItem::Wildcard);
    }
    if let Some(open) = token.find('(') {
        if token.ends_with(')') {
            let head = token[..open].trim();
            let (alias, rel_name) = if let Some((a, r)) = head.split_once(':') {
                (Some(a.trim().to_string()), r.trim().to_string())
            } else {
                (None, head.to_string())
            };
            let inner = &token[open + 1..token.len() - 1];
            let cols: Vec<String> = inner
                .split(',')
                .map(|c| c.trim().to_string())
                .filter(|c| !c.is_empty())
                .collect();
            return Some(SelectItem::EmbeddedRelation {
                relation_name: rel_name,
                alias,
                columns: if cols.is_empty() {
                    vec!["*".to_string()]
                } else {
                    cols
                },
            });
        }
    }
    if let Some((alias, col)) = token.split_once(':') {
        return Some(SelectItem::Column {
            name: col.trim().to_string(),
            alias: Some(alias.trim().to_string()),
        });
    }
    Some(SelectItem::Column {
        name: token.to_string(),
        alias: None,
    })
}

fn parse_filter_op(val: &str) -> Option<FilterOp> {
    let (op_str, operand) = val.split_once('.')?;
    match op_str {
        "eq" => Some(FilterOp::Eq(operand.to_string())),
        "neq" => Some(FilterOp::Neq(operand.to_string())),
        "gt" => Some(FilterOp::Gt(operand.to_string())),
        "gte" => Some(FilterOp::Gte(operand.to_string())),
        "lt" => Some(FilterOp::Lt(operand.to_string())),
        "lte" => Some(FilterOp::Lte(operand.to_string())),
        "like" => Some(FilterOp::Like(operand.replace('*', "%"))),
        "ilike" => Some(FilterOp::ILike(operand.replace('*', "%"))),
        "is" => Some(FilterOp::Is(operand.to_ascii_uppercase())),
        "in" => {
            let inner = operand.trim_start_matches('(').trim_end_matches(')');
            let list = inner
                .split(',')
                .map(|s| s.trim().trim_matches('"').trim_matches('\'').to_string())
                .filter(|s| !s.is_empty())
                .collect();
            Some(FilterOp::In(list))
        }
        _ => None,
    }
}

/// Compiles a PostgREST `GET /:table?...` request into a single PostgreSQL JSON-aggregating SQL statement.
pub fn compile_get_sql(
    catalog: &CatalogSnapshot,
    default_schema: &str,
    table_name: &str,
    query: &ParsedRestQuery,
    max_rows: usize,
) -> Result<String> {
    let schema = catalog
        .get_table(table_name)
        .map(|t| t.schema.as_str())
        .unwrap_or(default_schema);

    let mut select_exprs = Vec::new();
    for item in &query.select {
        match item {
            SelectItem::Wildcard => {
                if let Some(tbl) = catalog.get_table(table_name) {
                    for col in &tbl.columns {
                        select_exprs.push(format!("_base.{}", quote_ident(&col.name)));
                    }
                } else {
                    select_exprs.push("_base.*".to_string());
                }
            }
            SelectItem::Column { name: col, alias } => {
                validate_column_if_known(catalog, table_name, col)?;
                if let Some(a) = alias {
                    select_exprs.push(format!("_base.{} AS {}", quote_ident(col), quote_ident(a)));
                } else {
                    select_exprs.push(format!("_base.{}", quote_ident(col)));
                }
            }
            SelectItem::EmbeddedRelation {
                relation_name,
                alias,
                columns,
            } => {
                let join = catalog
                    .resolve_relationship(table_name, relation_name)
                    .ok_or_else(|| {
                        anyhow!(
                            "Could not find foreign-key relationship between '{}' and '{}'",
                            table_name,
                            relation_name
                        )
                    })?;

                let rel_cols = if columns.len() == 1 && columns[0] == "*" {
                    "*".to_string()
                } else {
                    columns
                        .iter()
                        .map(|c| quote_ident(c))
                        .collect::<Vec<_>>()
                        .join(", ")
                };

                let out_alias = alias.as_deref().unwrap_or(relation_name.as_str());
                match join.cardinality {
                    JoinCardinality::ManyToOne => {
                        select_exprs.push(format!(
                            "(SELECT row_to_json(_rel) FROM (SELECT {} FROM {}.{} WHERE {}.{} = _base.{} LIMIT 1) _rel) AS {}",
                            rel_cols,
                            quote_ident(&join.child_schema),
                            quote_ident(&join.child_table),
                            quote_ident(&join.child_table),
                            quote_ident(&join.child_column),
                            quote_ident(&join.parent_column),
                            quote_ident(out_alias)
                        ));
                    }
                    JoinCardinality::OneToMany => {
                        select_exprs.push(format!(
                            "(SELECT COALESCE(json_agg(row_to_json(_rel)), '[]'::json) FROM (SELECT {} FROM {}.{} WHERE {}.{} = _base.{}) _rel) AS {}",
                            rel_cols,
                            quote_ident(&join.child_schema),
                            quote_ident(&join.child_table),
                            quote_ident(&join.child_table),
                            quote_ident(&join.child_column),
                            quote_ident(&join.parent_column),
                            quote_ident(out_alias)
                        ));
                    }
                }
            }
        }
    }

    let where_clause = compile_where_clause(catalog, table_name, "_base", &query.filters)?;
    let order_clause = compile_order_clause(catalog, table_name, "_base", &query.order)?;
    let limit = query.limit.unwrap_or(max_rows).min(max_rows);
    let offset_clause = query
        .offset
        .map(|o| format!(" OFFSET {}", o))
        .unwrap_or_default();

    Ok(format!(
        "SELECT COALESCE(json_agg(row_to_json(_t)), '[]'::json)::text FROM (SELECT {} FROM {}.{} AS _base{}{}{} LIMIT {}{}) _t",
        select_exprs.join(", "),
        quote_ident(schema),
        quote_ident(table_name),
        where_clause,
        order_clause,
        "",
        limit,
        offset_clause
    ))
}

/// Compiles a PostgREST `POST /:table` JSON payload (object or array of objects) into an `INSERT` statement
/// with optional `ON CONFLICT DO UPDATE` (`upsert = true`) and JSON array return.
pub fn compile_insert_sql(
    catalog: &CatalogSnapshot,
    default_schema: &str,
    table_name: &str,
    body: &Value,
    upsert: bool,
) -> Result<String> {
    let rows = match body {
        Value::Object(map) => vec![map],
        Value::Array(arr) => {
            let mut list = Vec::with_capacity(arr.len());
            for item in arr {
                let map = item
                    .as_object()
                    .ok_or_else(|| anyhow!("POST array elements must be JSON objects"))?;
                list.push(map);
            }
            list
        }
        _ => return Err(anyhow!("POST body must be a JSON object or array of objects")),
    };

    if rows.is_empty() {
        return Err(anyhow!("POST body cannot be empty"));
    }

    let schema = catalog
        .get_table(table_name)
        .map(|t| t.schema.as_str())
        .unwrap_or(default_schema);

    let mut columns: Vec<String> = rows[0].keys().cloned().collect();
    columns.sort();
    for col in &columns {
        validate_column_if_known(catalog, table_name, col)?;
    }

    let quoted_cols = columns
        .iter()
        .map(|c| quote_ident(c))
        .collect::<Vec<_>>()
        .join(", ");

    let mut value_tuples = Vec::with_capacity(rows.len());
    for row in &rows {
        let mut vals = Vec::with_capacity(columns.len());
        for col in &columns {
            let v = row.get(col).unwrap_or(&Value::Null);
            vals.push(json_value_to_sql_literal(v));
        }
        value_tuples.push(format!("({})", vals.join(", ")));
    }

    let conflict_clause = if upsert {
        let pks = catalog
            .get_table(table_name)
            .map(|t| t.primary_keys.clone())
            .filter(|pks| !pks.is_empty())
            .unwrap_or_else(|| vec!["id".to_string()]);
        let pk_list = pks
            .iter()
            .map(|k| quote_ident(k))
            .collect::<Vec<_>>()
            .join(", ");
        let updates: Vec<String> = columns
            .iter()
            .filter(|c| !pks.contains(c))
            .map(|c| format!("{} = EXCLUDED.{}", quote_ident(c), quote_ident(c)))
            .collect();
        if updates.is_empty() {
            format!(" ON CONFLICT ({}) DO NOTHING", pk_list)
        } else {
            format!(
                " ON CONFLICT ({}) DO UPDATE SET {}",
                pk_list,
                updates.join(", ")
            )
        }
    } else {
        String::new()
    };

    Ok(format!(
        "WITH _ins AS (INSERT INTO {}.{} ({}) VALUES {}{} RETURNING *) SELECT COALESCE(json_agg(row_to_json(_ins)), '[]'::json)::text FROM _ins",
        quote_ident(schema),
        quote_ident(table_name),
        quoted_cols,
        value_tuples.join(", "),
        conflict_clause
    ))
}

/// Compiles a PostgREST `PATCH /:table?...` JSON update into a parameterized `UPDATE ... RETURNING` query.
pub fn compile_patch_sql(
    catalog: &CatalogSnapshot,
    default_schema: &str,
    table_name: &str,
    filters: &[ColumnFilter],
    body: &Value,
) -> Result<String> {
    let obj = body
        .as_object()
        .ok_or_else(|| anyhow!("PATCH body must be a JSON object"))?;
    if obj.is_empty() {
        return Err(anyhow!("PATCH body cannot be empty"));
    }

    let schema = catalog
        .get_table(table_name)
        .map(|t| t.schema.as_str())
        .unwrap_or(default_schema);

    let mut assignments = Vec::with_capacity(obj.len());
    for (k, v) in obj {
        validate_column_if_known(catalog, table_name, k)?;
        assignments.push(format!("{} = {}", quote_ident(k), json_value_to_sql_literal(v)));
    }

    let where_clause = compile_where_clause(catalog, table_name, table_name, filters)?;

    Ok(format!(
        "WITH _upd AS (UPDATE {}.{} SET {}{} RETURNING *) SELECT COALESCE(json_agg(row_to_json(_upd)), '[]'::json)::text FROM _upd",
        quote_ident(schema),
        quote_ident(table_name),
        assignments.join(", "),
        where_clause
    ))
}

/// Compiles a PostgREST `DELETE /:table?...` into a `DELETE ... RETURNING` query.
pub fn compile_delete_sql(
    catalog: &CatalogSnapshot,
    default_schema: &str,
    table_name: &str,
    filters: &[ColumnFilter],
) -> Result<String> {
    let schema = catalog
        .get_table(table_name)
        .map(|t| t.schema.as_str())
        .unwrap_or(default_schema);
    let where_clause = compile_where_clause(catalog, table_name, table_name, filters)?;

    Ok(format!(
        "WITH _del AS (DELETE FROM {}.{}{}{} RETURNING *) SELECT COALESCE(json_agg(row_to_json(_del)), '[]'::json)::text FROM _del",
        quote_ident(schema),
        quote_ident(table_name),
        "",
        where_clause
    ))
}

/// Compiles a PostgREST `POST /rpc/:proc_name` invocation.
pub fn compile_rpc_sql(
    catalog: &CatalogSnapshot,
    default_schema: &str,
    proc_name: &str,
    body: &Value,
) -> Result<String> {
    let schema = catalog
        .procedures
        .get(proc_name)
        .map(|p| p.schema.as_str())
        .unwrap_or(default_schema);

    let mut named_args = Vec::new();
    if let Some(obj) = body.as_object() {
        for (k, v) in obj {
            named_args.push(format!(
                "{} := {}",
                quote_ident(k),
                json_value_to_sql_literal(v)
            ));
        }
    }

    Ok(format!(
        "SELECT COALESCE(json_agg(row_to_json(_rpc)), '[]'::json)::text FROM {}.{}({}) _rpc",
        quote_ident(schema),
        quote_ident(proc_name),
        named_args.join(", ")
    ))
}

const DENIED_PRIVILEGED_ROLES: &[&str] = &[
    "postgres",
    "rds_superuser",
    "rdsadmin",
    "supabase_admin",
    "cloudsqlsuperuser",
    "azure_pg_admin",
];

fn is_denied_role(role: &str) -> bool {
    let lower = role.trim().to_ascii_lowercase();
    DENIED_PRIVILEGED_ROLES.iter().any(|&r| r == lower)
}

/// Extracts PostgreSQL RLS session variables (`request.jwt.claims`, `role`, `request.spectra.user_id`)
/// from standard `Authorization: Bearer <jwt>` and optional `x-spectra-*` headers.
pub fn extract_rls_local_settings(
    headers: &HeaderMap,
    cfg: &RestConfig,
) -> Vec<(String, String)> {
    let mut settings = Vec::new();
    let mut role_set = false;

    if let Some(auth_val) = headers.get("authorization").and_then(|v| v.to_str().ok()) {
        if let Some(token) = auth_val
            .strip_prefix("Bearer ")
            .or_else(|| auth_val.strip_prefix("bearer "))
        {
            if let Some(claims_json) = decode_jwt_payload(token.trim(), &cfg.jwt_secret) {
                if let Ok(val) = serde_json::from_str::<Value>(&claims_json) {
                    if let Some(role) = val.get("role").and_then(|r| r.as_str()) {
                        if is_denied_role(role) {
                            spectrapg_observe::security::PgSecurityDetections::global()
                                .record_rest_denied_role(role);
                        } else {
                            settings.push(("role".to_string(), role.to_string()));
                            role_set = true;
                        }
                    }
                }
                settings.push(("request.jwt.claims".to_string(), claims_json));
            }
        }
    }

    if let Some(spectra_role) = headers.get("x-spectra-role").and_then(|v| v.to_str().ok()) {
        if !role_set && !spectra_role.is_empty() {
            if is_denied_role(spectra_role) {
                spectrapg_observe::security::PgSecurityDetections::global()
                    .record_rest_denied_role(spectra_role);
            } else {
                settings.push(("role".to_string(), spectra_role.to_string()));
                role_set = true;
            }
        }
    }

    if let Some(spectra_uid) = headers
        .get("x-spectra-user-id")
        .and_then(|v| v.to_str().ok())
    {
        if !spectra_uid.is_empty() {
            settings.push((
                "request.spectra.user_id".to_string(),
                spectra_uid.to_string(),
            ));
        }
    }

    if !role_set && !cfg.anon_role.is_empty() {
        settings.push(("role".to_string(), cfg.anon_role.clone()));
    }

    settings
}

/// Generates an OpenAPI 3.1 JSON specification from the live `CatalogSnapshot`.
pub fn generate_openapi_spec(catalog: &CatalogSnapshot) -> Value {
    let mut paths = serde_json::Map::new();
    let mut schemas = serde_json::Map::new();

    let mut seen_tables = Vec::new();
    for tbl in catalog.tables.values() {
        if tbl.schema != catalog.default_schema || seen_tables.contains(&tbl.name) {
            continue;
        }
        seen_tables.push(tbl.name.clone());

        let mut props = serde_json::Map::new();
        for col in &tbl.columns {
            props.insert(
                col.name.clone(),
                json!({
                    "type": pg_type_to_openapi(&col.type_name),
                    "nullable": col.is_nullable,
                    "format": col.type_name
                }),
            );
        }
        schemas.insert(
            tbl.name.clone(),
            json!({
                "type": "object",
                "properties": props
            }),
        );

        paths.insert(
            format!("/{}", tbl.name),
            json!({
                "get": {
                    "summary": format!("List or filter rows from {}", tbl.name),
                    "responses": {
                        "200": { "description": "JSON array of matching records" }
                    }
                },
                "post": {
                    "summary": format!("Insert or upsert rows into {}", tbl.name),
                    "responses": {
                        "201": { "description": "Inserted records" }
                    }
                },
                "patch": {
                    "summary": format!("Update rows in {}", tbl.name),
                    "responses": {
                        "200": { "description": "Updated records" }
                    }
                },
                "delete": {
                    "summary": format!("Delete rows from {}", tbl.name),
                    "responses": {
                        "200": { "description": "Deleted records" }
                    }
                }
            }),
        );
    }

    for proc_def in catalog.procedures.values() {
        if proc_def.schema == catalog.default_schema {
            paths.insert(
                format!("/rpc/{}", proc_def.name),
                json!({
                    "post": {
                        "summary": format!("Invoke PostgreSQL function {}", proc_def.name),
                        "responses": {
                            "200": { "description": "RPC JSON result" }
                        }
                    }
                }),
            );
        }
    }

    json!({
        "openapi": "3.1.0",
        "info": {
            "title": "SpectraPG Automated PostgREST API",
            "version": "0.1.0",
            "description": "Zero-touch PostgREST-compatible CRUD & RPC API powered directly by SpectraPG's transaction pool and live catalog cache."
        },
        "paths": paths,
        "components": {
            "schemas": schemas
        }
    })
}

/// Isolated PostgREST target for a single configured database.
///
/// Each database carries its own `TransactionPool`, `CatalogCache`, and `RestConfig`
/// (`jwt_secret`, `anon_role`, `db_schema`, `max_rows`), ensuring zero shared auth or schema state.
#[derive(Clone)]
pub struct RestDatabaseTarget {
    pub pool: Arc<TransactionPool>,
    pub catalog: CatalogCache,
    pub config: Arc<RestConfig>,
    pub enabled: bool,
}

/// Strict multi-database PostgREST handler on `:3000`.
///
/// There is no default database and no `/<table>` fallback. Every request MUST explicitly identify
/// its target database via either:
/// - Path prefix `/db/<name>/...` (e.g. `GET /db/db_a/orders`, `POST /db/db_a/rpc/fn`, `GET /db/db_a/openapi.json`), or
/// - Header `X-Spectra-Database: <name>`.
///
/// Missing database selection returns `400 Bad Request`; unknown databases or databases with
/// `enable_rest = false` return `404 Not Found`.
pub async fn handle_rest_request_routed(
    req: Request<hyper::body::Incoming>,
    targets: Arc<BTreeMap<String, RestDatabaseTarget>>,
) -> Result<Response<Full<Bytes>>, std::convert::Infallible> {
    let raw_path = req.uri().path().trim_matches('/').to_string();
    let header_db = req
        .headers()
        .get("x-spectra-database")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());

    let (db_name, inner_path) = if let Some(after_db) = raw_path.strip_prefix("db/") {
        let (db_seg, rest) = after_db.split_once('/').unwrap_or((after_db, ""));
        if db_seg.is_empty() {
            return Ok(diagnostic_json_response(
                spectrapg_diagnostics::PG_CFG_0004
                    .envelope("Explicit database name required in /db/<name>/... path"),
            ));
        }
        (db_seg.to_string(), rest.trim_matches('/').to_string())
    } else if raw_path == "db" {
        return Ok(diagnostic_json_response(
            spectrapg_diagnostics::PG_CFG_0004
                .envelope("Explicit database name required in /db/<name>/... path"),
        ));
    } else if let Some(hdb) = header_db {
        (hdb, raw_path)
    } else {
        return Ok(diagnostic_json_response(
            spectrapg_diagnostics::PG_CFG_0004.envelope(
                "Explicit database required via /db/<name>/... path prefix or X-Spectra-Database header",
            ),
        ));
    };

    let Some(target) = targets.get(&db_name) else {
        return Ok(diagnostic_json_response(
            spectrapg_diagnostics::PG_REQ_0003
                .envelope(format!("Database '{}' is not configured", db_name))
                .with_context(json!({ "database": db_name })),
        ));
    };

    if !target.enabled {
        return Ok(error_json_response(
            StatusCode::NOT_FOUND,
            &format!("PostgREST is disabled for database '{}'", db_name),
        ));
    }

    handle_rest_request_with_path(
        req,
        inner_path,
        target.pool.clone(),
        target.catalog.clone(),
        target.config.clone(),
    )
    .await
}

/// Handles an incoming HTTP request on the `:3000` PostgREST endpoint against a single pool.
pub async fn handle_rest_request(
    req: Request<hyper::body::Incoming>,
    pool: Arc<TransactionPool>,
    catalog_cache: CatalogCache,
    cfg: Arc<RestConfig>,
) -> Result<Response<Full<Bytes>>, std::convert::Infallible> {
    let path = req.uri().path().trim_matches('/').to_string();
    handle_rest_request_with_path(req, path, pool, catalog_cache, cfg).await
}

async fn handle_rest_request_with_path(
    req: Request<hyper::body::Incoming>,
    path: String,
    pool: Arc<TransactionPool>,
    catalog_cache: CatalogCache,
    cfg: Arc<RestConfig>,
) -> Result<Response<Full<Bytes>>, std::convert::Infallible> {
    let method = req.method().clone();
    let query_str = req.uri().query().unwrap_or("").to_string();
    let headers = req.headers().clone();

    // If a per-database JWT secret is configured and a Bearer token was supplied, strictly verify it
    if !cfg.jwt_secret.is_empty() {
        if let Some(auth_val) = headers.get("authorization").and_then(|v| v.to_str().ok()) {
            if let Some(token) = auth_val
                .strip_prefix("Bearer ")
                .or_else(|| auth_val.strip_prefix("bearer "))
            {
                if decode_jwt_payload(token.trim(), &cfg.jwt_secret).is_none() {
                    return Ok(diagnostic_json_response(
                        spectrapg_diagnostics::PG_CFG_0006
                            .envelope("Invalid JWT signature or malformed Bearer token"),
                    ));
                }
            }
        }
    }

    let catalog = catalog_cache.snapshot();

    if method == Method::GET && (path.is_empty() || path == "openapi.json") {
        let spec = generate_openapi_spec(&catalog);
        return Ok(json_response(
            StatusCode::OK,
            serde_json::to_vec_pretty(&spec).unwrap_or_default(),
        ));
    }

    let body_bytes = match req.into_body().collect().await {
        Ok(collected) => collected.to_bytes(),
        Err(e) => {
            return Ok(error_json_response(
                StatusCode::BAD_REQUEST,
                &format!("Failed to read HTTP body: {}", e),
            ));
        }
    };

    let prefer_header = headers
        .get("prefer")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let is_upsert = prefer_header.contains("resolution=merge-duplicates");

    let sql_result = if let Some(proc_name) = path.strip_prefix("rpc/") {
        if method != Method::POST {
            return Ok(error_json_response(
                StatusCode::METHOD_NOT_ALLOWED,
                "RPC endpoints require POST",
            ));
        }
        let payload = if body_bytes.is_empty() {
            json!({})
        } else {
            match serde_json::from_slice::<Value>(&body_bytes) {
                Ok(v) => v,
                Err(e) => {
                    return Ok(error_json_response(
                        StatusCode::BAD_REQUEST,
                        &format!("Invalid JSON body: {}", e),
                    ));
                }
            }
        };
        compile_rpc_sql(&catalog, &cfg.db_schema, proc_name, &payload)
    } else {
        let table_name = &path;
        let parsed_query = parse_postgrest_query(&query_str);
        match method {
            Method::GET => compile_get_sql(
                &catalog,
                &cfg.db_schema,
                table_name,
                &parsed_query,
                cfg.max_rows,
            ),
            Method::POST => {
                let payload = match serde_json::from_slice::<Value>(&body_bytes) {
                    Ok(v) => v,
                    Err(e) => {
                        return Ok(error_json_response(
                            StatusCode::BAD_REQUEST,
                            &format!("Invalid JSON body: {}", e),
                        ));
                    }
                };
                compile_insert_sql(&catalog, &cfg.db_schema, table_name, &payload, is_upsert)
            }
            Method::PATCH => {
                let payload = match serde_json::from_slice::<Value>(&body_bytes) {
                    Ok(v) => v,
                    Err(e) => {
                        return Ok(error_json_response(
                            StatusCode::BAD_REQUEST,
                            &format!("Invalid JSON body: {}", e),
                        ));
                    }
                };
                compile_patch_sql(
                    &catalog,
                    &cfg.db_schema,
                    table_name,
                    &parsed_query.filters,
                    &payload,
                )
            }
            Method::DELETE => compile_delete_sql(
                &catalog,
                &cfg.db_schema,
                table_name,
                &parsed_query.filters,
            ),
            _ => {
                return Ok(error_json_response(
                    StatusCode::METHOD_NOT_ALLOWED,
                    "Unsupported HTTP method",
                ));
            }
        }
    };

    let sql = match sql_result {
        Ok(s) => s,
        Err(e) => {
            return Ok(diagnostic_json_response(
                spectrapg_diagnostics::PG_REQ_0001
                    .envelope(e.to_string())
                    .with_context(json!({ "path": path })),
            ));
        }
    };

    let rls_owned = extract_rls_local_settings(&headers, &cfg);
    let rls_refs: Vec<(&str, &str)> = rls_owned
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect();

    match pool.execute_direct_sql(&rls_refs, &sql).await {
        Ok(rows) => {
            if prefer_header.contains("return=minimal") {
                return Ok(json_response(StatusCode::NO_CONTENT, Vec::new()));
            }
            let json_str = rows
                .first()
                .and_then(|r| r.first())
                .and_then(|c| c.clone())
                .unwrap_or_else(|| "[]".to_string());

            let accept_header = headers
                .get("accept")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("");
            if accept_header.contains("application/vnd.pgrst.object+json") {
                if let Ok(Value::Array(arr)) = serde_json::from_str::<Value>(&json_str) {
                    if arr.len() == 1 {
                        return Ok(json_response(
                            StatusCode::OK,
                            serde_json::to_vec(&arr[0]).unwrap_or_default(),
                        ));
                    } else {
                        return Ok(error_json_response(
                            StatusCode::NOT_ACCEPTABLE,
                            "JSON object requested, multiple (or no) rows returned",
                        ));
                    }
                }
            }

            let status = if method == Method::POST && !path.starts_with("rpc/") {
                StatusCode::CREATED
            } else {
                StatusCode::OK
            };
            Ok(json_response(status, json_str.into_bytes()))
        }
        Err(e) => Ok(translate_pg_execution_error(&e.to_string())),
    }
}

fn compile_where_clause(
    catalog: &CatalogSnapshot,
    table_name: &str,
    alias: &str,
    filters: &[ColumnFilter],
) -> Result<String> {
    if filters.is_empty() {
        return Ok(String::new());
    }
    let mut predicates = Vec::with_capacity(filters.len());
    for f in filters {
        validate_column_if_known(catalog, table_name, &f.column)?;
        let col_ref = format!("{}.{}", quote_ident(alias), quote_ident(&f.column));
        let pred = match &f.op {
            FilterOp::Eq(v) => format!("{} = {}", col_ref, scalar_to_sql_literal(v)),
            FilterOp::Neq(v) => format!("{} <> {}", col_ref, scalar_to_sql_literal(v)),
            FilterOp::Gt(v) => format!("{} > {}", col_ref, scalar_to_sql_literal(v)),
            FilterOp::Gte(v) => format!("{} >= {}", col_ref, scalar_to_sql_literal(v)),
            FilterOp::Lt(v) => format!("{} < {}", col_ref, scalar_to_sql_literal(v)),
            FilterOp::Lte(v) => format!("{} <= {}", col_ref, scalar_to_sql_literal(v)),
            FilterOp::Like(v) => format!("{} LIKE {}", col_ref, escape_sql_string(v)),
            FilterOp::ILike(v) => format!("{} ILIKE {}", col_ref, escape_sql_string(v)),
            FilterOp::Is(v) => match v.as_str() {
                "NULL" => format!("{} IS NULL", col_ref),
                "NOT_NULL" | "NOTNULL" => format!("{} IS NOT NULL", col_ref),
                "TRUE" => format!("{} IS TRUE", col_ref),
                "FALSE" => format!("{} IS FALSE", col_ref),
                _ => return Err(anyhow!("Unsupported IS filter value: {}", v)),
            },
            FilterOp::In(vals) => {
                if vals.is_empty() {
                    "FALSE".to_string()
                } else {
                    let list = vals
                        .iter()
                        .map(|v| scalar_to_sql_literal(v))
                        .collect::<Vec<_>>()
                        .join(", ");
                    format!("{} IN ({})", col_ref, list)
                }
            }
        };
        predicates.push(pred);
    }
    Ok(format!(" WHERE {}", predicates.join(" AND ")))
}

fn compile_order_clause(
    catalog: &CatalogSnapshot,
    table_name: &str,
    alias: &str,
    orders: &[OrderSpec],
) -> Result<String> {
    if orders.is_empty() {
        return Ok(String::new());
    }
    let mut parts = Vec::with_capacity(orders.len());
    for o in orders {
        validate_column_if_known(catalog, table_name, &o.column)?;
        let dir = if o.descending { "DESC" } else { "ASC" };
        let nulls = match o.nulls_last {
            Some(true) => " NULLS LAST",
            Some(false) => " NULLS FIRST",
            None => "",
        };
        parts.push(format!(
            "{}.{} {}{}",
            quote_ident(alias),
            quote_ident(&o.column),
            dir,
            nulls
        ));
    }
    Ok(format!(" ORDER BY {}", parts.join(", ")))
}

fn validate_column_if_known(
    catalog: &CatalogSnapshot,
    table_name: &str,
    col_name: &str,
) -> Result<()> {
    if let Some(TableSchema { columns, .. }) = catalog.get_table(table_name) {
        if !columns.is_empty() && !columns.iter().any(|c| c.name == col_name) {
            return Err(anyhow!(
                "Column '{}' does not exist on table '{}'",
                col_name,
                table_name
            ));
        }
    }
    Ok(())
}

fn quote_ident(ident: &str) -> String {
    if ident == "_base" || ident == "_t" || ident == "_rel" {
        return ident.to_string();
    }
    format!("\"{}\"", ident.replace('"', "\"\""))
}

fn escape_sql_string(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

fn scalar_to_sql_literal(s: &str) -> String {
    if s.eq_ignore_ascii_case("true") {
        return "TRUE".to_string();
    }
    if s.eq_ignore_ascii_case("false") {
        return "FALSE".to_string();
    }
    if s.parse::<i64>().is_ok() || s.parse::<f64>().is_ok() {
        return s.to_string();
    }
    escape_sql_string(s)
}

fn json_value_to_sql_literal(v: &Value) -> String {
    match v {
        Value::Null => "NULL".to_string(),
        Value::Bool(b) => if *b { "TRUE" } else { "FALSE" }.to_string(),
        Value::Number(n) => n.to_string(),
        Value::String(s) => escape_sql_string(s),
        Value::Array(_) | Value::Object(_) => format!("{}::jsonb", escape_sql_string(&v.to_string())),
    }
}

fn pg_type_to_openapi(pg_type: &str) -> &'static str {
    match pg_type {
        "bool" | "boolean" => "boolean",
        "int2" | "int4" | "int8" | "serial" | "bigserial" => "integer",
        "float4" | "float8" | "numeric" => "number",
        "json" | "jsonb" => "object",
        _ => "string",
    }
}

fn decode_jwt_payload(token: &str, jwt_secret: &str) -> Option<String> {
    let mut parts = token.split('.');
    let header_b64 = parts.next()?;
    let payload_b64 = parts.next()?;
    let sig_b64 = parts.next();

    if !jwt_secret.is_empty() {
        let sig_str = sig_b64?;
        let sig_bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(sig_str)
            .or_else(|_| base64::engine::general_purpose::URL_SAFE.decode(sig_str))
            .ok()?;
        let signing_input = format!("{}.{}", header_b64, payload_b64);
        let key = ring::hmac::Key::new(ring::hmac::HMAC_SHA256, jwt_secret.as_bytes());
        ring::hmac::verify(&key, signing_input.as_bytes(), &sig_bytes).ok()?;
    }

    let decoded = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(payload_b64)
        .or_else(|_| base64::engine::general_purpose::URL_SAFE.decode(payload_b64))
        .ok()?;
    let payload_str = String::from_utf8(decoded).ok()?;

    if let Ok(val) = serde_json::from_str::<Value>(&payload_str) {
        const CLOCK_SKEW_SECS: i64 = 60;
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs() as i64)
            .unwrap_or(0);
        if let Some(exp) = val.get("exp").and_then(|v| v.as_i64()) {
            if now > exp.saturating_add(CLOCK_SKEW_SECS) {
                spectrapg_observe::security::PgSecurityDetections::global()
                    .record_rest_expired_jwt("JWT exp claim is in the past");
                return None;
            }
        }
        if let Some(nbf) = val.get("nbf").and_then(|v| v.as_i64()) {
            if now.saturating_add(CLOCK_SKEW_SECS) < nbf {
                spectrapg_observe::security::PgSecurityDetections::global()
                    .record_rest_expired_jwt("JWT nbf claim is in the future");
                return None;
            }
        }
    }

    Some(payload_str)
}

fn url_decode(input: &str) -> String {
    let mut out = Vec::with_capacity(input.len());
    let bytes = input.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'+' {
            out.push(b' ');
            i += 1;
        } else if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let Ok(hex_str) = std::str::from_utf8(&bytes[i + 1..i + 3]) {
                if let Ok(val) = u8::from_str_radix(hex_str, 16) {
                    out.push(val);
                    i += 3;
                    continue;
                }
            }
            out.push(bytes[i]);
            i += 1;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8_lossy(&out).to_string()
}

fn json_response(status: StatusCode, body: Vec<u8>) -> Response<Full<Bytes>> {
    Response::builder()
        .status(status)
        .header("content-type", "application/json")
        .header("access-control-allow-origin", "*")
        .body(Full::new(Bytes::from(body)))
        .unwrap()
}

fn error_json_response(status: StatusCode, message: &str) -> Response<Full<Bytes>> {
    let payload = serde_json::to_vec(&json!({
        "error": message,
        "status": status.as_u16()
    }))
    .unwrap_or_default();
    json_response(status, payload)
}

fn extract_sqlstate(msg: &str) -> Option<&str> {
    let start = msg.find('[')? + 1;
    let end = msg[start..].find(']')? + start;
    let code = &msg[start..end];
    if code.len() == 5 && code.chars().all(|c| c.is_ascii_alphanumeric()) {
        Some(code)
    } else {
        None
    }
}

fn translate_pg_execution_error(msg: &str) -> Response<Full<Bytes>> {
    let sqlstate = extract_sqlstate(msg);
    let (def, status_override) = match sqlstate {
        Some(s) if s.starts_with("23") => (&spectrapg_diagnostics::PG_RUN_0002, Some(409)),
        Some("42501") => (&spectrapg_diagnostics::PG_RUN_0003, Some(403)),
        Some("42P01") | Some("42703") | Some("42883") => {
            (&spectrapg_diagnostics::PG_RUN_0004, Some(404))
        }
        Some("57014") => (&spectrapg_diagnostics::PG_RUN_0005, Some(504)),
        Some(s) if s == "53300" || s.starts_with("08") => {
            (&spectrapg_diagnostics::PG_RUN_0001, Some(503))
        }
        _ if msg.to_ascii_lowercase().contains("pool")
            || msg.to_ascii_lowercase().contains("semaphore")
            || msg.to_ascii_lowercase().contains("connect") =>
        {
            (&spectrapg_diagnostics::PG_RUN_0001, Some(503))
        }
        _ => (&spectrapg_diagnostics::PG_RUN_0005, Some(500)),
    };
    let mut env = def
        .envelope(msg)
        .with_context(json!({ "sqlstate": sqlstate }));
    if let Some(code) = status_override {
        env = env.with_http_status(code);
    }
    diagnostic_json_response(env)
}

fn diagnostic_json_response(
    envelope: spectrapg_diagnostics::DiagnosticEnvelope,
) -> Response<Full<Bytes>> {
    let trace_id = uuid::Uuid::now_v7().to_string();
    let with_trace = envelope.with_trace_id(trace_id.clone());
    let status = StatusCode::from_u16(with_trace.http_status())
        .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    let payload = serde_json::to_vec(&with_trace.to_json()).unwrap_or_default();
    Response::builder()
        .status(status)
        .header("content-type", "application/json")
        .header("access-control-allow-origin", "*")
        .header(
            spectrapg_diagnostics::HEADER_DIAGNOSTIC_SCHEMA,
            spectrapg_diagnostics::DIAGNOSTIC_ENVELOPE_SCHEMA,
        )
        .header(spectrapg_diagnostics::HEADER_ERROR_CODE, with_trace.code())
        .header(spectrapg_diagnostics::HEADER_TRACE_ID, trace_id)
        .body(Full::new(Bytes::from(payload)))
        .unwrap_or_else(|_| Response::new(Full::new(Bytes::new())))
}

#[cfg(test)]
mod tests {
    use super::*;
    use spectrapg_catalog::{ColumnSchema, ForeignKeyEdge};
    use spectrapg_protocol::{OID_INT8, OID_TEXT, OID_UUID};

    fn test_catalog() -> CatalogSnapshot {
        let mut snap = CatalogSnapshot::with_builtin_types("public");
        snap.insert_table(TableSchema {
            oid: 100,
            schema: "public".to_string(),
            name: "users".to_string(),
            is_view: false,
            columns: vec![
                ColumnSchema {
                    name: "id".to_string(),
                    attr_num: 1,
                    type_oid: OID_UUID,
                    type_name: "uuid".to_string(),
                    is_nullable: false,
                    has_default: true,
                    is_primary_key: true,
                },
                ColumnSchema {
                    name: "email".to_string(),
                    attr_num: 2,
                    type_oid: OID_TEXT,
                    type_name: "text".to_string(),
                    is_nullable: false,
                    has_default: false,
                    is_primary_key: false,
                },
            ],
            primary_keys: vec!["id".to_string()],
            foreign_keys: vec![],
        });

        snap.insert_table(TableSchema {
            oid: 101,
            schema: "public".to_string(),
            name: "orders".to_string(),
            is_view: false,
            columns: vec![
                ColumnSchema {
                    name: "id".to_string(),
                    attr_num: 1,
                    type_oid: OID_INT8,
                    type_name: "int8".to_string(),
                    is_nullable: false,
                    has_default: true,
                    is_primary_key: true,
                },
                ColumnSchema {
                    name: "user_id".to_string(),
                    attr_num: 2,
                    type_oid: OID_UUID,
                    type_name: "uuid".to_string(),
                    is_nullable: false,
                    has_default: false,
                    is_primary_key: false,
                },
                ColumnSchema {
                    name: "total_cents".to_string(),
                    attr_num: 3,
                    type_oid: OID_INT8,
                    type_name: "int8".to_string(),
                    is_nullable: false,
                    has_default: false,
                    is_primary_key: false,
                },
            ],
            primary_keys: vec!["id".to_string()],
            foreign_keys: vec![ForeignKeyEdge {
                constraint_name: "orders_user_id_fkey".to_string(),
                source_schema: "public".to_string(),
                source_table: "orders".to_string(),
                source_column: "user_id".to_string(),
                target_schema: "public".to_string(),
                target_table: "users".to_string(),
                target_column: "id".to_string(),
            }],
        });
        snap
    }

    #[test]
    fn test_postgrest_select_and_fk_embedding_sql_compilation() {
        let cat = test_catalog();
        let q = parse_postgrest_query(
            "select=id,total_cents,users(id,email)&total_cents=gte.5000&order=id.desc&limit=10",
        );
        let sql = compile_get_sql(&cat, "public", "orders", &q, 1000).unwrap();
        assert!(sql.contains("SELECT row_to_json(_rel) FROM (SELECT \"id\", \"email\" FROM \"public\".\"users\" WHERE \"users\".\"id\" = _base.\"user_id\" LIMIT 1)"));
        assert!(sql.contains("WHERE _base.\"total_cents\" >= 5000"));
        assert!(sql.contains("ORDER BY _base.\"id\" DESC"));
        assert!(sql.contains("LIMIT 10"));
    }

    #[test]
    fn test_postgrest_upsert_and_openapi_generation() {
        let cat = test_catalog();
        let body = json!({
            "id": 42,
            "user_id": "550e8400-e29b-41d4-a716-446655440000",
            "total_cents": 9900
        });
        let ins_sql = compile_insert_sql(&cat, "public", "orders", &body, true).unwrap();
        assert!(ins_sql.contains("ON CONFLICT (\"id\") DO UPDATE SET"));

        let openapi = generate_openapi_spec(&cat);
        assert!(openapi["paths"]["/orders"]["get"].is_object());
        assert!(openapi["paths"]["/users"]["post"].is_object());
    }

    #[test]
    fn test_postgrest_column_and_relation_aliasing_and_rpc() {
        let cat = test_catalog();
        let q = parse_postgrest_query("select=order_id:id,customer:users(*)&id=in.(1,2,3)");
        let sql = compile_get_sql(&cat, "public", "orders", &q, 100).unwrap();
        assert!(sql.contains("_base.\"id\" AS \"order_id\""));
        assert!(sql.contains("SELECT * FROM \"public\".\"users\" WHERE \"users\".\"id\" = _base.\"user_id\" LIMIT 1) _rel) AS \"customer\""));
        assert!(sql.contains("_base.\"id\" IN (1, 2, 3)"));

        // PATCH & DELETE compilation
        let patch_sql = compile_patch_sql(
            &cat,
            "public",
            "orders",
            &q.filters,
            &json!({ "total_cents": 12500 }),
        )
        .unwrap();
        assert!(patch_sql.contains("UPDATE \"public\".\"orders\" SET \"total_cents\" = 12500 WHERE \"orders\".\"id\" IN (1, 2, 3)"));

        let del_sql = compile_delete_sql(&cat, "public", "orders", &q.filters).unwrap();
        assert!(del_sql.contains("DELETE FROM \"public\".\"orders\" WHERE \"orders\".\"id\" IN (1, 2, 3) RETURNING *"));

        // RPC compilation
        let rpc_sql = compile_rpc_sql(
            &cat,
            "public",
            "calculate_tax",
            &json!({ "order_id": 42, "rate": 0.0825 }),
        )
        .unwrap();
        assert!(rpc_sql.contains("FROM \"public\".\"calculate_tax\"("));
        assert!(rpc_sql.contains("\"order_id\" := 42"));
    }

    #[test]
    fn test_jwt_hs256_rls_claim_extraction() {
        // Construct a signed HS256 JWT with secret "test-secret-key"
        let header_b64 = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(r#"{"alg":"HS256","typ":"JWT"}"#);
        let payload_b64 = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(r#"{"sub":"u-99","role":"authenticated_user"}"#);
        let signing_input = format!("{}.{}", header_b64, payload_b64);
        let key = ring::hmac::Key::new(ring::hmac::HMAC_SHA256, b"test-secret-key");
        let sig = ring::hmac::sign(&key, signing_input.as_bytes());
        let sig_b64 = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(sig.as_ref());
        let jwt = format!("{}.{}", signing_input, sig_b64);

        let mut headers = HeaderMap::new();
        headers.insert(
            "authorization",
            format!("Bearer {}", jwt).parse().unwrap(),
        );
        headers.insert("x-spectra-user-id", "u-99".parse().unwrap());

        let cfg = RestConfig {
            db_schema: "public".to_string(),
            max_rows: 1000,
            anon_role: "web_anon".to_string(),
            jwt_secret: "test-secret-key".to_string(),
        };

        let settings = extract_rls_local_settings(&headers, &cfg);
        assert!(settings.contains(&("role".to_string(), "authenticated_user".to_string())));
        assert!(settings.contains(&(
            "request.spectra.user_id".to_string(),
            "u-99".to_string()
        )));
        assert!(settings.iter().any(|(k, _)| k == "request.jwt.claims"));

        // Invalid signature with wrong secret should reject JWT claims and fall back to anon_role
        let bad_cfg = RestConfig {
            jwt_secret: "wrong-secret".to_string(),
            ..cfg
        };
        let fallback_settings = extract_rls_local_settings(&headers, &bad_cfg);
        assert!(fallback_settings.contains(&("role".to_string(), "web_anon".to_string())));
        assert!(!fallback_settings.iter().any(|(k, _)| k == "request.jwt.claims"));
    }

    fn sign_test_rest_jwt(secret: &str, payload: &Value) -> String {
        let header_b64 = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(r#"{"alg":"HS256","typ":"JWT"}"#);
        let payload_b64 = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(payload.to_string().as_bytes());
        let signing_input = format!("{}.{}", header_b64, payload_b64);
        let key = ring::hmac::Key::new(ring::hmac::HMAC_SHA256, secret.as_bytes());
        let sig = ring::hmac::sign(&key, signing_input.as_bytes());
        format!(
            "{}.{}",
            signing_input,
            base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(sig.as_ref())
        )
    }

    #[test]
    fn test_v5_expired_and_future_nbf_jwt_rejected_and_detected_pg_sec_0003() {
        let secret = "pg-v5-secret";
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;

        // 1. Expired JWT (120s in past, beyond 60s skew) -> rejected + PG-SEC-0003
        let expired_jwt = sign_test_rest_jwt(
            secret,
            &json!({ "sub": "u1", "role": "app_user", "exp": now - 120 }),
        );
        assert!(decode_jwt_payload(&expired_jwt, secret).is_none());

        // 2. Future nbf JWT (120s in future, beyond 60s skew) -> rejected + PG-SEC-0003
        let future_jwt = sign_test_rest_jwt(
            secret,
            &json!({ "sub": "u1", "role": "app_user", "nbf": now + 120, "exp": now + 600 }),
        );
        assert!(decode_jwt_payload(&future_jwt, secret).is_none());

        // 3. Valid JWT -> accepted
        let valid_jwt = sign_test_rest_jwt(
            secret,
            &json!({ "sub": "u1", "role": "app_user", "nbf": now - 10, "exp": now + 300 }),
        );
        assert!(decode_jwt_payload(&valid_jwt, secret).is_some());

        let report = spectrapg_observe::security::PgSecurityDetections::global()
            .build_report(vec![], true);
        assert!(report
            .recent_alerts
            .iter()
            .any(|a| a.diagnostic_code == "PG-SEC-0003" && a.code == "PG_REST_EXPIRED_JWT"));
    }

    #[test]
    fn test_v5_superuser_role_blocked_in_jwt_and_header_pg_sec_0004() {
        let secret = "pg-v5-role-secret";
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;

        let cfg = RestConfig {
            db_schema: "public".to_string(),
            max_rows: 1000,
            anon_role: "web_anon".to_string(),
            jwt_secret: secret.to_string(),
        };

        // 1. JWT claiming role = "postgres" must be blocked and fall back to anon_role
        let forged_jwt = sign_test_rest_jwt(
            secret,
            &json!({ "sub": "attacker", "role": "postgres", "exp": now + 300 }),
        );
        let mut h1 = HeaderMap::new();
        h1.insert("authorization", format!("Bearer {}", forged_jwt).parse().unwrap());
        let s1 = extract_rls_local_settings(&h1, &cfg);
        assert!(!s1.iter().any(|(k, v)| k == "role" && v == "postgres"));
        assert!(s1.contains(&("role".to_string(), "web_anon".to_string())));

        // 2. X-Spectra-Role: rds_superuser must also be blocked
        let mut h2 = HeaderMap::new();
        h2.insert("x-spectra-role", "rds_superuser".parse().unwrap());
        let s2 = extract_rls_local_settings(&h2, &cfg);
        assert!(!s2.iter().any(|(k, v)| k == "role" && v == "rds_superuser"));
        assert!(s2.contains(&("role".to_string(), "web_anon".to_string())));

        let report = spectrapg_observe::security::PgSecurityDetections::global()
            .build_report(vec![], true);
        assert!(report
            .recent_alerts
            .iter()
            .any(|a| a.diagnostic_code == "PG-SEC-0004" && a.code == "PG_REST_DENIED_SUPERUSER_ROLE"));
    }
}
