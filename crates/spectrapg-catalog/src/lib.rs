use anyhow::{Context, Result};
use arc_swap::ArcSwap;
use serde::{Deserialize, Serialize};
use spectrapg_protocol::{
    OID_BOOL, OID_BPCHAR, OID_BYTEA, OID_FLOAT4, OID_FLOAT8, OID_INT2, OID_INT4, OID_INT8,
    OID_JSON, OID_JSONB, OID_TEXT, OID_TIMESTAMP, OID_TIMESTAMPTZ, OID_UUID, OID_VARCHAR,
};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use parking_lot::RwLock;

/// Metadata for a PostgreSQL data type (built-in or custom enum/domain/composite).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PgTypeInfo {
    pub oid: u32,
    pub name: String,
    pub category: String,
    pub enum_labels: Vec<String>,
}

/// Column definition inside a PostgreSQL table or view.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColumnSchema {
    pub name: String,
    pub attr_num: i16,
    pub type_oid: u32,
    pub type_name: String,
    pub is_nullable: bool,
    pub has_default: bool,
    pub is_primary_key: bool,
}

/// Directed foreign-key constraint edge from `source_table.source_column` -> `target_table.target_column`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForeignKeyEdge {
    pub constraint_name: String,
    pub source_schema: String,
    pub source_table: String,
    pub source_column: String,
    pub target_schema: String,
    pub target_table: String,
    pub target_column: String,
}

/// Cardinality of a resolved join between two tables for PostgREST resource embedding.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum JoinCardinality {
    /// Source table holds a foreign key to target table (returns a single JSON object or `null`).
    ManyToOne,
    /// Target table holds a foreign key back to source table (returns a JSON array `[]`).
    OneToMany,
}

/// Resolved join path between a parent table and an embedded related resource.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResolvedJoin {
    pub cardinality: JoinCardinality,
    pub parent_table: String,
    pub parent_column: String,
    pub child_schema: String,
    pub child_table: String,
    pub child_column: String,
}

/// Complete schema definition for a table or view.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableSchema {
    pub oid: u32,
    pub schema: String,
    pub name: String,
    pub is_view: bool,
    pub columns: Vec<ColumnSchema>,
    pub primary_keys: Vec<String>,
    pub foreign_keys: Vec<ForeignKeyEdge>,
}

impl TableSchema {
    pub fn get_column(&self, name: &str) -> Option<&ColumnSchema> {
        self.columns.iter().find(|c| c.name == name)
    }
}

/// Parameter and return signature for a PostgreSQL function / stored procedure (`/rpc/:name`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProcedureSchema {
    pub oid: u32,
    pub schema: String,
    pub name: String,
    pub arg_names: Vec<String>,
    pub arg_types: Vec<String>,
    pub return_type: String,
    pub returns_set: bool,
    pub is_volatile: bool,
}

/// Immutable, lock-free snapshot of the PostgreSQL catalog.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CatalogSnapshot {
    pub default_schema: String,
    pub types_by_oid: HashMap<u32, PgTypeInfo>,
    pub tables: HashMap<String, TableSchema>,
    pub tables_by_oid: HashMap<u32, String>,
    pub procedures: HashMap<String, ProcedureSchema>,
}

impl Default for CatalogSnapshot {
    fn default() -> Self {
        Self::with_builtin_types("public")
    }
}

impl CatalogSnapshot {
    pub fn with_builtin_types(default_schema: &str) -> Self {
        let mut types_by_oid = HashMap::new();
        let builtins = [
            (OID_BOOL, "bool", "B"),
            (OID_BYTEA, "bytea", "U"),
            (OID_INT8, "int8", "N"),
            (OID_INT2, "int2", "N"),
            (OID_INT4, "int4", "N"),
            (OID_TEXT, "text", "S"),
            (OID_JSON, "json", "U"),
            (OID_FLOAT4, "float4", "N"),
            (OID_FLOAT8, "float8", "N"),
            (OID_BPCHAR, "bpchar", "S"),
            (OID_VARCHAR, "varchar", "S"),
            (OID_TIMESTAMP, "timestamp", "D"),
            (OID_TIMESTAMPTZ, "timestamptz", "D"),
            (OID_UUID, "uuid", "U"),
            (OID_JSONB, "jsonb", "U"),
        ];
        for (oid, name, cat) in builtins {
            types_by_oid.insert(
                oid,
                PgTypeInfo {
                    oid,
                    name: name.to_string(),
                    category: cat.to_string(),
                    enum_labels: Vec::new(),
                },
            );
        }

        Self {
            default_schema: default_schema.to_string(),
            types_by_oid,
            tables: HashMap::new(),
            tables_by_oid: HashMap::new(),
            procedures: HashMap::new(),
        }
    }

    /// Registers a `TableSchema` in the snapshot under both `"schema.table"` and `"table"` (if in `default_schema`).
    pub fn insert_table(&mut self, table: TableSchema) {
        let fq_name = format!("{}.{}", table.schema, table.name);
        if table.schema == self.default_schema {
            self.tables.insert(table.name.clone(), table.clone());
        }
        if table.oid != 0 {
            self.tables_by_oid.insert(table.oid, table.name.clone());
        }
        self.tables.insert(fq_name, table);
    }

    /// Registers a stored procedure / RPC function.
    pub fn insert_procedure(&mut self, proc_schema: ProcedureSchema) {
        let fq_name = format!("{}.{}", proc_schema.schema, proc_schema.name);
        if proc_schema.schema == self.default_schema {
            self.procedures
                .insert(proc_schema.name.clone(), proc_schema.clone());
        }
        self.procedures.insert(fq_name, proc_schema);
    }

    /// Looks up a table by name or `"schema.name"`.
    pub fn get_table(&self, name: &str) -> Option<&TableSchema> {
        self.tables.get(name)
    }

    /// Looks up a table name by its PostgreSQL `pg_class.oid` (used when inspecting `RowDescription`).
    pub fn get_table_by_oid(&self, oid: u32) -> Option<&TableSchema> {
        self.tables_by_oid
            .get(&oid)
            .and_then(|name| self.tables.get(name))
    }

    /// Resolves a foreign-key relationship between `parent_table` and `target_relation`
    /// (supporting both forward Many-to-One FKs and reverse One-to-Many FKs).
    pub fn resolve_relationship(
        &self,
        parent_table_name: &str,
        target_relation: &str,
    ) -> Option<ResolvedJoin> {
        let parent = self.get_table(parent_table_name)?;

        // 1. Check forward foreign keys on `parent` (ManyToOne: parent has FK pointing to target)
        for fk in &parent.foreign_keys {
            if fk.target_table == target_relation
                || fk.constraint_name == target_relation
                || fk.source_column.strip_suffix("_id") == Some(target_relation)
            {
                return Some(ResolvedJoin {
                    cardinality: JoinCardinality::ManyToOne,
                    parent_table: parent.name.clone(),
                    parent_column: fk.source_column.clone(),
                    child_schema: fk.target_schema.clone(),
                    child_table: fk.target_table.clone(),
                    child_column: fk.target_column.clone(),
                });
            }
        }

        // 2. Check reverse foreign keys on `target_relation` (OneToMany: target has FK pointing to parent)
        if let Some(child) = self.get_table(target_relation) {
            for fk in &child.foreign_keys {
                if fk.target_table == parent.name {
                    return Some(ResolvedJoin {
                        cardinality: JoinCardinality::OneToMany,
                        parent_table: parent.name.clone(),
                        parent_column: fk.target_column.clone(),
                        child_schema: child.schema.clone(),
                        child_table: child.name.clone(),
                        child_column: fk.source_column.clone(),
                    });
                }
            }
        }

        None
    }
}

/// PostgreSQL `LISTEN/NOTIFY` channel watched by `SpectraPG` for live schema cache reloads.
pub const SCHEMA_RELOAD_CHANNEL: &str = "spectrapg_schema_reload";
/// PostgREST-compatible `LISTEN/NOTIFY` channel (`NOTIFY pgrst, 'reload schema'`).
pub const PGRST_RELOAD_CHANNEL: &str = "pgrst";

/// Thread-safe, hot-reloadable catalog holder backed by `ArcSwap`.
#[derive(Clone)]
pub struct CatalogCache {
    inner: Arc<ArcSwap<CatalogSnapshot>>,
}

impl Default for CatalogCache {
    fn default() -> Self {
        Self::new(CatalogSnapshot::default())
    }
}

impl CatalogCache {
    pub fn new(initial: CatalogSnapshot) -> Self {
        Self {
            inner: Arc::new(ArcSwap::from_pointee(initial)),
        }
    }

    #[inline]
    pub fn snapshot(&self) -> Arc<CatalogSnapshot> {
        self.inner.load_full()
    }

    pub fn store(&self, next: CatalogSnapshot) {
        self.inner.store(Arc::new(next));
    }

    /// Returns true if a PostgreSQL `NotificationResponse` channel matches `spectrapg_schema_reload` or `pgrst`.
    pub fn is_reload_notification(channel: &str) -> bool {
        channel.eq_ignore_ascii_case(SCHEMA_RELOAD_CHANNEL)
            || channel.eq_ignore_ascii_case(PGRST_RELOAD_CHANNEL)
    }

    /// Spawns a background task that connects to `upstream_url`, performs initial `pg_catalog`
    /// introspection, executes `LISTEN spectrapg_schema_reload; LISTEN pgrst;`, and hot-reloads
    /// the `CatalogCache` whenever a schema reload notification arrives.
    pub fn spawn_schema_reload_watcher(&self, upstream_url: String, default_schema: String) {
        self.spawn_schema_reload_watcher_named("default".to_string(), upstream_url, default_schema);
    }

    /// Spawns a database-scoped background `LISTEN/NOTIFY` schema reload watcher dedicated strictly
    /// to `db_name`, keeping each database's catalog introspection connection and snapshot isolated.
    pub fn spawn_schema_reload_watcher_named(
        &self,
        db_name: String,
        upstream_url: String,
        default_schema: String,
    ) {
        let cache = self.clone();
        tokio::spawn(async move {
            let mut backoff_secs = 2u64;
            loop {
                let (client, mut conn) =
                    match tokio_postgres::connect(&upstream_url, tokio_postgres::NoTls).await {
                        Ok(pair) => {
                            backoff_secs = 2;
                            pair
                        }
                        Err(e) => {
                            log::warn!(
                                "[db={}] Catalog LISTEN/NOTIFY connect failed ({}); retrying in {}s",
                                db_name,
                                e,
                                backoff_secs
                            );
                            tokio::time::sleep(std::time::Duration::from_secs(backoff_secs)).await;
                            backoff_secs = (backoff_secs * 2).min(30);
                            continue;
                        }
                    };

                let (notify_tx, mut notify_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
                tokio::spawn(async move {
                    use futures_util::future::poll_fn;
                    while let Some(Ok(msg)) = poll_fn(|cx| conn.poll_message(cx)).await {
                        if let tokio_postgres::AsyncMessage::Notification(n) = msg {
                            let _ = notify_tx.send(n.channel().to_string());
                        }
                    }
                });

                if let Err(e) = cache.reload_from_postgres(&client, &default_schema).await {
                    log::warn!(
                        "[db={}] Initial pg_catalog introspection warning: {}",
                        db_name,
                        e
                    );
                } else {
                    log::info!(
                        "[db={}] Loaded live pg_catalog schema snapshot for schema '{}'",
                        db_name,
                        default_schema
                    );
                }

                if let Err(e) = client
                    .batch_execute("LISTEN spectrapg_schema_reload; LISTEN pgrst;")
                    .await
                {
                    log::warn!("[db={}] Catalog LISTEN setup failed: {}", db_name, e);
                }

                while let Some(channel) = notify_rx.recv().await {
                    if Self::is_reload_notification(&channel) {
                        log::info!(
                            "[db={}] Received NOTIFY on '{}' — hot-reloading pg_catalog snapshot",
                            db_name,
                            channel
                        );
                        if let Err(e) = cache.reload_from_postgres(&client, &default_schema).await {
                            log::warn!("[db={}] Hot-reload pg_catalog failed: {}", db_name, e);
                        }
                    }
                }

                log::warn!(
                    "[db={}] Catalog LISTEN/NOTIFY connection closed; reconnecting in {}s",
                    db_name,
                    backoff_secs
                );
                tokio::time::sleep(std::time::Duration::from_secs(backoff_secs)).await;
                backoff_secs = (backoff_secs * 2).min(30);
            }
        });
    }

    /// Spawns a database-scoped `LISTEN/NOTIFY` schema reload watcher that subscribes to HA
    /// primary URL updates via `upstream_rx` and immediately reconnects + re-introspects the
    /// newly promoted Primary on switchover.
    pub fn spawn_schema_reload_watcher_ha(
        &self,
        db_name: String,
        mut upstream_rx: tokio::sync::watch::Receiver<String>,
        default_schema: String,
    ) {
        let cache = self.clone();
        tokio::spawn(async move {
            let mut backoff_secs = 1u64;
            loop {
                let upstream_url = upstream_rx.borrow_and_update().clone();
                if upstream_url.trim().is_empty() {
                    if upstream_rx.changed().await.is_err() {
                        return;
                    }
                    continue;
                }

                let (client, mut conn) =
                    match tokio_postgres::connect(&upstream_url, tokio_postgres::NoTls).await {
                        Ok(pair) => {
                            backoff_secs = 1;
                            pair
                        }
                        Err(e) => {
                            log::warn!(
                                "[db={}] HA Catalog LISTEN/NOTIFY connect failed ({}); retrying in {}s",
                                db_name,
                                e,
                                backoff_secs
                            );
                            tokio::select! {
                                res = upstream_rx.changed() => {
                                    if res.is_err() {
                                        return;
                                    }
                                    backoff_secs = 1;
                                }
                                _ = tokio::time::sleep(std::time::Duration::from_secs(backoff_secs)) => {
                                    backoff_secs = (backoff_secs * 2).min(15);
                                }
                            }
                            continue;
                        }
                    };

                let (notify_tx, mut notify_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
                let conn_handle = tokio::spawn(async move {
                    use futures_util::future::poll_fn;
                    while let Some(Ok(msg)) = poll_fn(|cx| conn.poll_message(cx)).await {
                        if let tokio_postgres::AsyncMessage::Notification(n) = msg {
                            let _ = notify_tx.send(n.channel().to_string());
                        }
                    }
                });

                if let Err(e) = cache.reload_from_postgres(&client, &default_schema).await {
                    log::warn!(
                        "[db={}] HA pg_catalog introspection warning: {}",
                        db_name,
                        e
                    );
                } else {
                    log::info!(
                        "[db={}] Loaded live pg_catalog schema snapshot for schema '{}' on active primary",
                        db_name,
                        default_schema
                    );
                }

                if let Err(e) = client
                    .batch_execute("LISTEN spectrapg_schema_reload; LISTEN pgrst;")
                    .await
                {
                    log::warn!("[db={}] HA Catalog LISTEN setup failed: {}", db_name, e);
                }

                let mut switched_primary = false;
                loop {
                    tokio::select! {
                        changed = upstream_rx.changed() => {
                            if changed.is_err() {
                                conn_handle.abort();
                                return;
                            }
                            log::info!(
                                "[db={}] HA primary changed — rebinding CatalogCache LISTEN/NOTIFY watcher immediately",
                                db_name
                            );
                            switched_primary = true;
                            break;
                        }
                        maybe_channel = notify_rx.recv() => {
                            match maybe_channel {
                                Some(channel) => {
                                    if Self::is_reload_notification(&channel) {
                                        log::info!(
                                            "[db={}] Received NOTIFY on '{}' — hot-reloading pg_catalog snapshot",
                                            db_name,
                                            channel
                                        );
                                        if let Err(e) = cache.reload_from_postgres(&client, &default_schema).await {
                                            log::warn!("[db={}] Hot-reload pg_catalog failed: {}", db_name, e);
                                        }
                                    }
                                }
                                None => break,
                            }
                        }
                    }
                }

                conn_handle.abort();
                if switched_primary {
                    backoff_secs = 1;
                    continue;
                }

                log::warn!(
                    "[db={}] HA Catalog LISTEN/NOTIFY connection closed; reconnecting in {}s",
                    db_name,
                    backoff_secs
                );
                tokio::select! {
                    res = upstream_rx.changed() => {
                        if res.is_err() {
                            return;
                        }
                        backoff_secs = 1;
                    }
                    _ = tokio::time::sleep(std::time::Duration::from_secs(backoff_secs)) => {
                        backoff_secs = (backoff_secs * 2).min(15);
                    }
                }
            }
        });
    }

    /// Introspects a live PostgreSQL database via `tokio_postgres::Client` and atomically swaps
    /// the catalog snapshot.
    pub async fn reload_from_postgres(
        &self,
        client: &tokio_postgres::Client,
        default_schema: &str,
    ) -> Result<()> {
        let mut snap = CatalogSnapshot::with_builtin_types(default_schema);

        // 1. Load custom types & enums
        let type_rows = client
            .query(
                "SELECT t.oid, t.typname, t.typcategory::text,
                         COALESCE(array_agg(e.enumlabel ORDER BY e.enumsortorder) FILTER (WHERE e.enumlabel IS NOT NULL), '{}') AS labels
                 FROM pg_type t
                 JOIN pg_namespace n ON n.oid = t.typnamespace
                 LEFT JOIN pg_enum e ON e.enumtypid = t.oid
                 WHERE n.nspname NOT IN ('pg_toast', 'information_schema')
                 GROUP BY t.oid, t.typname, t.typcategory",
                &[],
            )
            .await
            .context("Failed to introspect pg_type")?;

        for row in type_rows {
            let oid: u32 = row.get(0);
            let name: String = row.get(1);
            let category: String = row.get(2);
            let enum_labels: Vec<String> = row.get(3);
            snap.types_by_oid.insert(
                oid,
                PgTypeInfo {
                    oid,
                    name,
                    category,
                    enum_labels,
                },
            );
        }

        // 2. Load tables & views and their columns
        let col_rows = client
            .query(
                "SELECT c.oid, n.nspname, c.relname, (c.relkind IN ('v', 'm')) AS is_view,
                        a.attname, a.attnum, a.atttypid, t.typname,
                        NOT a.attnotnull AS is_nullable, a.atthasdef AS has_default,
                        EXISTS (
                            SELECT 1 FROM pg_index i
                            WHERE i.indrelid = c.oid AND i.indisprimary AND a.attnum = ANY(i.indkey)
                        ) AS is_pk
                 FROM pg_class c
                 JOIN pg_namespace n ON n.oid = c.relnamespace
                 JOIN pg_attribute a ON a.attrelid = c.oid
                 JOIN pg_type t ON t.oid = a.atttypid
                 WHERE c.relkind IN ('r', 'p', 'v', 'm')
                   AND n.nspname NOT IN ('pg_catalog', 'information_schema', 'pg_toast')
                   AND a.attnum > 0
                   AND NOT a.attisdropped
                 ORDER BY n.nspname, c.relname, a.attnum",
                &[],
            )
            .await
            .context("Failed to introspect pg_class / pg_attribute")?;

        let mut table_map: HashMap<(String, String), TableSchema> = HashMap::new();
        for row in col_rows {
            let oid: u32 = row.get(0);
            let schema: String = row.get(1);
            let table_name: String = row.get(2);
            let is_view: bool = row.get(3);
            let col_name: String = row.get(4);
            let attr_num: i16 = row.get(5);
            let type_oid: u32 = row.get(6);
            let type_name: String = row.get(7);
            let is_nullable: bool = row.get(8);
            let has_default: bool = row.get(9);
            let is_pk: bool = row.get(10);

            let entry = table_map
                .entry((schema.clone(), table_name.clone()))
                .or_insert_with(|| TableSchema {
                    oid,
                    schema,
                    name: table_name,
                    is_view,
                    columns: Vec::new(),
                    primary_keys: Vec::new(),
                    foreign_keys: Vec::new(),
                });

            if is_pk {
                entry.primary_keys.push(col_name.clone());
            }
            entry.columns.push(ColumnSchema {
                name: col_name,
                attr_num,
                type_oid,
                type_name,
                is_nullable,
                has_default,
                is_primary_key: is_pk,
            });
        }

        // 3. Load foreign key edges
        let fk_rows = client
            .query(
                "SELECT con.conname,
                        ns1.nspname AS src_schema, cl1.relname AS src_table, att1.attname AS src_col,
                        ns2.nspname AS tgt_schema, cl2.relname AS tgt_table, att2.attname AS tgt_col
                 FROM pg_constraint con
                 JOIN pg_class cl1 ON cl1.oid = con.conrelid
                 JOIN pg_namespace ns1 ON ns1.oid = cl1.relnamespace
                 JOIN pg_class cl2 ON cl2.oid = con.confrelid
                 JOIN pg_namespace ns2 ON ns2.oid = cl2.relnamespace
                 JOIN pg_attribute att1 ON att1.attrelid = cl1.oid AND att1.attnum = con.conkey[1]
                 JOIN pg_attribute att2 ON att2.attrelid = cl2.oid AND att2.attnum = con.confkey[1]
                 WHERE con.contype = 'f' AND array_length(con.conkey, 1) = 1",
                &[],
            )
            .await
            .context("Failed to introspect pg_constraint foreign keys")?;

        for row in fk_rows {
            let constraint_name: String = row.get(0);
            let source_schema: String = row.get(1);
            let source_table: String = row.get(2);
            let source_column: String = row.get(3);
            let target_schema: String = row.get(4);
            let target_table: String = row.get(5);
            let target_column: String = row.get(6);

            if let Some(tbl) = table_map.get_mut(&(source_schema.clone(), source_table.clone())) {
                tbl.foreign_keys.push(ForeignKeyEdge {
                    constraint_name,
                    source_schema,
                    source_table,
                    source_column,
                    target_schema,
                    target_table,
                    target_column,
                });
            }
        }

        for (_, tbl) in table_map {
            snap.insert_table(tbl);
        }

        // 4. Load stored procedures / functions in default schema
        let proc_rows = client
            .query(
                "SELECT p.oid, n.nspname, p.proname,
                        COALESCE(p.proargnames, '{}') AS arg_names,
                        t.typname AS return_type,
                        p.proretset AS returns_set,
                        (p.provolatile != 'i' AND p.provolatile != 's') AS is_volatile
                 FROM pg_proc p
                 JOIN pg_namespace n ON n.oid = p.pronamespace
                 JOIN pg_type t ON t.oid = p.prorettype
                 WHERE n.nspname = $1 AND p.prokind = 'f'",
                &[&default_schema],
            )
            .await
            .unwrap_or_default();

        for row in proc_rows {
            let oid: u32 = row.get(0);
            let schema: String = row.get(1);
            let name: String = row.get(2);
            let arg_names: Vec<String> = row.get(3);
            let return_type: String = row.get(4);
            let returns_set: bool = row.get(5);
            let is_volatile: bool = row.get(6);
            snap.insert_procedure(ProcedureSchema {
                oid,
                schema,
                name,
                arg_names,
                arg_types: Vec::new(),
                return_type,
                returns_set,
                is_volatile,
            });
        }

        self.store(snap);
        Ok(())
    }
}

/// Strictly isolated per-database registry of `CatalogCache` instances.
///
/// Each configured database owns its own `CatalogCache` (and `ArcSwap<CatalogSnapshot>`),
/// ensuring table schemas, foreign-key graphs, and `pg_class.oid` dictionaries never cross
/// database boundaries. There is no default or fallback lookup; callers must specify an exact
/// database name.
#[derive(Clone, Default)]
pub struct CatalogRegistry {
    catalogs: Arc<RwLock<BTreeMap<String, CatalogCache>>>,
}

impl CatalogRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn insert(&self, db: impl Into<String>, cache: CatalogCache) {
        self.catalogs.write().insert(db.into(), cache);
    }

    pub fn get(&self, db: &str) -> Option<CatalogCache> {
        self.catalogs.read().get(db).cloned()
    }

    pub fn database_names(&self) -> Vec<String> {
        self.catalogs.read().keys().cloned().collect()
    }

    pub fn len(&self) -> usize {
        self.catalogs.read().len()
    }

    pub fn is_empty(&self) -> bool {
        self.catalogs.read().is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_catalog() -> CatalogSnapshot {
        let mut snap = CatalogSnapshot::with_builtin_types("public");

        let users = TableSchema {
            oid: 16384,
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
        };

        let orders = TableSchema {
            oid: 16385,
            schema: "public".to_string(),
            name: "orders".to_string(),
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
        };

        snap.insert_table(users);
        snap.insert_table(orders);
        snap
    }

    #[test]
    fn test_resolve_many_to_one_and_one_to_many_relationships() {
        let snap = sample_catalog();

        // Forward join: orders -> users (ManyToOne)
        let m2o = snap
            .resolve_relationship("orders", "users")
            .expect("orders -> users join");
        assert_eq!(m2o.cardinality, JoinCardinality::ManyToOne);
        assert_eq!(m2o.parent_column, "user_id");
        assert_eq!(m2o.child_table, "users");
        assert_eq!(m2o.child_column, "id");

        // Reverse join: users -> orders (OneToMany)
        let o2m = snap
            .resolve_relationship("users", "orders")
            .expect("users -> orders join");
        assert_eq!(o2m.cardinality, JoinCardinality::OneToMany);
        assert_eq!(o2m.parent_column, "id");
        assert_eq!(o2m.child_table, "orders");
        assert_eq!(o2m.child_column, "user_id");

        // OID lookup for RowDescription correlation
        assert_eq!(snap.get_table_by_oid(16384).unwrap().name, "users");
        assert_eq!(snap.get_table_by_oid(16385).unwrap().name, "orders");
        assert!(snap.get_table_by_oid(99999).is_none());

        // LISTEN/NOTIFY reload channel matching
        assert!(CatalogCache::is_reload_notification("spectrapg_schema_reload"));
        assert!(CatalogCache::is_reload_notification("pgrst"));
        assert!(!CatalogCache::is_reload_notification("other_channel"));
    }
}
