use bytes::{BufMut, BytesMut};
use serde_json::Value;
use spectrapg_catalog::{
    CatalogCache, CatalogRegistry, CatalogSnapshot, ColumnSchema, ForeignKeyEdge, TableSchema,
};
use spectrapg_observe::{ObservabilityEngine, ObserveConfig, ObserveRegistry};
use spectrapg_pool::{AsyncWireStream, BackendConnector, PoolConfig, PoolRouter, TransactionPool};
use spectrapg_protocol::{
    FrontendMessage, OID_INT8, OID_TEXT, StartupPacket, TxState, WireFrame, encode_auth_ok,
    encode_backend_key_data, encode_bind_complete, encode_command_complete, encode_parameter_status,
    encode_parse_complete, encode_ready_for_query, encode_text_result_set,
};
use spectrapg_rest::{
    RestConfig, RestDatabaseTarget, handle_rest_request, handle_rest_request_routed,
};
use spectrapg_server::{handle_admin_request, handle_admin_request_routed};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex as SyncMutex};
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};

/// Creates an in-memory PGv3 mock PostgreSQL backend connector that records how many physical backend
/// connections and `Parse ('P')` frames it actually receives on the wire, plus a log of all `SimpleQuery`
/// SQL strings executed on the backend, proving that `SpectraPG` multiplexes clients, deduplicates
/// prepared statements via `SPECTRA_<hash>`, and isolates session state.
fn create_mock_postgres_connector() -> (
    BackendConnector,
    Arc<AtomicUsize>,
    Arc<AtomicUsize>,
    Arc<SyncMutex<Vec<String>>>,
) {
    let backend_connections = Arc::new(AtomicUsize::new(0));
    let backend_parse_frames = Arc::new(AtomicUsize::new(0));
    let backend_simple_queries = Arc::new(SyncMutex::new(Vec::new()));

    let conn_counter = backend_connections.clone();
    let parse_counter = backend_parse_frames.clone();
    let query_log = backend_simple_queries.clone();

    let connector: BackendConnector = Arc::new(move || {
        let c_cnt = conn_counter.clone();
        let p_cnt = parse_counter.clone();
        let q_log = query_log.clone();
        Box::pin(async move {
            c_cnt.fetch_add(1, Ordering::SeqCst);
            let (client_end, mut server_end) = tokio::io::duplex(65_536);

            tokio::spawn(async move {
                let mut buf = BytesMut::with_capacity(8192);
                // 1. Read StartupMessage
                loop {
                    if let Ok(Some(StartupPacket::StartupMessage { .. })) =
                        StartupPacket::try_read(&mut buf)
                    {
                        break;
                    }
                    if server_end.read_buf(&mut buf).await.unwrap_or(0) == 0 {
                        return;
                    }
                }

                // 2. Send AuthOk + ParameterStatus + BackendKeyData + ReadyForQuery('I')
                let mut hs = BytesMut::new();
                hs.put_slice(&encode_auth_ok());
                hs.put_slice(&encode_parameter_status("server_version", "16.2-mock"));
                hs.put_slice(&encode_parameter_status("client_encoding", "UTF8"));
                hs.put_slice(&encode_backend_key_data(4242, 9999));
                hs.put_slice(&encode_ready_for_query(TxState::Idle));
                let _ = server_end.write_all(&hs).await;

                let mut in_tx = false;
                let mut last_param_oid = OID_INT8;
                loop {
                    while let Ok(Some(frame)) = WireFrame::try_read(&mut buf) {
                        match FrontendMessage::parse(&frame).unwrap() {
                            FrontendMessage::SimpleQuery { sql } => {
                                q_log.lock().unwrap().push(sql.clone());
                                let up = sql.to_ascii_uppercase();
                                if up.starts_with("BEGIN") && !up.contains("COMMIT") {
                                    in_tx = true;
                                    let mut out = BytesMut::new();
                                    out.put_slice(&encode_command_complete("BEGIN"));
                                    out.put_slice(&encode_ready_for_query(TxState::InTransaction));
                                    let _ = server_end.write_all(&out).await;
                                } else if up.starts_with("COMMIT") || up.starts_with("ROLLBACK") {
                                    in_tx = false;
                                    let mut out = BytesMut::new();
                                    out.put_slice(&encode_command_complete("COMMIT"));
                                    out.put_slice(&encode_ready_for_query(TxState::Idle));
                                    let _ = server_end.write_all(&out).await;
                                } else if sql.contains("json_agg") {
                                    let json_payload = if sql.contains(" = 999") {
                                        "[]"
                                    } else {
                                        r#"[{"id":101,"total_cents":9900,"users":{"id":"u1","email":"alice@example.com"}}]"#
                                    };
                                    let resp = encode_text_result_set(
                                        &["coalesce"],
                                        &[vec![json_payload.to_string()]],
                                        "SELECT 1",
                                        if in_tx {
                                            TxState::InTransaction
                                        } else {
                                            TxState::Idle
                                        },
                                    );
                                    let _ = server_end.write_all(&resp).await;
                                } else {
                                    let resp = encode_text_result_set(
                                        &["id", "name"],
                                        &[vec!["1".to_string(), "item-alpha".to_string()]],
                                        "SELECT 1",
                                        if in_tx {
                                            TxState::InTransaction
                                        } else {
                                            TxState::Idle
                                        },
                                    );
                                    let _ = server_end.write_all(&resp).await;
                                }
                            }
                            FrontendMessage::Parse {
                                stmt_name,
                                param_oids,
                                ..
                            } => {
                                assert!(
                                    stmt_name.starts_with("SPECTRA_"),
                                    "Expected global SPECTRA_* statement name on backend, got {}",
                                    stmt_name
                                );
                                last_param_oid = param_oids.first().copied().unwrap_or(OID_INT8);
                                p_cnt.fetch_add(1, Ordering::SeqCst);
                                let _ = server_end.write_all(&encode_parse_complete()).await;
                            }
                            FrontendMessage::Describe { .. } => {
                                let mut pd = BytesMut::new();
                                pd.put_u8(b't');
                                pd.put_u32(4 + 2 + 4);
                                pd.put_u16(1);
                                pd.put_u32(last_param_oid);
                                let _ = server_end.write_all(&pd).await;

                                let mut rd = BytesMut::new();
                                rd.put_u8(b'T');
                                let col_name = b"user_id\0";
                                rd.put_u32((4 + 2 + col_name.len() + 18) as u32);
                                rd.put_u16(1);
                                rd.put_slice(col_name);
                                rd.put_u32(101); // orders table_oid = 101
                                rd.put_i16(2);
                                rd.put_u32(OID_TEXT);
                                rd.put_i16(-1);
                                rd.put_i32(-1);
                                rd.put_i16(0);
                                let _ = server_end.write_all(&rd).await;
                            }
                            FrontendMessage::Bind { stmt_name, .. } => {
                                assert!(stmt_name.starts_with("SPECTRA_"));
                                let _ = server_end.write_all(&encode_bind_complete()).await;
                            }
                            FrontendMessage::Execute { .. } => {
                                let mut dr = BytesMut::new();
                                dr.put_u8(b'D');
                                let val = b"widget";
                                dr.put_u32((4 + 2 + 4 + val.len()) as u32);
                                dr.put_u16(1);
                                dr.put_i32(val.len() as i32);
                                dr.put_slice(val);
                                let _ = server_end.write_all(&dr).await;
                                let _ = server_end
                                    .write_all(&encode_command_complete("SELECT 1"))
                                    .await;
                            }
                            FrontendMessage::Sync => {
                                let state = if in_tx {
                                    TxState::InTransaction
                                } else {
                                    TxState::Idle
                                };
                                let _ = server_end.write_all(&encode_ready_for_query(state)).await;
                            }
                            FrontendMessage::Terminate => return,
                            _ => {}
                        }
                    }
                    if server_end.read_buf(&mut buf).await.unwrap_or(0) == 0 {
                        return;
                    }
                }
            });

            let boxed: Box<dyn AsyncWireStream> = Box::new(client_end);
            Ok(boxed)
        })
    });

    (
        connector,
        backend_connections,
        backend_parse_frames,
        backend_simple_queries,
    )
}

async fn connect_tokio_postgres_to_pool(
    pool: Arc<TransactionPool>,
    db: &str,
    app_name: &str,
) -> tokio_postgres::Client {
    let (client_io, proxy_io): (DuplexStream, DuplexStream) = tokio::io::duplex(65_536);
    let pool_clone = pool.clone();
    let peer = format!("duplex:{}", app_name);
    tokio::spawn(async move {
        let _ = pool_clone.handle_client_stream(proxy_io, peer).await;
    });

    let mut pg_cfg = tokio_postgres::Config::new();
    pg_cfg.user("postgres");
    pg_cfg.dbname(db);
    pg_cfg.application_name(app_name);

    let (client, connection) = pg_cfg
        .connect_raw(client_io, tokio_postgres::NoTls)
        .await
        .expect("tokio_postgres connect_raw through SpectraPG");
    tokio::spawn(async move {
        let _ = connection.await;
    });
    client
}

fn build_test_catalog() -> CatalogCache {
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
                type_oid: OID_TEXT,
                type_name: "text".to_string(),
                is_nullable: false,
                has_default: false,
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
                type_oid: OID_TEXT,
                type_name: "text".to_string(),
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
    CatalogCache::new(snap)
}

#[tokio::test]
async fn test_end_to_end_transaction_pooling_statement_remapping_n1_and_postgrest() {
    let (connector, backend_conns, backend_parses, _) = create_mock_postgres_connector();
    let catalog = build_test_catalog();
    let observe = ObservabilityEngine::new(ObserveConfig {
        n_plus_one_threshold: 4,
        ..Default::default()
    });
    let pool = Arc::new(
        TransactionPool::new(
            PoolConfig {
                pool_size: 1, // Single physical backend connection shared by all clients!
                ..Default::default()
            },
            observe.clone(),
        )
        .with_custom_connector(connector),
    );

    // 1. Connect Client 1 and Client 2 via tokio_postgres to SpectraPG
    let client1 = connect_tokio_postgres_to_pool(pool.clone(), "shop", "service-a").await;
    let client2 = connect_tokio_postgres_to_pool(pool.clone(), "shop", "service-b").await;

    // 2. Client 1 prepares and executes a parameterized query 5 times (triggering N+1 detection!)
    let stmt1 = client1
        .prepare("SELECT name FROM items WHERE id = $1")
        .await
        .unwrap();
    for i in 1..=5i64 {
        let rows = client1.query(&stmt1, &[&i]).await.unwrap();
        assert_eq!(rows.len(), 1);
        let val: &str = rows[0].get(0);
        assert_eq!(val, "widget");
    }

    // 3. Client 2 prepares and executes the EXACT same SQL query on its own connection.
    // Because SpectraPG maps both to `SPECTRA_<hash>` and multiplexes onto the single backend connection,
    // the physical backend only ever received 1 `Parse ('P')` frame total!
    let stmt2 = client2
        .prepare("SELECT name FROM items WHERE id = $1")
        .await
        .unwrap();
    let rows2 = client2.query(&stmt2, &[&42i64]).await.unwrap();
    assert_eq!(rows2[0].get::<_, &str>(0), "widget");

    // Client 1 runs `DEALLOCATE ALL` and `SET TimeZone = 'UTC'` (virtual session commands):
    // SpectraPG intercepts them so Client 2's shared backend statement `SPECTRA_*` is NOT destroyed!
    client1.batch_execute("DEALLOCATE ALL").await.unwrap();
    client1.batch_execute("SET TimeZone = 'UTC'").await.unwrap();
    let rows2_after = client2.query(&stmt2, &[&99i64]).await.unwrap();
    assert_eq!(rows2_after[0].get::<_, &str>(0), "widget");

    assert_eq!(
        backend_conns.load(Ordering::SeqCst),
        1,
        "Expected both clients to multiplex over 1 physical backend connection"
    );
    assert_eq!(
        backend_parses.load(Ordering::SeqCst),
        1,
        "Expected Global Prepared Statement Cache (SPECTRA_*) to parse only once on the backend!"
    );

    // 4. Verify PgBouncer-compatible Admin Console (`SHOW POOLS`) over the PGv3 wire protocol
    let admin_client =
        connect_tokio_postgres_to_pool(pool.clone(), "spectrapg", "psql-admin").await;
    let pool_msgs = admin_client.simple_query("SHOW POOLS").await.unwrap();
    assert!(
        pool_msgs.len() >= 2,
        "Expected RowDescription + DataRow from SHOW POOLS"
    );

    // 5. Verify Built-in Admin Diagnostics & N+1 detection
    let diag_summary = observe.diagnostics_summary(20);
    assert!(diag_summary.total_queries >= 6);
    assert!(diag_summary.statement_cache_hits >= 1);
    assert_eq!(
        diag_summary.n_plus_one_alerts.len(),
        1,
        "Expected standalone N+1 burst detector to flag Client 1's 5-query loop"
    );

    // 6. Verify PostgREST endpoint (`GET /orders?select=id,total_cents,users(id,email)`) over HTTP/1.1
    let (http_client_io, http_server_io) = tokio::io::duplex(65_536);
    let rest_pool = pool.clone();
    let rest_cat = catalog.clone();
    tokio::spawn(async move {
        let io = hyper_util::rt::TokioIo::new(http_server_io);
        let svc = hyper::service::service_fn(move |req| {
            handle_rest_request(
                req,
                rest_pool.clone(),
                rest_cat.clone(),
                Arc::new(RestConfig::default()),
            )
        });
        let _ = hyper::server::conn::http1::Builder::new()
            .serve_connection(io, svc)
            .await;
    });

    let mut rest_stream = http_client_io;
    rest_stream
        .write_all(
            b"GET /orders?select=id,total_cents,users(id,email)&total_cents=gte.5000 HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .await
        .unwrap();
    let mut http_resp = String::new();
    rest_stream.read_to_string(&mut http_resp).await.unwrap();
    assert!(http_resp.starts_with("HTTP/1.1 200 OK"));
    let body_json_str = http_resp.split("\r\n\r\n").nth(1).unwrap();
    let parsed_json: Value = serde_json::from_str(body_json_str).unwrap();
    assert_eq!(parsed_json[0]["id"], 101);
    assert_eq!(parsed_json[0]["users"]["email"], "alice@example.com");

    // 7. Verify Admin HTTP `/healthz` endpoint over HTTP/1.1
    let (adm_client_io, adm_server_io) = tokio::io::duplex(65_536);
    let adm_pool = pool.clone();
    let adm_obs = observe.clone();
    let adm_cat = catalog.clone();
    tokio::spawn(async move {
        let io = hyper_util::rt::TokioIo::new(adm_server_io);
        let svc = hyper::service::service_fn(move |req| {
            handle_admin_request(req, adm_pool.clone(), adm_obs.clone(), adm_cat.clone())
        });
        let _ = hyper::server::conn::http1::Builder::new()
            .serve_connection(io, svc)
            .await;
    });

    let mut adm_stream = adm_client_io;
    adm_stream
        .write_all(b"GET /healthz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    let mut adm_resp = String::new();
    adm_stream.read_to_string(&mut adm_resp).await.unwrap();
    assert!(adm_resp.starts_with("HTTP/1.1 200 OK"));
    assert!(adm_resp.contains("\"status\":\"ok\""));
}

#[tokio::test]
async fn test_e2e_session_set_reset_isolation_and_set_local_scoping() {
    let (connector, _, _, backend_queries) = create_mock_postgres_connector();
    let observe = ObservabilityEngine::new(ObserveConfig::default());
    let pool = Arc::new(
        TransactionPool::new(
            PoolConfig {
                pool_size: 1,
                ..Default::default()
            },
            observe.clone(),
        )
        .with_custom_connector(connector),
    );

    let client_a = connect_tokio_postgres_to_pool(pool.clone(), "shop", "tenant-a-svc").await;
    let client_b = connect_tokio_postgres_to_pool(pool.clone(), "shop", "tenant-b-svc").await;

    // 1. Client A sets session variable `search_path = 'tenant_a'` while idle (intercepted virtually)
    client_a
        .simple_query("SET search_path = 'tenant_a'")
        .await
        .unwrap();
    assert!(
        backend_queries.lock().unwrap().is_empty(),
        "Virtual SET while idle must not check out a backend connection"
    );

    // 2. Client A executes a query -> SpectraPG checks out Backend #1 and syncs `SET search_path = "tenant_a";`
    let _ = client_a.simple_query("SELECT 1").await.unwrap();
    {
        let qlog = backend_queries.lock().unwrap();
        assert!(
            qlog.iter()
                .any(|q| q.contains(r#"SET search_path = "tenant_a";"#)),
            r#"Expected Backend #1 to receive SET search_path = "tenant_a"; got {:?}"#,
            *qlog
        );
    }

    // 3. Client B (which never set `search_path`) checks out Backend #1 next -> SpectraPG MUST issue `RESET search_path;`
    let _ = client_b.simple_query("SELECT 1").await.unwrap();
    {
        let qlog = backend_queries.lock().unwrap();
        assert!(
            qlog.iter().any(|q| q.contains("RESET search_path;")),
            "Expected Backend #1 to receive RESET search_path; when switching to Client B, got {:?}",
            *qlog
        );
    }

    // 4. Verify `SET LOCAL` inside a transaction attaches correlation tags ONLY during that transaction
    client_b.simple_query("BEGIN").await.unwrap();
    client_b
        .simple_query("SET LOCAL request.spectra.trace_id = 'trace-tx-local-999'")
        .await
        .unwrap();
    client_b
        .simple_query("SET LOCAL request.spectra.operation = 'ProcessRefund'")
        .await
        .unwrap();
    client_b
        .simple_query("SELECT id FROM orders WHERE id = 1")
        .await
        .unwrap();
    client_b.simple_query("COMMIT").await.unwrap();

    // Subsequent query outside the transaction must NOT inherit the prior transaction's `SET LOCAL` trace_id
    client_b
        .simple_query("SELECT id FROM orders WHERE id = 2")
        .await
        .unwrap();

    let diag = observe.diagnostics_summary(20);
    let q_in_tx = diag
        .recent_queries
        .iter()
        .find(|q| q.sql.contains("WHERE id = 1"))
        .expect("query inside tx");
    let corr = q_in_tx
        .correlation
        .as_ref()
        .expect("SET LOCAL correlation attached inside tx");
    assert_eq!(corr.trace_id, "trace-tx-local-999");
    assert_eq!(corr.operation_name, "ProcessRefund");
    assert_eq!(corr.match_method, "set_local_tag");

    let q_after_tx = diag
        .recent_queries
        .iter()
        .find(|q| q.sql.contains("WHERE id = 2"))
        .expect("query after tx");
    assert!(
        q_after_tx.correlation.is_none(),
        "Expected SET LOCAL tags to be cleared after COMMIT"
    );
}

#[tokio::test]
async fn test_e2e_postgrest_prefer_minimal_singular_object_and_jwt_rls() {
    let (connector, _, _, backend_queries) = create_mock_postgres_connector();
    let catalog = build_test_catalog();
    let observe = ObservabilityEngine::new(ObserveConfig::default());
    let pool = Arc::new(
        TransactionPool::new(
            PoolConfig {
                pool_size: 1,
                ..Default::default()
            },
            observe,
        )
        .with_custom_connector(connector),
    );

    let rest_cfg = Arc::new(RestConfig {
        db_schema: "public".to_string(),
        max_rows: 1000,
        anon_role: "anon_viewer".to_string(),
        jwt_secret: String::new(),
    });

    // Helper to execute an HTTP/1.1 request over duplex against `handle_rest_request`
    async fn send_rest_req(
        pool: Arc<TransactionPool>,
        catalog: CatalogCache,
        cfg: Arc<RestConfig>,
        raw_http: &str,
    ) -> String {
        let (mut client_io, server_io) = tokio::io::duplex(65_536);
        tokio::spawn(async move {
            let io = hyper_util::rt::TokioIo::new(server_io);
            let svc = hyper::service::service_fn(move |req| {
                handle_rest_request(req, pool.clone(), catalog.clone(), cfg.clone())
            });
            let _ = hyper::server::conn::http1::Builder::new()
                .serve_connection(io, svc)
                .await;
        });
        client_io.write_all(raw_http.as_bytes()).await.unwrap();
        let mut resp = String::new();
        client_io.read_to_string(&mut resp).await.unwrap();
        resp
    }

    // 1. Test POST with `Prefer: return=minimal, resolution=merge-duplicates` -> 204 No Content
    let post_req = concat!(
        "POST /orders HTTP/1.1\r\n",
        "Host: localhost\r\n",
        "Prefer: return=minimal, resolution=merge-duplicates\r\n",
        "x-spectra-role: merchant_admin\r\n",
        "x-spectra-user-id: usr-42\r\n",
        "Content-Length: 44\r\n",
        "Connection: close\r\n\r\n",
        r#"{"id":101,"user_id":"u1","total_cents":9900}"#
    );
    let resp_minimal = send_rest_req(pool.clone(), catalog.clone(), rest_cfg.clone(), post_req).await;
    assert!(
        resp_minimal.starts_with("HTTP/1.1 204 No Content"),
        "Expected 204 No Content for Prefer: return=minimal, got: {}",
        resp_minimal
    );

    // Verify RLS `SET LOCAL` was injected on the backend wire
    {
        let qlog = backend_queries.lock().unwrap();
        let last_sql = qlog.last().expect("executed SQL");
        assert!(last_sql.contains("SET LOCAL role = 'merchant_admin';"));
        assert!(last_sql.contains("SET LOCAL request.spectra.user_id = 'usr-42';"));
        assert!(last_sql.contains("ON CONFLICT (\"id\") DO UPDATE SET"));
    }

    // 2. Test GET with `Accept: application/vnd.pgrst.object+json` (1 row -> 200 OK unwrapped JSON object)
    let get_singular = concat!(
        "GET /orders?id=eq.101 HTTP/1.1\r\n",
        "Host: localhost\r\n",
        "Accept: application/vnd.pgrst.object+json\r\n",
        "Connection: close\r\n\r\n"
    );
    let resp_obj = send_rest_req(pool.clone(), catalog.clone(), rest_cfg.clone(), get_singular).await;
    assert!(resp_obj.starts_with("HTTP/1.1 200 OK"));
    let body_str = resp_obj.split("\r\n\r\n").nth(1).unwrap();
    let obj_val: Value = serde_json::from_str(body_str).unwrap();
    assert!(
        obj_val.is_object(),
        "Expected unwrapped JSON object, got: {}",
        body_str
    );
    assert_eq!(obj_val["id"], 101);

    // 3. Test GET with `Accept: application/vnd.pgrst.object+json` when 0 rows match -> 406 Not Acceptable
    let get_empty_singular = concat!(
        "GET /orders?id=eq.999 HTTP/1.1\r\n",
        "Host: localhost\r\n",
        "Accept: application/vnd.pgrst.object+json\r\n",
        "Connection: close\r\n\r\n"
    );
    let resp_406 = send_rest_req(pool, catalog, rest_cfg, get_empty_singular).await;
    assert!(
        resp_406.starts_with("HTTP/1.1 406 Not Acceptable"),
        "Expected 406 Not Acceptable when 0 rows returned for vnd.pgrst.object+json, got: {}",
        resp_406
    );
}

#[tokio::test]
async fn test_e2e_ecosystem_correlation_registration_and_fk_chaining_over_http_and_wire() {
    let (connector, _, _, _) = create_mock_postgres_connector();
    let catalog = build_test_catalog();
    let observe =
        ObservabilityEngine::new(ObserveConfig::default()).with_catalog(catalog.clone());
    let pool = Arc::new(
        TransactionPool::new(
            PoolConfig {
                pool_size: 1,
                ..Default::default()
            },
            observe.clone(),
        )
        .with_custom_connector(connector),
    );

    // 1. Register an external SpectraGQL operation via `POST /api/v1/correlate/operations` on :6433
    let (mut adm_client_io, adm_server_io) = tokio::io::duplex(65_536);
    let adm_pool = pool.clone();
    let adm_obs = observe.clone();
    let adm_cat = catalog.clone();
    tokio::spawn(async move {
        let io = hyper_util::rt::TokioIo::new(adm_server_io);
        let svc = hyper::service::service_fn(move |req| {
            handle_admin_request(req, adm_pool.clone(), adm_obs.clone(), adm_cat.clone())
        });
        let _ = hyper::server::conn::http1::Builder::new()
            .serve_connection(io, svc)
            .await;
    });

    let reg_body = r#"{"trace_id":"trace-e2e-777","operation_name":"CheckoutOrder","service":"SpectraGQL","scalar_values":["ord-500"]}"#;
    let reg_req = format!(
        "POST /api/v1/correlate/operations HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        reg_body.len(),
        reg_body
    );
    adm_client_io.write_all(reg_req.as_bytes()).await.unwrap();
    let mut reg_resp = String::new();
    adm_client_io.read_to_string(&mut reg_resp).await.unwrap();
    assert!(reg_resp.starts_with("HTTP/1.1 202 Accepted"));

    // 2. Connect a PGv3 client and execute Query 1 with input `"ord-500"`.
    // The mock backend returns `RowDescription (table_oid=101 [orders], col="user_id")` and `DataRow("widget")`.
    // Because `orders.user_id` is a foreign key in `build_test_catalog()`, `SpectraPG` chains `"widget"` into `trace-e2e-777`!
    let client = connect_tokio_postgres_to_pool(pool.clone(), "shop", "checkout-worker").await;
    let stmt_order = client
        .prepare_typed(
            "SELECT user_id FROM orders WHERE code = $1",
            &[tokio_postgres::types::Type::TEXT],
        )
        .await
        .unwrap();
    let rows1 = client.query(&stmt_order, &[&"ord-500"]).await.unwrap();
    let returned_fk_user_id: &str = rows1[0].get(0);
    assert_eq!(returned_fk_user_id, "widget");

    // 3. Execute Query 2 on `users` using the returned FK value `"widget"`
    let stmt_user = client
        .prepare_typed(
            "SELECT email FROM users WHERE id = $1",
            &[tokio_postgres::types::Type::TEXT],
        )
        .await
        .unwrap();
    let _ = client
        .query(&stmt_user, &[&returned_fk_user_id])
        .await
        .unwrap();

    // 4. Verify via `/api/v1/diagnostics` that BOTH Query 1 and Query 2 were attributed to `CheckoutOrder` (`trace-e2e-777`)!
    let diag = observe.diagnostics_summary(10);
    assert_eq!(diag.recent_queries.len(), 2);
    for q in &diag.recent_queries {
        let corr = q
            .correlation
            .as_ref()
            .expect("Expected both queries in FK chain to be correlated");
        assert_eq!(corr.trace_id, "trace-e2e-777");
        assert_eq!(corr.operation_name, "CheckoutOrder");
        assert_eq!(corr.service, "SpectraGQL");
        assert_eq!(corr.match_method, "causal_value_fingerprint");
    }
}

async fn connect_tokio_postgres_to_router(
    router: Arc<PoolRouter>,
    user: &str,
    db: &str,
    app_name: &str,
) -> Result<tokio_postgres::Client, tokio_postgres::Error> {
    let (client_io, proxy_io): (DuplexStream, DuplexStream) = tokio::io::duplex(65_536);
    let router_clone = router.clone();
    let peer = format!("duplex:{}", app_name);
    tokio::spawn(async move {
        let _ = router_clone.handle_client_stream(proxy_io, peer).await;
    });

    let mut pg_cfg = tokio_postgres::Config::new();
    pg_cfg.user(user);
    pg_cfg.dbname(db);
    pg_cfg.application_name(app_name);

    let (client, connection) = pg_cfg.connect_raw(client_io, tokio_postgres::NoTls).await?;
    tokio::spawn(async move {
        let _ = connection.await;
    });
    Ok(client)
}

#[tokio::test]
async fn test_e2e_multi_database_strict_wire_cache_and_observability_isolation() {
    let (conn_a, backend_conns_a, backend_parses_a, _) = create_mock_postgres_connector();
    let (conn_b, backend_conns_b, backend_parses_b, _) = create_mock_postgres_connector();

    let cat_a = build_test_catalog();
    let cat_b = build_test_catalog();
    let obs_a = ObservabilityEngine::new(ObserveConfig::default()).with_catalog(cat_a.clone());
    let obs_b = ObservabilityEngine::new(ObserveConfig::default()).with_catalog(cat_b.clone());

    let router = Arc::new(PoolRouter::new(vec![
        "spectrapg".to_string(),
        "pgbouncer".to_string(),
    ]));

    let pool_a = TransactionPool::new(
        PoolConfig {
            upstream_database: "db_a".to_string(),
            pool_size: 2,
            allowed_users: vec!["svc_a".to_string()],
            ..Default::default()
        },
        obs_a.clone(),
    )
    .with_custom_connector(conn_a);

    let pool_b = TransactionPool::new(
        PoolConfig {
            upstream_database: "db_b".to_string(),
            pool_size: 2,
            allowed_users: vec!["svc_b".to_string()],
            ..Default::default()
        },
        obs_b.clone(),
    )
    .with_custom_connector(conn_b);

    router.register_pool("db_a", pool_a);
    router.register_pool("db_b", pool_b);

    // 1. Strict allowlist: unknown database must be rejected with PGv3 FATAL 3D000
    let err_unknown = connect_tokio_postgres_to_router(router.clone(), "svc_a", "db_unknown", "probe")
        .await
        .expect_err("Expected unconfigured database to be rejected");
    assert_eq!(
        err_unknown.code().map(|c| c.code()),
        Some("3D000"),
        "Expected SQLSTATE 3D000 for unconfigured database, got: {}",
        err_unknown
    );

    // 2. Per-DB allowed_users isolation: svc_b must be rejected on db_a with FATAL 28000
    let err_unauth = connect_tokio_postgres_to_router(router.clone(), "svc_b", "db_a", "cross-user")
        .await
        .expect_err("Expected unauthorized user on db_a to be rejected");
    assert_eq!(
        err_unauth.code().map(|c| c.code()),
        Some("28000"),
        "Expected SQLSTATE 28000 for unauthorized user, got: {}",
        err_unauth
    );

    // 3. Connect authorized clients to db_a and db_b
    let client_a = connect_tokio_postgres_to_router(router.clone(), "svc_a", "db_a", "app-a")
        .await
        .expect("db_a connection");
    let client_b = connect_tokio_postgres_to_router(router.clone(), "svc_b", "db_b", "app-b")
        .await
        .expect("db_b connection");

    // Register causal correlation ONLY in db_a for scalar "ord-500"
    obs_a.register_external_operation(
        "trace-a-only",
        "OpOnlyInA",
        "SpectraGQL",
        vec!["ord-500".to_string()],
    );

    // Execute identical prepared SQL on both db_a and db_b
    let stmt_a = client_a
        .prepare_typed(
            "SELECT user_id FROM orders WHERE code = $1",
            &[tokio_postgres::types::Type::TEXT],
        )
        .await
        .unwrap();
    let _ = client_a.query(&stmt_a, &[&"ord-500"]).await.unwrap();

    let stmt_b = client_b
        .prepare_typed(
            "SELECT user_id FROM orders WHERE code = $1",
            &[tokio_postgres::types::Type::TEXT],
        )
        .await
        .unwrap();
    let _ = client_b.query(&stmt_b, &[&"ord-500"]).await.unwrap();

    // 4. Verify strict physical backend & prepared statement cache isolation (1 parse per DB, never shared)
    assert_eq!(backend_conns_a.load(Ordering::SeqCst), 1);
    assert_eq!(backend_conns_b.load(Ordering::SeqCst), 1);
    assert_eq!(backend_parses_a.load(Ordering::SeqCst), 1);
    assert_eq!(backend_parses_b.load(Ordering::SeqCst), 1);

    // 5. Verify strict observability & causal correlation isolation
    let diag_a = obs_a.diagnostics_summary(10);
    let diag_b = obs_b.diagnostics_summary(10);
    assert_eq!(diag_a.recent_queries.len(), 1);
    assert_eq!(diag_b.recent_queries.len(), 1);
    assert_eq!(diag_a.recent_queries[0].database, "db_a");
    assert_eq!(diag_b.recent_queries[0].database, "db_b");
    assert_eq!(
        diag_a.recent_queries[0]
            .correlation
            .as_ref()
            .map(|c| c.trace_id.as_str()),
        Some("trace-a-only")
    );
    assert!(
        diag_b.recent_queries[0].correlation.is_none(),
        "Causal operation registered in db_a must NEVER contaminate db_b"
    );

    // 6. Verify router-level admin console (`spectrapg` DB): SHOW POOLS & per-DB PAUSE/RESUME
    let admin = connect_tokio_postgres_to_router(router.clone(), "admin", "spectrapg", "psql")
        .await
        .expect("admin console connection");
    let pools_rows = admin.simple_query("SHOW POOLS").await.unwrap();
    // 1 RowDescription + 2 DataRows (db_a, db_b) + CommandComplete
    assert!(pools_rows.len() >= 3);

    admin.simple_query("PAUSE db_a").await.unwrap();
    let snap = router.metrics_snapshot();
    assert!(snap.pools.iter().find(|p| p.database == "db_a").unwrap().paused);
    assert!(!snap.pools.iter().find(|p| p.database == "db_b").unwrap().paused);

    admin.simple_query("RESUME db_a").await.unwrap();
    let snap2 = router.metrics_snapshot();
    assert!(!snap2.pools.iter().find(|p| p.database == "db_a").unwrap().paused);
}

#[tokio::test]
async fn test_e2e_multi_database_strict_rest_and_admin_http_isolation() {
    use base64::Engine;

    let (conn_a, _, _, queries_a) = create_mock_postgres_connector();
    let (conn_b, _, _, queries_b) = create_mock_postgres_connector();

    let cat_a = build_test_catalog();
    let cat_b = build_test_catalog();
    let obs_a = ObservabilityEngine::new(ObserveConfig::default()).with_catalog(cat_a.clone());
    let obs_b = ObservabilityEngine::new(ObserveConfig::default()).with_catalog(cat_b.clone());

    let router = Arc::new(PoolRouter::new(vec!["spectrapg".to_string()]));
    let pool_a = router.register_pool(
        "db_a",
        TransactionPool::new(
            PoolConfig {
                upstream_database: "db_a".to_string(),
                pool_size: 1,
                ..Default::default()
            },
            obs_a.clone(),
        )
        .with_custom_connector(conn_a),
    );
    let pool_b = router.register_pool(
        "db_b",
        TransactionPool::new(
            PoolConfig {
                upstream_database: "db_b".to_string(),
                pool_size: 1,
                ..Default::default()
            },
            obs_b.clone(),
        )
        .with_custom_connector(conn_b),
    );

    let cat_reg = CatalogRegistry::new();
    cat_reg.insert("db_a", cat_a.clone());
    cat_reg.insert("db_b", cat_b.clone());

    let obs_reg = ObserveRegistry::new();
    obs_reg.insert("db_a", obs_a);
    obs_reg.insert("db_b", obs_b);

    let mut targets = BTreeMap::new();
    targets.insert(
        "db_a".to_string(),
        RestDatabaseTarget {
            pool: pool_a,
            catalog: cat_a,
            config: Arc::new(RestConfig {
                db_schema: "public".to_string(),
                max_rows: 1000,
                anon_role: String::new(),
                jwt_secret: "secret-only-for-a".to_string(),
            }),
            enabled: true,
        },
    );
    targets.insert(
        "db_b".to_string(),
        RestDatabaseTarget {
            pool: pool_b.clone(),
            catalog: cat_b.clone(),
            config: Arc::new(RestConfig {
                db_schema: "public".to_string(),
                max_rows: 1000,
                anon_role: String::new(),
                jwt_secret: "secret-only-for-b".to_string(),
            }),
            enabled: true,
        },
    );
    targets.insert(
        "db_rest_off".to_string(),
        RestDatabaseTarget {
            pool: pool_b,
            catalog: cat_b,
            config: Arc::new(RestConfig::default()),
            enabled: false,
        },
    );
    let targets = Arc::new(targets);

    async fn send_routed_rest(
        targets: Arc<BTreeMap<String, RestDatabaseTarget>>,
        raw_http: &str,
    ) -> String {
        let (mut client_io, server_io) = tokio::io::duplex(65_536);
        tokio::spawn(async move {
            let io = hyper_util::rt::TokioIo::new(server_io);
            let svc = hyper::service::service_fn(move |req| {
                handle_rest_request_routed(req, targets.clone())
            });
            let _ = hyper::server::conn::http1::Builder::new()
                .serve_connection(io, svc)
                .await;
        });
        client_io.write_all(raw_http.as_bytes()).await.unwrap();
        let mut resp = String::new();
        client_io.read_to_string(&mut resp).await.unwrap();
        resp
    }

    // Helper to sign HS256 JWT
    fn sign_hs256_jwt(payload_json: &str, secret: &str) -> String {
        let hdr = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(r#"{"alg":"HS256","typ":"JWT"}"#);
        let pay = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(payload_json);
        let signing_input = format!("{}.{}", hdr, pay);
        let key = ring::hmac::Key::new(ring::hmac::HMAC_SHA256, secret.as_bytes());
        let tag = ring::hmac::sign(&key, signing_input.as_bytes());
        let sig = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(tag.as_ref());
        format!("{}.{}", signing_input, sig)
    }

    // 1. Unscoped PostgREST request MUST return 400 Bad Request (no default/fallback)
    let r_unscoped = send_routed_rest(
        targets.clone(),
        "GET /orders HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    )
    .await;
    assert!(r_unscoped.starts_with("HTTP/1.1 400 Bad Request"));

    // 2. Disabled REST DB and unknown DB return 404 Not Found
    let r_off = send_routed_rest(
        targets.clone(),
        "GET /db/db_rest_off/orders HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    )
    .await;
    assert!(r_off.starts_with("HTTP/1.1 404 Not Found"));

    let r_unknown = send_routed_rest(
        targets.clone(),
        "GET /db/nope/orders HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    )
    .await;
    assert!(r_unknown.starts_with("HTTP/1.1 404 Not Found"));

    // 3. JWT signed with db_a's secret succeeds on /db/db_a/orders and is REJECTED (401) on db_b!
    let jwt_a = sign_hs256_jwt(r#"{"role":"tenant_a"}"#, "secret-only-for-a");
    let req_a_ok = format!(
        "GET /db/db_a/orders HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {}\r\nConnection: close\r\n\r\n",
        jwt_a
    );
    let resp_a_ok = send_routed_rest(targets.clone(), &req_a_ok).await;
    assert!(resp_a_ok.starts_with("HTTP/1.1 200 OK"));
    assert_eq!(queries_a.lock().unwrap().len(), 1);
    assert_eq!(queries_b.lock().unwrap().len(), 0);

    let req_cross_jwt = format!(
        "GET /orders HTTP/1.1\r\nHost: localhost\r\nX-Spectra-Database: db_b\r\nAuthorization: Bearer {}\r\nConnection: close\r\n\r\n",
        jwt_a
    );
    let resp_cross_jwt = send_routed_rest(targets.clone(), &req_cross_jwt).await;
    assert!(
        resp_cross_jwt.starts_with("HTTP/1.1 401 Unauthorized"),
        "JWT signed for db_a must be rejected on db_b, got: {}",
        resp_cross_jwt
    );
    assert_eq!(queries_b.lock().unwrap().len(), 0);

    // 4. Valid JWT for db_b via X-Spectra-Database header routes strictly to db_b
    let jwt_b = sign_hs256_jwt(r#"{"role":"tenant_b"}"#, "secret-only-for-b");
    let req_b_ok = format!(
        "GET /orders HTTP/1.1\r\nHost: localhost\r\nX-Spectra-Database: db_b\r\nAuthorization: Bearer {}\r\nConnection: close\r\n\r\n",
        jwt_b
    );
    let resp_b_ok = send_routed_rest(targets, &req_b_ok).await;
    assert!(resp_b_ok.starts_with("HTTP/1.1 200 OK"));
    assert_eq!(queries_b.lock().unwrap().len(), 1);

    // 5. Strict Admin HTTP API (:6433): unscoped /api/v1/diagnostics & /api/v1/catalog return 400
    async fn send_routed_admin(
        router: Arc<PoolRouter>,
        obs_reg: ObserveRegistry,
        cat_reg: CatalogRegistry,
        raw_http: &str,
    ) -> String {
        let (mut client_io, server_io) = tokio::io::duplex(65_536);
        tokio::spawn(async move {
            let io = hyper_util::rt::TokioIo::new(server_io);
            let svc = hyper::service::service_fn(move |req| {
                handle_admin_request_routed(req, router.clone(), obs_reg.clone(), cat_reg.clone())
            });
            let _ = hyper::server::conn::http1::Builder::new()
                .serve_connection(io, svc)
                .await;
        });
        client_io.write_all(raw_http.as_bytes()).await.unwrap();
        let mut resp = String::new();
        client_io.read_to_string(&mut resp).await.unwrap();
        resp
    }

    let adm_unscoped = send_routed_admin(
        router.clone(),
        obs_reg.clone(),
        cat_reg.clone(),
        "GET /api/v1/diagnostics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    )
    .await;
    assert!(adm_unscoped.starts_with("HTTP/1.1 400 Bad Request"));

    let adm_scoped_a = send_routed_admin(
        router.clone(),
        obs_reg.clone(),
        cat_reg.clone(),
        "GET /api/v1/diagnostics?db=db_a HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    )
    .await;
    assert!(adm_scoped_a.starts_with("HTTP/1.1 200 OK"));

    let adm_metrics = send_routed_admin(
        router,
        obs_reg,
        cat_reg,
        "GET /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    )
    .await;
    assert!(adm_metrics.starts_with("HTTP/1.1 200 OK"));
    assert!(adm_metrics.contains("spectrapg_pool_queries_total{database=\"db_a\"}"));
    assert!(adm_metrics.contains("spectrapg_pool_queries_total{database=\"db_b\"}"));
}

#[tokio::test]
async fn test_spectraconsole_discovery_quarantine_and_correlate_api() {
    use spectrapg_server::{AdminSection, handle_admin_request_routed_with_config};

    let obs = ObservabilityEngine::new(ObserveConfig::default());
    obs.register_external_operation(
        "0195a0b1-c2d3-7e4f-8a9b-0c1d2e3f4a5b",
        "GetOrderDetails",
        "SpectraGQL",
        vec!["ord_555".to_string()],
    );

    let router = Arc::new(PoolRouter::new(vec!["spectrapg".to_string()]));
    let pool = TransactionPool::new(
        PoolConfig {
            upstream_database: "app_db".to_string(),
            ..Default::default()
        },
        obs.clone(),
    );
    router.register_pool("app_db".to_string(), pool);

    let obs_reg = ObserveRegistry::new();
    obs_reg.insert("app_db".to_string(), obs);
    let cat_reg = CatalogRegistry::new();
    cat_reg.insert("app_db".to_string(), CatalogCache::default());

    let admin_cfg = Arc::new(AdminSection {
        enable_ui: false,
        admin_token: "test-console-secret".to_string(),
        ..Default::default()
    });

    async fn send_req(
        router: Arc<PoolRouter>,
        obs_reg: ObserveRegistry,
        cat_reg: CatalogRegistry,
        admin_cfg: Arc<AdminSection>,
        raw_http: &str,
    ) -> String {
        let (mut client_io, server_io) = tokio::io::duplex(65_536);
        tokio::spawn(async move {
            let io = hyper_util::rt::TokioIo::new(server_io);
            let svc = hyper::service::service_fn(move |req| {
                handle_admin_request_routed_with_config(
                    req,
                    router.clone(),
                    obs_reg.clone(),
                    cat_reg.clone(),
                    admin_cfg.clone(),
                )
            });
            let _ = hyper::server::conn::http1::Builder::new()
                .serve_connection(io, svc)
                .await;
        });
        client_io.write_all(raw_http.as_bytes()).await.unwrap();
        let mut resp = String::new();
        client_io.read_to_string(&mut resp).await.unwrap();
        resp
    }

    // 1. Primary SpectraConsole discovery alias works without auth token
    let status_resp = send_req(
        router.clone(),
        obs_reg.clone(),
        cat_reg.clone(),
        admin_cfg.clone(),
        "GET /admin/api/v1/status HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    )
    .await;
    assert!(status_resp.starts_with("HTTP/1.1 200 OK"));
    assert!(status_resp.contains("\"service\":\"spectrapg\""));
    assert!(status_resp.contains("\"api_prefix\":\"/api/v1\""));
    assert!(status_resp.contains("\"auth_required\":true"));
    assert!(status_resp.contains("\"databases\":[\"app_db\"]"));

    // 2. Embedded UI quarantine returns 404 JSON for /admin, /dashboard, /ui without requiring auth
    for ui_path in ["/admin", "/dashboard", "/ui"] {
        let req = format!(
            "GET {ui_path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
        );
        let resp = send_req(
            router.clone(),
            obs_reg.clone(),
            cat_reg.clone(),
            admin_cfg.clone(),
            &req,
        )
        .await;
        assert!(
            resp.starts_with("HTTP/1.1 404 Not Found"),
            "Expected 404 for {ui_path}, got: {resp}"
        );
        assert!(resp.contains("enable_ui = false"));
    }

    // 3. Correlate API enforces Bearer auth + explicit ?db=<name> isolation
    let unauth = send_req(
        router.clone(),
        obs_reg.clone(),
        cat_reg.clone(),
        admin_cfg.clone(),
        "GET /api/v1/correlate?db=app_db HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    )
    .await;
    assert!(unauth.starts_with("HTTP/1.1 401 Unauthorized"));

    let unscoped = send_req(
        router.clone(),
        obs_reg.clone(),
        cat_reg.clone(),
        admin_cfg.clone(),
        "GET /api/v1/correlate HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer test-console-secret\r\nConnection: close\r\n\r\n",
    )
    .await;
    assert!(unscoped.starts_with("HTTP/1.1 400 Bad Request"));

    let corr_ok = send_req(
        router,
        obs_reg,
        cat_reg,
        admin_cfg,
        "GET /api/v1/correlate?db=app_db HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer test-console-secret\r\nConnection: close\r\n\r\n",
    )
    .await;
    assert!(corr_ok.starts_with("HTTP/1.1 200 OK"));
    assert!(corr_ok.contains("\"active_operations_count\":1"));
    assert!(corr_ok.contains("GetOrderDetails"));
    assert!(corr_ok.contains("0195a0b1-c2d3-7e4f-8a9b-0c1d2e3f4a5b"));
}

#[tokio::test]
async fn test_e2e_sqlcommenter_preserves_distinct_traceparent_on_global_statement_cache_hit() {
    let (connector, _, backend_parses, backend_queries) = create_mock_postgres_connector();
    let observe = ObservabilityEngine::new(ObserveConfig::default());
    let pool = Arc::new(
        TransactionPool::new(
            PoolConfig {
                pool_size: 1,
                ..Default::default()
            },
            observe.clone(),
        )
        .with_custom_connector(connector),
    );

    let client = connect_tokio_postgres_to_pool(pool.clone(), "shop", "app-api").await;

    // 1. First query with W3C traceparent A -> populates global SPECTRA_<hash> cache
    let rows_a = client
        .query(
            "/* traceparent='00-0195a0b1c2d37e4f8a9b0c1d2e3f4a5b-8a9b0c1d2e3f4a5b-01', operation='GetItemA' */ SELECT name FROM items WHERE id = $1",
            &[&1i64],
        )
        .await
        .unwrap();
    assert_eq!(rows_a[0].get::<_, &str>(0), "widget");

    // Verify backend Parse frame was stripped of Request A's traceparent so pg_prepared_statements stays trace-neutral
    {
        let qlog = backend_queries.lock().unwrap();
        assert!(
            qlog.iter().all(|q| !q.contains("traceparent")),
            "Expected backend SPECTRA_<hash> Parse SQL to be trace-neutral, got: {:?}",
            *qlog
        );
    }

    // 2. Second query with identical normalized SQL but W3C traceparent B -> hits SPECTRA_<hash> cache
    let rows_b = client
        .query(
            "/* traceparent='00-0195a0b2c2d37e4f8a9b0c1d2e3f4a5c-8a9b0c1d2e3f4a5c-01', operation='GetItemB' */ SELECT name FROM items WHERE id = $1",
            &[&2i64],
        )
        .await
        .unwrap();
    assert_eq!(rows_b[0].get::<_, &str>(0), "widget");

    // Backend only parsed the underlying statement ONCE despite varying SQLCommenter comments
    assert_eq!(
        backend_parses.load(Ordering::SeqCst),
        1,
        "Expected SQLCommenter queries to share the same SPECTRA_<hash> prepared statement"
    );

    let diag = observe.diagnostics_summary(10);
    assert!(
        diag.statement_cache_hits >= 1,
        "Expected global statement cache hit on second SQLCommenter query"
    );

    // Each recorded query must carry its OWN canonicalized UUIDv7 trace_id (never leaking A -> B)
    let trace_a = observe.query_stream(&spectrapg_observe::QueryFilter {
        trace_id: Some("0195a0b1-c2d3-7e4f-8a9b-0c1d2e3f4a5b".to_string()),
        ..Default::default()
    });
    assert_eq!(trace_a.matched_count, 1);
    assert_eq!(
        trace_a.items[0]
            .correlation
            .as_ref()
            .map(|c| (c.operation_name.as_str(), c.match_method.as_str())),
        Some(("GetItemA", "sqlcommenter_tag"))
    );

    let trace_b = observe.query_stream(&spectrapg_observe::QueryFilter {
        trace_id: Some("0195a0b2-c2d3-7e4f-8a9b-0c1d2e3f4a5c".to_string()),
        ..Default::default()
    });
    assert_eq!(trace_b.matched_count, 1);
    assert_eq!(
        trace_b.items[0]
            .correlation
            .as_ref()
            .map(|c| (c.operation_name.as_str(), c.match_method.as_str())),
        Some(("GetItemB", "sqlcommenter_tag"))
    );
}
