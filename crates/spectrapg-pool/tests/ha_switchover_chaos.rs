use async_trait::async_trait;
use bytes::{BufMut, BytesMut};
use parking_lot::Mutex;
use spectrapg_ha::{
    FailoverReason, HaConfig, HaCoordinator, HaMode, NodeProbeResult, NodeRole, TopologyProber,
};
use spectrapg_observe::{ObservabilityEngine, ObserveConfig};
use spectrapg_pool::{AsyncWireStream, PoolConfig, PoolRouter, RoutedBackendConnector, TransactionPool};
use spectrapg_protocol::{
    BackendMessage, FrontendMessage, OID_INT4, StartupPacket, TxState, WireFrame, encode_auth_ok,
    encode_backend_key_data, encode_bind_complete, encode_command_complete,
    encode_error_response, encode_parameter_status, encode_parse_complete,
    encode_parse_frame, encode_ready_for_query, encode_simple_query_frame, encode_sync_frame,
    encode_text_result_set,
};
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

fn encode_bind_frame(
    portal: &str,
    stmt: &str,
    param_formats: &[i16],
    params: &[Option<&[u8]>],
) -> bytes::Bytes {
    let mut payload = BytesMut::new();
    payload.put_slice(portal.as_bytes());
    payload.put_u8(0);
    payload.put_slice(stmt.as_bytes());
    payload.put_u8(0);
    payload.put_u16(param_formats.len() as u16);
    for &f in param_formats {
        payload.put_i16(f);
    }
    payload.put_u16(params.len() as u16);
    for p in params {
        match p {
            Some(b) => {
                payload.put_i32(b.len() as i32);
                payload.put_slice(b);
            }
            None => payload.put_i32(-1),
        }
    }
    payload.put_u16(0); // result formats: all text
    let mut frame = BytesMut::with_capacity(5 + payload.len());
    frame.put_u8(b'B');
    frame.put_u32((4 + payload.len()) as u32);
    frame.put_slice(&payload);
    frame.freeze()
}

fn encode_execute_frame(portal: &str, max_rows: i32) -> bytes::Bytes {
    let mut payload = BytesMut::new();
    payload.put_slice(portal.as_bytes());
    payload.put_u8(0);
    payload.put_i32(max_rows);
    let mut frame = BytesMut::with_capacity(5 + payload.len());
    frame.put_u8(b'E');
    frame.put_u32((4 + payload.len()) as u32);
    frame.put_slice(&payload);
    frame.freeze()
}

#[derive(Clone)]
struct MockNodeState {
    label: &'static str,
    is_primary: Arc<AtomicBool>,
    live_connections: Arc<AtomicUsize>,
    parse_frames: Arc<AtomicUsize>,
    executed_queries: Arc<AtomicUsize>,
}

impl MockNodeState {
    fn new(label: &'static str, primary: bool) -> Self {
        Self {
            label,
            is_primary: Arc::new(AtomicBool::new(primary)),
            live_connections: Arc::new(AtomicUsize::new(0)),
            parse_frames: Arc::new(AtomicUsize::new(0)),
            executed_queries: Arc::new(AtomicUsize::new(0)),
        }
    }
}

/// Spawns a single mock PGv3 backend stream that tracks prepared `SPECTRA_*` statements per
/// connection, enforces `26000 invalid_sql_statement_name` if a `Bind` references an unprepared
/// statement, answers `SELECT pg_is_in_recovery(), current_setting('transaction_read_only')`,
/// and returns `25006 read_only_sql_transaction` if demoted while serving a write/query.
fn spawn_mock_pg_node_stream(node: MockNodeState) -> Box<dyn AsyncWireStream> {
    let (client_end, mut server_end) = tokio::io::duplex(65_536);
    node.live_connections.fetch_add(1, Ordering::SeqCst);

    tokio::spawn(async move {
        struct ConnGuard(Arc<AtomicUsize>);
        impl Drop for ConnGuard {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::SeqCst);
            }
        }
        let _guard = ConnGuard(node.live_connections.clone());

        let mut buf = BytesMut::with_capacity(8192);
        // 1. Startup handshake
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

        let mut hs = BytesMut::new();
        hs.put_slice(&encode_auth_ok());
        hs.put_slice(&encode_parameter_status("server_version", "16.2-ha-mock"));
        hs.put_slice(&encode_parameter_status("client_encoding", "UTF8"));
        hs.put_slice(&encode_backend_key_data(1001, 2002));
        hs.put_slice(&encode_ready_for_query(TxState::Idle));
        if server_end.write_all(&hs).await.is_err() {
            return;
        }

        let mut prepared: HashSet<String> = HashSet::new();
        let mut pending_err: Option<(&'static str, &'static str)> = None;

        loop {
            while let Ok(Some(frame)) = WireFrame::try_read(&mut buf) {
                match FrontendMessage::parse(&frame) {
                    Ok(FrontendMessage::SimpleQuery { sql }) => {
                        let lower = sql.to_ascii_lowercase();
                        if lower.contains("pg_is_in_recovery") {
                            let is_prim = node.is_primary.load(Ordering::SeqCst);
                            let in_rec = if is_prim { "f" } else { "t" };
                            let tx_ro = if is_prim { "off" } else { "on" };
                            let resp = encode_text_result_set(
                                &["pg_is_in_recovery", "current_setting"],
                                &[vec![in_rec.to_string(), tx_ro.to_string()]],
                                "SELECT 1",
                                TxState::Idle,
                            );
                            if server_end.write_all(&resp).await.is_err() {
                                return;
                            }
                        } else if !node.is_primary.load(Ordering::SeqCst) {
                            let mut out = BytesMut::new();
                            out.put_slice(&encode_error_response(
                                "ERROR",
                                "25006",
                                "cannot execute statement in a read-only transaction",
                            ));
                            out.put_slice(&encode_ready_for_query(TxState::Idle));
                            if server_end.write_all(&out).await.is_err() {
                                return;
                            }
                        } else {
                            node.executed_queries.fetch_add(1, Ordering::SeqCst);
                            let resp = encode_text_result_set(
                                &["node"],
                                &[vec![node.label.to_string()]],
                                "SELECT 1",
                                TxState::Idle,
                            );
                            if server_end.write_all(&resp).await.is_err() {
                                return;
                            }
                        }
                    }
                    Ok(FrontendMessage::Parse { stmt_name, .. }) => {
                        assert!(
                            stmt_name.starts_with("SPECTRA_"),
                            "expected SPECTRA_* statement name, got {}",
                            stmt_name
                        );
                        prepared.insert(stmt_name);
                        node.parse_frames.fetch_add(1, Ordering::SeqCst);
                        if server_end.write_all(&encode_parse_complete()).await.is_err() {
                            return;
                        }
                    }
                    Ok(FrontendMessage::Bind { stmt_name, .. }) => {
                        if !prepared.contains(&stmt_name) {
                            pending_err = Some((
                                "26000",
                                "prepared statement does not exist on backend",
                            ));
                        } else if !node.is_primary.load(Ordering::SeqCst) {
                            pending_err = Some((
                                "25006",
                                "cannot execute statement in a read-only transaction",
                            ));
                        } else if server_end.write_all(&encode_bind_complete()).await.is_err() {
                            return;
                        }
                    }
                    Ok(FrontendMessage::Execute { .. }) => {
                        if let Some((code, msg)) = pending_err.take() {
                            let _ = server_end
                                .write_all(&encode_error_response("ERROR", code, msg))
                                .await;
                        } else if !node.is_primary.load(Ordering::SeqCst) {
                            let _ = server_end
                                .write_all(&encode_error_response(
                                    "ERROR",
                                    "25006",
                                    "cannot execute statement in a read-only transaction",
                                ))
                                .await;
                        } else {
                            node.executed_queries.fetch_add(1, Ordering::SeqCst);
                            let mut dr = BytesMut::new();
                            dr.put_u8(b'D');
                            let val = node.label.as_bytes();
                            dr.put_u32((4 + 2 + 4 + val.len()) as u32);
                            dr.put_u16(1);
                            dr.put_i32(val.len() as i32);
                            dr.put_slice(val);
                            let _ = server_end.write_all(&dr).await;
                            let _ = server_end
                                .write_all(&encode_command_complete("SELECT 1"))
                                .await;
                        }
                    }
                    Ok(FrontendMessage::Sync) => {
                        if let Some((code, msg)) = pending_err.take() {
                            let _ = server_end
                                .write_all(&encode_error_response("ERROR", code, msg))
                                .await;
                        }
                        if server_end
                            .write_all(&encode_ready_for_query(TxState::Idle))
                            .await
                            .is_err()
                        {
                            return;
                        }
                    }
                    Ok(FrontendMessage::Terminate) | Err(_) => return,
                    _ => {}
                }
            }
            if server_end.read_buf(&mut buf).await.unwrap_or(0) == 0 {
                return;
            }
        }
    });

    Box::new(client_end)
}

struct ChaosProber {
    roles: Mutex<Vec<NodeRole>>,
    node1: MockNodeState,
    node2: MockNodeState,
}

#[async_trait]
impl TopologyProber for ChaosProber {
    async fn probe_all(&self) -> Vec<NodeProbeResult> {
        let roles = self.roles.lock().clone();
        roles
            .into_iter()
            .enumerate()
            .map(|(i, role)| NodeProbeResult {
                index: i,
                role,
                rtt_ms: Some(1),
                patroni_state: Some("running".to_string()),
                timeline: Some(1),
            })
            .collect()
    }

    async fn verify_writable_primary(&self, upstream_url: &str) -> anyhow::Result<bool> {
        if upstream_url.contains("node-1") {
            Ok(self.node1.is_primary.load(Ordering::SeqCst))
        } else if upstream_url.contains("node-2") {
            Ok(self.node2.is_primary.load(Ordering::SeqCst))
        } else {
            Ok(false)
        }
    }
}

/// Reads backend frames from a client stream until `ReadyForQuery ('Z')`, returning
/// `(data_rows, optional_sqlstate)`.
async fn read_client_until_ready(
    stream: &mut tokio::io::DuplexStream,
    buf: &mut BytesMut,
) -> (Vec<String>, Option<String>) {
    let mut rows = Vec::new();
    let mut err_code = None;
    loop {
        while let Ok(Some(frame)) = WireFrame::try_read(buf) {
            match BackendMessage::parse(&frame).unwrap() {
                BackendMessage::DataRow { columns } => {
                    if let Some(Some(b)) = columns.first() {
                        rows.push(String::from_utf8_lossy(b).to_string());
                    }
                }
                BackendMessage::ErrorResponse(e) => {
                    err_code = Some(e.code);
                }
                BackendMessage::ReadyForQuery { .. } => {
                    return (rows, err_code);
                }
                _ => {}
            }
        }
        let n = stream.read_buf(buf).await.expect("client read");
        assert!(n > 0, "client TCP stream unexpectedly closed");
    }
}

#[tokio::test]
async fn chaos_zero_drop_switchover_32_concurrent_clients_and_prepared_cache() {
    let node1 = MockNodeState::new("node-1", true);
    let node2 = MockNodeState::new("node-2", false);

    let prober = Arc::new(ChaosProber {
        roles: Mutex::new(vec![
            NodeRole::Primary,
            NodeRole::Replica { lag_bytes: Some(0) },
        ]),
        node1: node1.clone(),
        node2: node2.clone(),
    });

    let ha_cfg = HaConfig {
        mode: HaMode::Patroni,
        upstreams: vec![
            "postgresql://app:pw@node-1.internal:5432/appdb".to_string(),
            "postgresql://app:pw@node-2.internal:5432/appdb".to_string(),
        ],
        patroni_endpoints: vec![
            "http://node-1.internal:8008".to_string(),
            "http://node-2.internal:8008".to_string(),
        ],
        probe_interval_ms: 40,
        probe_timeout_ms: 200,
        failover_hold_timeout_ms: 5_000,
        unhealthy_threshold: 2,
        ..Default::default()
    };

    let coord = HaCoordinator::spawn("appdb", ha_cfg, prober.clone());
    let _ = coord.wait_for_healthy_primary().await.expect("node-1 healthy");

    let n1 = node1.clone();
    let n2 = node2.clone();
    let routed_connector: RoutedBackendConnector = Arc::new(move |addr: String| {
        let target = if addr.contains("node-1") {
            n1.clone()
        } else {
            n2.clone()
        };
        Box::pin(async move { Ok(spawn_mock_pg_node_stream(target)) })
    });

    let observe = ObservabilityEngine::new(ObserveConfig::default()).spawn_background_worker();
    let pool_cfg =
        PoolConfig::from_postgres_url("postgresql://app:pw@node-1.internal:5432/appdb", 8)
            .unwrap();
    let pool = TransactionPool::new(pool_cfg, observe)
        .with_custom_routed_connector(routed_connector)
        .with_ha_coordinator(coord.clone(), 2);

    let router = Arc::new(PoolRouter::new(vec!["spectrapg".to_string()]));
    let pool_arc = router.register_pool("appdb", pool);

    // Phase 1: Warm up on Node 1 and verify Extended Query `SPECTRA_*` works
    let (mut client_warm, server_warm) = tokio::io::duplex(65_536);
    let r_warm = router.clone();
    tokio::spawn(async move {
        let _ = r_warm
            .handle_client_stream(server_warm, "127.0.0.1:40001".to_string())
            .await;
    });
    let mut wbuf = BytesMut::new();
    client_warm
        .write_all(&StartupPacket::encode_startup(&[
            ("user", "app"),
            ("database", "appdb"),
        ]))
        .await
        .unwrap();
    let (_, err) = read_client_until_ready(&mut client_warm, &mut wbuf).await;
    assert!(err.is_none());

    // Parse + Bind + Execute + Sync on Node 1
    let mut req = BytesMut::new();
    req.put_slice(&encode_parse_frame(
        "s_get_item",
        "SELECT id FROM items WHERE id = $1",
        &[OID_INT4],
    ));
    req.put_slice(&encode_bind_frame("", "s_get_item", &[0], &[Some(b"42")]));
    req.put_slice(&encode_execute_frame("", 0));
    req.put_slice(&encode_sync_frame());
    client_warm.write_all(&req).await.unwrap();
    let (rows, err) = read_client_until_ready(&mut client_warm, &mut wbuf).await;
    assert!(err.is_none());
    assert_eq!(rows, vec!["node-1".to_string()]);
    assert!(node1.parse_frames.load(Ordering::SeqCst) >= 1);

    // Phase 2: Engage switchover gate (1.5s promotion gap) and fire 32 concurrent clients!
    node1.is_primary.store(false, Ordering::SeqCst);
    *prober.roles.lock() = vec![
        NodeRole::Replica { lag_bytes: Some(0) },
        NodeRole::Unreachable {
            reason: "promoting".to_string(),
        },
    ];
    coord.trigger_reactive_failover(FailoverReason::SqlState57P01);
    assert_eq!(coord.current_state().as_str(), "switching");

    let mut client_tasks = Vec::with_capacity(32);
    for idx in 0..32usize {
        let r = router.clone();
        client_tasks.push(tokio::spawn(async move {
            let (mut c_stream, s_stream) = tokio::io::duplex(65_536);
            tokio::spawn(async move {
                let _ = r
                    .handle_client_stream(s_stream, format!("127.0.0.1:{}", 41000 + idx))
                    .await;
            });

            let mut buf = BytesMut::new();
            c_stream
                .write_all(&StartupPacket::encode_startup(&[
                    ("user", "app"),
                    ("database", "appdb"),
                ]))
                .await
                .unwrap();
            let (_, hs_err) = read_client_until_ready(&mut c_stream, &mut buf).await;
            assert!(hs_err.is_none());

            // Client executes prepared statement `s_get_item` right during the switchover hold window
            let mut pipe = BytesMut::new();
            pipe.put_slice(&encode_parse_frame(
                "s_get_item",
                "SELECT id FROM items WHERE id = $1",
                &[OID_INT4],
            ));
            pipe.put_slice(&encode_bind_frame("", "s_get_item", &[0], &[Some(b"99")]));
            pipe.put_slice(&encode_execute_frame("", 0));
            pipe.put_slice(&encode_sync_frame());
            c_stream.write_all(&pipe).await.unwrap();

            let (rows, err) = read_client_until_ready(&mut c_stream, &mut buf).await;
            assert!(
                err.is_none(),
                "client {} got unexpected error during zero-drop switchover: {:?}",
                idx,
                err
            );
            assert_eq!(
                rows,
                vec!["node-2".to_string()],
                "client {} should have been served by promoted node-2",
                idx
            );
        }));
    }

    // Hold for 500ms (simulating promotion gap) while all 32 clients wait seamlessly in the gate
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(
        coord.held_transactions() > 0,
        "expected concurrent clients to be held in failover gate"
    );

    // Promote Node 2!
    node2.is_primary.store(true, Ordering::SeqCst);
    *prober.roles.lock() = vec![
        NodeRole::Replica { lag_bytes: Some(0) },
        NodeRole::Primary,
    ];
    let _ = coord.trigger_immediate_probe().await;

    // Wait for all 32 concurrent clients to complete cleanly with 0 errors
    for t in client_tasks {
        t.await.expect("client task panicked");
    }

    // Reuse the original warm client (whose client_stmts already has `s_get_item` from Node 1!)
    // Send ONLY Bind + Execute + Sync (no Parse!) -> SpectraPG MUST transparently re-prepare
    // `SPECTRA_<hash>` on Node 2 with zero `26000` errors!
    let mut reuse_pipe = BytesMut::new();
    reuse_pipe.put_slice(&encode_bind_frame("", "s_get_item", &[0], &[Some(b"77")]));
    reuse_pipe.put_slice(&encode_execute_frame("", 0));
    reuse_pipe.put_slice(&encode_sync_frame());
    client_warm.write_all(&reuse_pipe).await.unwrap();
    let (rows2, err2) = read_client_until_ready(&mut client_warm, &mut wbuf).await;
    assert!(
        err2.is_none(),
        "expected zero 26000 errors on transparent SPECTRA_* re-prepare, got {:?}",
        err2
    );
    assert_eq!(rows2, vec!["node-2".to_string()]);
    assert!(
        node2.parse_frames.load(Ordering::SeqCst) >= 1,
        "Node 2 should have received auto-injected SPECTRA_* Parse frames"
    );

    // Verify all stale Node 1 backend connections were evicted (dropped to 0)
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        node1.live_connections.load(Ordering::SeqCst),
        0,
        "all old Node 1 connections should be closed"
    );

    // Verify PgBouncer Wire Admin Console `SHOW DATABASES` and `SHOW HA`
    let show_db_bytes = router.execute_admin_command("SHOW DATABASES");
    let show_db_str = String::from_utf8_lossy(&show_db_bytes);
    assert!(show_db_str.contains("ha_state"));
    assert!(show_db_str.contains("active_upstream"));
    assert!(show_db_str.contains("node-2.internal:5432"));

    let show_ha_bytes = router.execute_admin_command("SHOW HA");
    let show_ha_str = String::from_utf8_lossy(&show_ha_bytes);
    assert!(show_ha_str.contains("node-1.internal:5432"));
    assert!(show_ha_str.contains("node-2.internal:5432"));
    assert!(show_ha_str.contains("healthy"));

    // Verify failover timeout returns clean SQLSTATE 57P03 without dropping client TCP socket
    let short_cfg = HaConfig {
        mode: HaMode::Patroni,
        upstreams: vec![
            "postgresql://app:pw@node-1.internal:5432/appdb".to_string(),
            "postgresql://app:pw@node-2.internal:5432/appdb".to_string(),
        ],
        patroni_endpoints: vec![
            "http://node-1.internal:8008".to_string(),
            "http://node-2.internal:8008".to_string(),
        ],
        probe_interval_ms: 40,
        probe_timeout_ms: 100,
        failover_hold_timeout_ms: 150,
        unhealthy_threshold: 1,
        ..Default::default()
    };
    let down_prober = Arc::new(ChaosProber {
        roles: Mutex::new(vec![
            NodeRole::Unreachable {
                reason: "quorum lost".to_string(),
            },
            NodeRole::Unreachable {
                reason: "quorum lost".to_string(),
            },
        ]),
        node1: MockNodeState::new("node-1", false),
        node2: MockNodeState::new("node-2", false),
    });
    let down_coord = HaCoordinator::spawn("downdb", short_cfg, down_prober);
    let down_obs = ObservabilityEngine::new(ObserveConfig::default()).spawn_background_worker();
    let down_pool = TransactionPool::new(
        PoolConfig::from_postgres_url("postgresql://app:pw@node-1.internal:5432/downdb", 4)
            .unwrap(),
        down_obs,
    )
    .with_ha_coordinator(down_coord.clone(), 0);
    let (mut dc, ds) = tokio::io::duplex(65_536);
    tokio::spawn(async move {
        let _ = down_pool
            .handle_client_stream(ds, "127.0.0.1:42000".to_string())
            .await;
    });
    let mut dbuf = BytesMut::new();
    dc.write_all(&StartupPacket::encode_startup(&[
        ("user", "app"),
        ("database", "downdb"),
    ]))
    .await
    .unwrap();
    let (_, _) = read_client_until_ready(&mut dc, &mut dbuf).await;
    dc.write_all(&encode_simple_query_frame("SELECT 1"))
        .await
        .unwrap();
    let (_, timeout_code) = read_client_until_ready(&mut dc, &mut dbuf).await;
    assert_eq!(timeout_code.as_deref(), Some("57P03"));

    let _ = pool_arc;
    coord.shutdown();
    down_coord.shutdown();
}
