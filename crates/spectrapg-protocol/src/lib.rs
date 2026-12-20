pub mod auth;
pub mod decoder;
pub mod frame;
pub mod hash;

pub use auth::{ScramSha256Client, compute_pg_md5_password, encode_password_message};
pub use decoder::{
    DecodedValue, OID_BOOL, OID_BPCHAR, OID_BYTEA, OID_FLOAT4, OID_FLOAT8, OID_INT2, OID_INT4,
    OID_INT8, OID_JSON, OID_JSONB, OID_TEXT, OID_TIMESTAMP, OID_TIMESTAMPTZ, OID_UUID, OID_VARCHAR,
    decode_bind_params, decode_wire_value, reconstruct_sql_with_params, resolve_format_code,
};
pub use frame::{
    BackendFrame, BackendMessage, CANCEL_REQUEST_CODE, FieldDescription, FrontendFrame,
    FrontendMessage, GSSENC_REQUEST_CODE, PG_PROTOCOL_V3, PgWireError, ProtocolError,
    SSL_REQUEST_CODE, StartupPacket, TxState, WireFrame, encode_auth_ok, encode_backend_key_data,
    encode_bind_complete, encode_close_complete, encode_close_frame, encode_command_complete,
    encode_describe_frame, encode_error_response, encode_no_data, encode_parameter_status,
    encode_parse_complete, encode_parse_frame, encode_ready_for_query, encode_simple_query_frame,
    encode_ssl_rejection, encode_sync_frame, encode_text_result_set, rewrite_bind_frame_stmt,
};
pub use hash::{
    SessionCommand, canonicalize_trace_id, classify_sql_command, compute_statement_hash,
    compute_statement_hash_scoped, extract_optional_trace_tags, extract_set_config_local,
    normalize_sql, strip_leading_sql_comments, strip_sql_block_comments,
};

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::{BufMut, BytesMut};

    #[test]
    fn test_startup_packet_roundtrip() {
        let raw = StartupPacket::encode_startup(&[
            ("user", "postgres"),
            ("database", "orders_db"),
            ("application_name", "spectra-flux"),
        ]);
        let mut buf = BytesMut::from(&raw[..]);
        let pkt = StartupPacket::try_read(&mut buf)
            .expect("valid startup")
            .expect("complete packet");
        match pkt {
            StartupPacket::StartupMessage {
                protocol_version,
                params,
                ..
            } => {
                assert_eq!(protocol_version, PG_PROTOCOL_V3);
                assert_eq!(params.get("user").map(String::as_str), Some("postgres"));
                assert_eq!(
                    params.get("database").map(String::as_str),
                    Some("orders_db")
                );
                assert_eq!(
                    params.get("application_name").map(String::as_str),
                    Some("spectra-flux")
                );
            }
            _ => panic!("Expected StartupMessage"),
        }
    }

    #[test]
    fn test_parse_and_bind_rewrite_zero_copy() {
        let p_bytes = encode_parse_frame(
            "s1",
            "SELECT id, total FROM orders WHERE customer_id = $1",
            &[OID_UUID],
        );
        let mut buf = BytesMut::from(&p_bytes[..]);
        let wf = WireFrame::try_read(&mut buf).unwrap().unwrap();
        let msg = FrontendMessage::parse(&wf).unwrap();
        assert_eq!(
            msg,
            FrontendMessage::Parse {
                stmt_name: "s1".to_string(),
                query: "SELECT id, total FROM orders WHERE customer_id = $1".to_string(),
                param_oids: vec![OID_UUID],
            }
        );

        // Build a Bind frame referencing "s1" with 1 binary UUID parameter
        let uuid_val = uuid::Uuid::parse_str("550e8400-e29b-41d4-a716-446655440000").unwrap();
        let mut bind_body = BytesMut::new();
        bind_body.put_slice(b"\0"); // unnamed portal
        bind_body.put_slice(b"s1\0"); // statement "s1"
        bind_body.put_u16(1); // 1 format code
        bind_body.put_i16(1); // binary format
        bind_body.put_u16(1); // 1 parameter
        bind_body.put_i32(16); // 16 bytes
        bind_body.put_slice(uuid_val.as_bytes());
        bind_body.put_u16(1); // 1 result format
        bind_body.put_i16(0); // text result

        let mut bind_raw = BytesMut::new();
        bind_raw.put_u8(b'B');
        bind_raw.put_u32((4 + bind_body.len()) as u32);
        bind_raw.put_slice(&bind_body);

        let bind_wf = WireFrame::try_read(&mut bind_raw).unwrap().unwrap();
        let global_name = compute_statement_hash(
            "SELECT id, total FROM orders WHERE customer_id = $1",
            &[OID_UUID],
        );
        assert!(global_name.starts_with("SPECTRA_"));

        let rewritten_bytes = rewrite_bind_frame_stmt(&bind_wf, &global_name).unwrap();
        let mut rbuf = BytesMut::from(&rewritten_bytes[..]);
        let rwf = WireFrame::try_read(&mut rbuf).unwrap().unwrap();
        match FrontendMessage::parse(&rwf).unwrap() {
            FrontendMessage::Bind {
                portal_name,
                stmt_name,
                param_formats,
                params,
                ..
            } => {
                assert_eq!(portal_name, "");
                assert_eq!(stmt_name, global_name);
                let decoded = decode_bind_params(&param_formats, &params, &[OID_UUID]);
                assert_eq!(
                    decoded,
                    vec![DecodedValue::Uuid(
                        "550e8400-e29b-41d4-a716-446655440000".to_string()
                    )]
                );
                let reconstructed = reconstruct_sql_with_params(
                    "SELECT id, total FROM orders WHERE customer_id = $1",
                    &decoded,
                );
                assert_eq!(
                    reconstructed,
                    "SELECT id, total FROM orders WHERE customer_id = '550e8400-e29b-41d4-a716-446655440000'::uuid"
                );
            }
            _ => panic!("Expected Bind"),
        }
    }

    #[test]
    fn test_statement_hash_ignores_sqlcommenter_and_whitespace() {
        let h1 = compute_statement_hash("SELECT * FROM users WHERE id = $1;", &[OID_INT8]);
        let h2 = compute_statement_hash(
            "/* traceparent='00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01',action='get_user' */  SELECT  *   FROM users\nWHERE id = $1",
            &[OID_INT8],
        );
        assert_eq!(h1, h2);

        let tags = extract_optional_trace_tags(
            "/* traceparent='00-abc-def-01', operation='GetOrder' */ SELECT * FROM orders",
        );
        assert_eq!(
            tags.get("traceparent").map(String::as_str),
            Some("00-abc-def-01")
        );
        assert_eq!(tags.get("operation").map(String::as_str), Some("GetOrder"));
    }

    #[test]
    fn test_session_command_classification() {
        assert_eq!(classify_sql_command("BEGIN;"), Some(SessionCommand::Begin));
        assert_eq!(
            classify_sql_command("COMMIT"),
            Some(SessionCommand::Commit)
        );
        assert_eq!(
            classify_sql_command("SET application_name = 'my-service'"),
            Some(SessionCommand::SetSession {
                key: "application_name".to_string(),
                value: "my-service".to_string()
            })
        );
        assert_eq!(
            classify_sql_command("SET LOCAL role TO 'authenticated'"),
            Some(SessionCommand::SetLocal {
                key: "role".to_string(),
                value: "authenticated".to_string()
            })
        );
        assert_eq!(
            classify_sql_command("show pools;"),
            Some(SessionCommand::AdminCommand("SHOW POOLS".to_string()))
        );
    }

    #[test]
    fn test_pg_md5_and_scram_sha256_handshake() {
        // PostgreSQL official MD5 test vector: user="postgres", password="password", salt=[1,2,3,4]
        let md5_hash = compute_pg_md5_password("postgres", "password", &[1, 2, 3, 4]);
        assert!(md5_hash.starts_with("md5"));
        assert_eq!(md5_hash.len(), 35);

        // SCRAM-SHA-256 RFC 5802 / PostgreSQL SASL test vector
        let mut scram = ScramSha256Client::with_nonce("pencil", "rOprNGfwEbeRWgbNEkqO");
        assert_eq!(
            scram.client_first_message(),
            "n,,n=,r=rOprNGfwEbeRWgbNEkqO"
        );
        let init_frame = scram.encode_sasl_initial_response();
        assert_eq!(init_frame[0], b'p');

        let server_first = b"r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096";
        let final_frame = scram
            .process_server_first(server_first)
            .expect("valid SCRAM server-first");
        assert_eq!(final_frame[0], b'p');
        let final_body = std::str::from_utf8(&final_frame[5..]).unwrap();
        assert!(final_body.starts_with("c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,p="));
    }

    #[test]
    fn test_canonicalize_trace_id_and_set_config_local() {
        assert_eq!(
            canonicalize_trace_id("00-0195a0b1c2d37e4f8a9b0c1d2e3f4a5b-8a9b0c1d2e3f4a5b-01"),
            "0195a0b1-c2d3-7e4f-8a9b-0c1d2e3f4a5b"
        );
        assert_eq!(
            canonicalize_trace_id("0195A0B1C2D37E4F8A9B0C1D2E3F4A5B"),
            "0195a0b1-c2d3-7e4f-8a9b-0c1d2e3f4a5b"
        );
        assert_eq!(
            canonicalize_trace_id("0195A0B1-C2D3-7E4F-8A9B-0C1D2E3F4A5B"),
            "0195a0b1-c2d3-7e4f-8a9b-0c1d2e3f4a5b"
        );
        assert_eq!(canonicalize_trace_id("trace-custom-42"), "trace-custom-42");

        // Transaction-local parameterized set_config
        let params = vec![DecodedValue::Text(
            "0195a0b1-c2d3-7e4f-8a9b-0c1d2e3f4a5b".to_string(),
        )];
        assert_eq!(
            extract_set_config_local(
                "SELECT set_config('request.spectra.trace_id', $1, true)",
                &params
            ),
            Some((
                "request.spectra.trace_id".to_string(),
                "0195a0b1-c2d3-7e4f-8a9b-0c1d2e3f4a5b".to_string()
            ))
        );
        // Session-scoped set_config(..., false) must NOT match
        assert_eq!(
            extract_set_config_local(
                "SELECT set_config('request.spectra.trace_id', $1, false)",
                &params
            ),
            None
        );
    }

    #[test]
    fn test_sqlcommenter_literal_safety_percent_decode_and_marginalia() {
        // 1. String literal & dollar-quoted spoofing must NOT be parsed as trace tags
        let spoofed_single = "INSERT INTO notes (body) VALUES ('/* traceparent=''00-0195a0b1c2d37e4f8a9b0c1d2e3f4a5b-8a9b0c1d2e3f4a5b-01'' */')";
        assert!(extract_optional_trace_tags(spoofed_single).is_empty());

        let spoofed_dollar = "SELECT $$/* traceparent='00-0195a0b1c2d37e4f8a9b0c1d2e3f4a5b-8a9b0c1d2e3f4a5b-01' */$$";
        assert!(extract_optional_trace_tags(spoofed_dollar).is_empty());

        // 2. Official Google SQLCommenter percent-decoding
        let encoded = "/*action='get%20order',controller='orders',route='%2Fapi%2Fv1%2Forders',traceparent='00-0195a0b1c2d37e4f8a9b0c1d2e3f4a5b-8a9b0c1d2e3f4a5b-01'*/ SELECT * FROM orders";
        let tags = extract_optional_trace_tags(encoded);
        assert_eq!(tags.get("action").map(String::as_str), Some("get order"));
        assert_eq!(tags.get("controller").map(String::as_str), Some("orders"));
        assert_eq!(tags.get("route").map(String::as_str), Some("/api/v1/orders"));
        assert_eq!(
            tags.get("traceparent").map(String::as_str),
            Some("00-0195a0b1c2d37e4f8a9b0c1d2e3f4a5b-8a9b0c1d2e3f4a5b-01")
        );

        // 3. Rails query_log_tags / Marginalia key:value syntax
        let marginalia = "SELECT * FROM users /*application:storefront,controller:users,action:show,traceparent:00-0195a0b1c2d37e4f8a9b0c1d2e3f4a5b-8a9b0c1d2e3f4a5b-01*/";
        let m_tags = extract_optional_trace_tags(marginalia);
        assert_eq!(m_tags.get("application").map(String::as_str), Some("storefront"));
        assert_eq!(m_tags.get("controller").map(String::as_str), Some("users"));
        assert_eq!(m_tags.get("action").map(String::as_str), Some("show"));
        assert_eq!(
            m_tags.get("traceparent").map(String::as_str),
            Some("00-0195a0b1c2d37e4f8a9b0c1d2e3f4a5b-8a9b0c1d2e3f4a5b-01")
        );

        // 4. Comment stripping preserves string literals
        assert_eq!(
            strip_leading_sql_comments("  /* traceparent='00-abc' */  SELECT * FROM items"),
            "SELECT * FROM items"
        );
        assert_eq!(
            strip_sql_block_comments("/* traceparent='00-abc' */ SELECT '/* keep */' FROM items"),
            "SELECT '/* keep */' FROM items"
        );
    }
}
