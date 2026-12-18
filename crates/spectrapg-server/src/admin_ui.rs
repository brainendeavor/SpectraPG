//! Quarantined embedded Admin UI assets & handlers (disposable leaf for Unified Console migration).
//!
//! All control-plane capabilities live under `/api/v1/*`.
//! This module only serves the standalone HTML/JS/CSS dashboard and favicon and can be
//! deleted or disabled via `admin.enable_ui = false` once the external Unified Admin UI takes over.

use bytes::Bytes;
use http::{Response, StatusCode};
use http_body_util::Full;
use serde_json::json;

pub const ADMIN_DASHBOARD_HTML: &str = include_str!("../assets/admin.html");
pub const FAVICON_SVG: &str = include_str!("../../../assets/favicon.svg");

fn build_response(status: StatusCode, content_type: &str, cache_control: Option<&str>, body: Bytes) -> Response<Full<Bytes>> {
    let mut builder = Response::builder()
        .status(status)
        .header("content-type", content_type);
    if let Some(cc) = cache_control {
        builder = builder.header("cache-control", cc);
    }
    builder.body(Full::new(body)).unwrap_or_else(|_| {
        let mut resp = Response::new(Full::new(Bytes::new()));
        *resp.status_mut() = StatusCode::INTERNAL_SERVER_ERROR;
        resp
    })
}

pub fn handle_dashboard(enable_ui: bool) -> Response<Full<Bytes>> {
    if enable_ui {
        build_response(
            StatusCode::OK,
            "text/html; charset=utf-8",
            Some("no-cache"),
            Bytes::from_static(ADMIN_DASHBOARD_HTML.as_bytes()),
        )
    } else {
        let body = serde_json::to_vec(&json!({
            "error": "Not Found",
            "message": "Embedded Admin UI is disabled (admin.enable_ui = false)"
        }))
        .unwrap_or_default();
        build_response(
            StatusCode::NOT_FOUND,
            "application/json",
            None,
            Bytes::from(body),
        )
    }
}

pub fn handle_favicon() -> Response<Full<Bytes>> {
    build_response(
        StatusCode::OK,
        "image/svg+xml",
        Some("public, max-age=86400"),
        Bytes::from_static(FAVICON_SVG.as_bytes()),
    )
}
