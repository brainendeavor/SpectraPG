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

pub fn handle_dashboard(enable_ui: bool) -> Response<Full<Bytes>> {
    if enable_ui {
        Response::builder()
            .status(StatusCode::OK)
            .header("content-type", "text/html; charset=utf-8")
            .header("cache-control", "no-cache")
            .body(Full::new(Bytes::from_static(ADMIN_DASHBOARD_HTML.as_bytes())))
            .unwrap()
    } else {
        let body = serde_json::to_vec(&json!({
            "error": "Not Found",
            "message": "Embedded Admin UI is disabled (admin.enable_ui = false)"
        }))
        .unwrap_or_default();
        Response::builder()
            .status(StatusCode::NOT_FOUND)
            .header("content-type", "application/json")
            .body(Full::new(Bytes::from(body)))
            .unwrap()
    }
}

pub fn handle_favicon() -> Response<Full<Bytes>> {
    Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "image/svg+xml")
        .header("cache-control", "public, max-age=86400")
        .body(Full::new(Bytes::from_static(FAVICON_SVG.as_bytes())))
        .unwrap()
}
