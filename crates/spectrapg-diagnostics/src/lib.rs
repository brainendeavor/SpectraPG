use serde_json::{json, Map, Value};

include!(concat!(env!("OUT_DIR"), "/diagnostics_generated.rs"));

pub const ENV_DOCS_BASE_URL: &str = "SPECTRA_DOCS_BASE_URL";
pub const DEFAULT_DOCS_BASE_URL: &str = "https://fullspectra.io/~";
pub const DOCS_BASE_URL: &str = SWITCHBOARD_BASE_URL;

pub fn resolve_docs_url_from_base(base: &str, code: &str) -> String {
    let trimmed = base.trim().trim_end_matches('/');
    let effective = if trimmed.is_empty() {
        DEFAULT_DOCS_BASE_URL
    } else {
        trimmed
    };
    if effective.ends_with("/err") {
        format!("{}/{}", effective, code)
    } else {
        format!("{}/err/{}", effective, code)
    }
}

pub fn docs_base_url() -> String {
    std::env::var(ENV_DOCS_BASE_URL)
        .ok()
        .map(|v| v.trim().trim_end_matches('/').to_string())
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| DEFAULT_DOCS_BASE_URL.to_string())
}

pub fn resolve_docs_url(code: &str) -> String {
    resolve_docs_url_from_base(&docs_base_url(), code)
}
pub const HEADER_DIAGNOSTIC_SCHEMA: &str = "x-spectra-diagnostic-schema";
pub const HEADER_ERROR_CODE: &str = "x-spectra-error-code";
pub const HEADER_TRACE_ID: &str = "x-spectra-trace-id";
pub const HEADER_HLC: &str = "x-spectra-hlc";

pub type PgErrorCode = DiagnosticDef;

#[derive(Debug, Clone)]
pub struct DiagnosticEnvelope {
    def: &'static DiagnosticDef,
    message: String,
    hint: Option<String>,
    http_status: Option<u16>,
    trace_id: Option<String>,
    hlc: Option<String>,
    context: Option<Value>,
}

impl DiagnosticEnvelope {
    pub fn with_hint(mut self, hint: impl Into<String>) -> Self {
        self.hint = Some(hint.into());
        self
    }

    pub fn with_http_status(mut self, status: u16) -> Self {
        self.http_status = Some(status);
        self
    }

    pub fn with_trace_id(mut self, trace_id: impl Into<String>) -> Self {
        self.trace_id = Some(trace_id.into());
        self
    }

    pub fn with_hlc(mut self, hlc: impl Into<String>) -> Self {
        self.hlc = Some(hlc.into());
        self
    }

    pub fn with_context(mut self, context: Value) -> Self {
        self.context = Some(context);
        self
    }

    pub fn code(&self) -> &'static str {
        self.def.code
    }

    pub fn http_status(&self) -> u16 {
        self.http_status.or(self.def.http_status).unwrap_or(500)
    }

    pub fn pg_wire_detail(&self) -> String {
        match &self.trace_id {
            Some(tid) => format!(
                "code={} trace_id={} schema={}",
                self.def.code, tid, DIAGNOSTIC_ENVELOPE_SCHEMA
            ),
            None => format!("code={} schema={}", self.def.code, DIAGNOSTIC_ENVELOPE_SCHEMA),
        }
    }

    pub fn pg_wire_hint(&self) -> String {
        let hint = self.hint.as_deref().unwrap_or(self.def.default_hint);
        format!("{} — {}", hint, self.def.docs_url())
    }

    pub fn to_diagnostic_value(&self) -> Value {
        let mut diag = Map::new();
        diag.insert("code".into(), json!(self.def.code));
        diag.insert("service".into(), json!(self.def.service));
        diag.insert("domain".into(), json!(self.def.domain));
        diag.insert("kind".into(), json!(self.def.kind));
        diag.insert("severity".into(), json!(self.def.severity));
        diag.insert("retryable".into(), json!(self.def.retryable));
        diag.insert("http_status".into(), json!(self.http_status.or(self.def.http_status)));
        diag.insert("title".into(), json!(self.def.title));
        diag.insert("message".into(), json!(self.message));
        diag.insert(
            "hint".into(),
            json!(self.hint.as_deref().unwrap_or(self.def.default_hint)),
        );
        diag.insert("causes".into(), json!(self.def.causes));
        diag.insert("remediation".into(), json!(self.def.remediation));
        diag.insert("verification".into(), json!(self.def.verification));
        diag.insert("trace_id".into(), json!(self.trace_id));
        diag.insert("hlc".into(), json!(self.hlc));
        diag.insert("context".into(), self.context.clone().unwrap_or(Value::Null));
        diag.insert("related".into(), json!(self.def.related));
        diag.insert("docs_url".into(), json!(self.def.docs_url()));
        Value::Object(diag)
    }

    pub fn to_json(&self) -> Value {
        json!({
            "schema": DIAGNOSTIC_ENVELOPE_SCHEMA,
            "diagnostic": self.to_diagnostic_value(),
        })
    }
}

pub fn batch_envelope(envelopes: &[DiagnosticEnvelope]) -> Value {
    let diagnostics: Vec<Value> = envelopes.iter().map(|e| e.to_diagnostic_value()).collect();
    json!({
        "schema": DIAGNOSTIC_ENVELOPE_SCHEMA,
        "diagnostics": diagnostics,
    })
}

impl DiagnosticDef {
    pub fn docs_url(&self) -> String {
        resolve_docs_url(self.code)
    }

    pub fn envelope(&'static self, message: impl Into<String>) -> DiagnosticEnvelope {
        DiagnosticEnvelope {
            def: self,
            message: message.into(),
            hint: None,
            http_status: self.http_status,
            trace_id: None,
            hlc: None,
            context: None,
        }
    }

    pub fn format_cli(&self, detail: impl std::fmt::Display) -> String {
        format!(
            "[{}] {}: {} — {} (Docs: {})",
            self.code, self.title, detail, self.default_hint, self.docs_url()
        )
    }

    pub fn json_body(
        &self,
        error: &'static str,
        message: impl Into<String>,
        hint: Option<&str>,
    ) -> Value {
        json!({
            "error": error,
            "error_code": self.code,
            "title": self.title,
            "message": message.into(),
            "hint": hint.unwrap_or(self.default_hint),
            "docs_url": self.docs_url(),
        })
    }

    pub fn explain_json(&self) -> Value {
        json!({
            "schema": DIAGNOSTIC_CATALOG_SCHEMA,
            "entry": {
                "code": self.code,
                "slug": self.slug,
                "service": self.service,
                "service_label": self.service_label,
                "domain": self.domain,
                "kind": self.kind,
                "severity": self.severity,
                "retryable": self.retryable,
                "http_status": self.http_status,
                "stage": self.stage,
                "title": self.title,
                "nature": self.nature,
                "default_hint": self.default_hint,
                "causes": self.causes,
                "remediation": self.remediation,
                "verification": self.verification,
                "related": self.related,
                "deprecated_by": self.deprecated_by,
                "docs_url": self.docs_url(),
            }
        })
    }

    pub fn format_explain(&self) -> String {
        let mut out = String::new();
        out.push_str(&format!("[{}] {}\n", self.code, self.title));
        out.push_str(&format!(
            "Service: {} | Domain: {} | Kind: {} | Severity: {} | Retryable: {} | Stage: {}\n",
            self.service_label, self.domain, self.kind, self.severity, self.retryable, self.stage
        ));
        if let Some(status) = self.http_status {
            out.push_str(&format!("HTTP Status: {}\n", status));
        }
        out.push_str(&format!("Permalink: {}\n", self.docs_url()));
        if let Some(dep) = self.deprecated_by {
            out.push_str(&format!("Deprecated By: {}\n", dep));
        }
        out.push_str(&format!("\nNature:\n  {}\n", self.nature));
        out.push_str("\nCommon Causes:\n");
        for cause in self.causes {
            out.push_str(&format!("  - {}\n", cause));
        }
        out.push_str("\nRemediation:\n");
        for step in self.remediation {
            out.push_str(&format!("  - {}\n", step));
        }
        out.push_str(&format!("\nVerification:\n  {}\n", self.verification));
        if !self.related.is_empty() {
            out.push_str(&format!("\nRelated: {}\n", self.related.join(", ")));
        }
        out
    }
}

pub fn handle_explain_cli(code: &str, as_json: bool) -> i32 {
    match lookup(code) {
        Some(def) => {
            if as_json {
                match serde_json::to_string_pretty(&def.explain_json()) {
                    Ok(s) => println!("{}", s),
                    Err(e) => {
                        eprintln!("Failed to serialize diagnostic explanation: {}", e);
                        return 1;
                    }
                }
            } else {
                print!("{}", def.format_explain());
            }
            0
        }
        None => {
            let codes: Vec<&str> = ALL_DIAGNOSTICS.iter().map(|d| d.code).collect();
            eprintln!(
                "Unknown {} diagnostic code '{}'. Available codes: {}",
                CATALOG_SERVICE,
                code,
                codes.join(", ")
            );
            1
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;

    #[test]
    fn catalog_json_is_valid_v1() {
        let v: Value = serde_json::from_str(CATALOG_JSON).expect("valid CATALOG_JSON");
        assert_eq!(v["schema"], "spectra.diagnostic-catalog/v1");
        assert_eq!(v["service"], "spectrapg");
        assert_eq!(v["prefix"], "PG");
        let entries = v["entries"].as_array().expect("entries array");
        assert_eq!(entries.len(), ALL_DIAGNOSTICS.len());
        assert_eq!(
            PG_CFG_0001.docs_url(),
            "https://fullspectra.io/~/err/PG-CFG-0001"
        );
    }

    #[test]
    fn lookup_is_case_insensitive() {
        assert!(lookup("pg-cfg-0001").is_some());
        assert!(lookup("  PG-CFG-0007  ").is_some());
        assert!(lookup("PG-CFG-9999").is_none());
    }

    #[test]
    fn envelope_and_wire_helpers_conform_to_v1() {
        let env = PG_CFG_0004
            .envelope("Missing ?db=<name> selector")
            .with_trace_id("0194b8c2-7f1a-7e30-8a11-9c4d2e5f6a7b");
        assert_eq!(
            env.pg_wire_detail(),
            "code=PG-CFG-0004 trace_id=0194b8c2-7f1a-7e30-8a11-9c4d2e5f6a7b schema=spectra.diagnostic/v1"
        );
        assert!(env.pg_wire_hint().contains("https://fullspectra.io/~/err/PG-CFG-0004"));
        let json_val = env.to_json();
        assert_eq!(json_val["schema"], "spectra.diagnostic/v1");
        assert_eq!(json_val["diagnostic"]["code"], "PG-CFG-0004");
    }

    #[test]
    fn generated_catalog_json_and_docs_are_in_sync() {
        let repo_root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .and_then(|p| p.parent())
            .expect("workspace root");
        let disk_json = std::fs::read_to_string(repo_root.join("diagnostics/catalog.json"))
            .expect("diagnostics/catalog.json must exist");
        assert_eq!(
            disk_json, CATALOG_JSON,
            "diagnostics/catalog.json is out of sync with diagnostics/catalog.toml"
        );
        let disk_md = std::fs::read_to_string(repo_root.join("docs/error-codes.md"))
            .expect("docs/error-codes.md must exist");
        assert_eq!(
            disk_md, CATALOG_MARKDOWN,
            "docs/error-codes.md is out of sync with diagnostics/catalog.toml"
        );
    }
}
