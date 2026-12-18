use serde_json::{json, Value};

pub const DOCS_BASE_URL: &str = "https://fullspectra.io/docs/errors";

/// Unique configuration & authentication error codes for SpectraPG (`PG-CFG-*`).
pub struct PgErrorCode {
    pub code: &'static str,
    pub title: &'static str,
    pub default_hint: &'static str,
}

impl PgErrorCode {
    pub fn docs_url(&self) -> String {
        format!("{DOCS_BASE_URL}#{}", self.code.to_ascii_lowercase())
    }

    pub fn format_cli(&self, detail: impl std::fmt::Display) -> String {
        format!(
            "[{}] {}: {} — {} (Docs: {})",
            self.code,
            self.title,
            detail,
            self.default_hint,
            self.docs_url()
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
}

pub const PG_CFG_0001: PgErrorCode = PgErrorCode {
    code: "PG-CFG-0001",
    title: "Admin API Token Required or Invalid",
    default_hint: "Set SPECTRA_PG_ADMIN_TOKEN on SpectraPG and configure the matching SPECTRA_PG_ADMIN_TOKEN in SpectraConsole (or pass Authorization: Bearer <token>).",
};

pub const PG_CFG_0002: PgErrorCode = PgErrorCode {
    code: "PG-CFG-0002",
    title: "Invalid or Missing Upstream Database URL",
    default_hint: "Supply a valid PostgreSQL connection string via DATABASE_URL, --upstream, or [databases.<name>].upstream_url in spectra-pg.toml.",
};

pub const PG_CFG_0003: PgErrorCode = PgErrorCode {
    code: "PG-CFG-0003",
    title: "Invalid Multi-Database Identifier",
    default_hint: "Database names in spectra-pg.toml must be non-empty and cannot use wildcard '*' fallbacks.",
};

pub const PG_CFG_0004: PgErrorCode = PgErrorCode {
    code: "PG-CFG-0004",
    title: "Missing Explicit Database Selector",
    default_hint: "In multi-database mode, pass ?db=<name> on Admin API endpoints or /db/<name>/... (or X-Spectra-Database) on PostgREST endpoints.",
};

pub const PG_CFG_0005: PgErrorCode = PgErrorCode {
    code: "PG-CFG-0005",
    title: "Invalid TOML Configuration",
    default_hint: "Validate spectra-pg.toml syntax and schema fields (pool sizes, bind addresses, and [databases.*] sections).",
};

pub const PG_CFG_0006: PgErrorCode = PgErrorCode {
    code: "PG-CFG-0006",
    title: "PostgREST JWT Secret Configuration Error",
    default_hint: "Configure jwt_secret (or SPECTRA_PG__REST__JWT_SECRET) and anon_role for the target database slice.",
};

pub const PG_CFG_0007: PgErrorCode = PgErrorCode {
    code: "PG-CFG-0007",
    title: "SQL Runner Write Queries Disabled",
    default_hint: "The Admin SQL Runner defaults to read-only. Set admin.allow_write_queries = true only in trusted environments if write execution is required.",
};
