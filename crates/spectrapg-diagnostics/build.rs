use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::env;
use std::fmt::Write as _;
use std::fs;
use std::path::Path;

const CATALOG_REL_PATH: &str = "../../diagnostics/catalog.toml";
const VALID_SERVICES: &[&str] = &["spectraconsole", "spectragql", "spectraflux", "spectrapg"];
const VALID_PREFIXES: &[&str] = &["SC", "GQL", "FLUX", "PG"];
const VALID_DOMAINS: &[&str] = &["cfg", "auth", "req", "run", "abi", "dep", "alt", "sec", "trc", "ha"];
const VALID_KINDS: &[&str] = &["error", "alert", "warning"];
const VALID_SEVERITIES: &[&str] = &["info", "warning", "error", "critical"];

#[derive(Debug, Deserialize)]
struct RawCatalog {
    schema: String,
    service: String,
    service_label: String,
    prefix: String,
    site_id: String,
    canonical_base_url: String,
    canonical_path: String,
    switchboard_base_url: String,
    #[serde(default)]
    repo_doc_url: Option<String>,
    entries: Vec<RawEntry>,
}

#[derive(Debug, Deserialize)]
struct RawEntry {
    code: String,
    domain: String,
    kind: String,
    severity: String,
    retryable: bool,
    #[serde(default)]
    http_status: Option<u16>,
    stage: String,
    title: String,
    nature: String,
    default_hint: String,
    causes: Vec<String>,
    remediation: Vec<String>,
    verification: String,
    #[serde(default)]
    related: Vec<String>,
    #[serde(default)]
    deprecated_by: Option<String>,
    #[serde(default)]
    order: Option<u32>,
}

#[derive(Debug, Serialize)]
struct ExportCatalog {
    schema: String,
    service: String,
    service_label: String,
    prefix: String,
    site_id: String,
    canonical_base_url: String,
    canonical_path: String,
    switchboard_base_url: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    repo_doc_url: Option<String>,
    entries: Vec<ExportEntry>,
}

#[derive(Debug, Serialize)]
struct ExportEntry {
    code: String,
    slug: String,
    domain: String,
    kind: String,
    severity: String,
    retryable: bool,
    http_status: Option<u16>,
    stage: String,
    title: String,
    nature: String,
    default_hint: String,
    causes: Vec<String>,
    remediation: Vec<String>,
    verification: String,
    related: Vec<String>,
    deprecated_by: Option<String>,
    order: u32,
    docs_url: String,
}

fn is_valid_code_format(code: &str) -> bool {
    let parts: Vec<&str> = code.split('-').collect();
    if parts.len() != 3 {
        return false;
    }
    let (prefix, domain, num) = (parts[0], parts[1], parts[2]);
    VALID_PREFIXES.contains(&prefix)
        && VALID_DOMAINS.contains(&domain.to_ascii_lowercase().as_str())
        && domain.chars().all(|c| c.is_ascii_uppercase())
        && num.len() == 4
        && num.chars().all(|c| c.is_ascii_digit())
}

fn escape_rust_str(s: &str) -> String {
    serde_json::to_string(s).expect("string escaping should not fail")
}

fn render_markdown(catalog: &ExportCatalog) -> String {
    let mut md = String::new();
    let _ = writeln!(md, "<!-- GENERATED FROM ../../diagnostics/catalog.toml — DO NOT EDIT BY HAND -->");
    let _ = writeln!(md, "# {} Diagnostic & Error Code Reference\n", catalog.service_label);
    let _ = writeln!(
        md,
        "Canonical diagnostic catalog (`{}`) for **{}** (`{}-*`). Every code has an immutable permalink under `{}/<CODE>`.\n",
        catalog.schema, catalog.service_label, catalog.prefix, catalog.switchboard_base_url
    );
    let _ = writeln!(md, "## Quick-Reference Index\n");
    let _ = writeln!(md, "| Code | Domain | Kind | Severity | Stage | Title |");
    let _ = writeln!(md, "| :--- | :--- | :--- | :--- | :--- | :--- |");
    for e in &catalog.entries {
        let _ = writeln!(
            md,
            "| [`{}`](#{}) | `{}` | `{}` | `{}` | {} | {} |",
            e.code, e.slug, e.domain, e.kind, e.severity, e.stage, e.title
        );
    }
    let _ = writeln!(md);

    for e in &catalog.entries {
        let _ = writeln!(md, "---\n");
        let _ = writeln!(md, "<a id=\"{}\"></a>\n", e.slug);
        let _ = writeln!(md, "### `{}` — {}\n", e.code, e.title);
        let status_display = e
            .http_status
            .map(|s| format!("`HTTP {}`", s))
            .unwrap_or_else(|| "`N/A`".to_string());
        let _ = writeln!(
            md,
            "- **Domain:** `{}` | **Kind:** `{}` | **Severity:** `{}` | **Retryable:** `{}` | **HTTP Status:** {} | **Stage:** {}",
            e.domain, e.kind, e.severity, e.retryable, status_display, e.stage
        );
        let _ = writeln!(md, "- **Permalink:** {}", e.docs_url);
        if let Some(ref dep) = e.deprecated_by {
            let _ = writeln!(md, "- **Deprecated By:** `{}`", dep);
        }
        let _ = writeln!(md, "\n**Nature:** {}\n", e.nature);
        let _ = writeln!(md, "**Common Causes:**");
        for c in &e.causes {
            let _ = writeln!(md, "- {}", c);
        }
        let _ = writeln!(md, "\n**Remediation:**");
        for r in &e.remediation {
            let _ = writeln!(md, "- {}", r);
        }
        let _ = writeln!(md, "\n**Verification:** {}\n", e.verification);
        if !e.related.is_empty() {
            let related_links: Vec<String> = e
                .related
                .iter()
                .map(|r| format!("[`{}`]({}/{})", r, catalog.switchboard_base_url, r))
                .collect();
            let _ = writeln!(md, "**Related:** {}\n", related_links.join(", "));
        }
    }

    md
}

fn main() {
    let manifest_dir = env::var("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR not set");
    let catalog_path = Path::new(&manifest_dir).join(CATALOG_REL_PATH);
    println!("cargo:rerun-if-changed={}", catalog_path.display());

    let raw_toml = fs::read_to_string(&catalog_path).unwrap_or_else(|e| {
        panic!(
            "Failed to read diagnostic catalog at '{}': {}",
            catalog_path.display(),
            e
        )
    });

    let raw: RawCatalog = toml::from_str(&raw_toml).unwrap_or_else(|e| {
        panic!(
            "Failed to parse diagnostic catalog '{}': {}",
            catalog_path.display(),
            e
        )
    });

    assert_eq!(
        raw.schema, "spectra.diagnostic-catalog/v1",
        "Unsupported catalog schema '{}'",
        raw.schema
    );
    assert!(
        VALID_SERVICES.contains(&raw.service.as_str()),
        "Invalid service '{}'",
        raw.service
    );
    assert!(
        VALID_PREFIXES.contains(&raw.prefix.as_str()),
        "Invalid prefix '{}'",
        raw.prefix
    );
    assert!(!raw.service_label.trim().is_empty(), "service_label must be non-empty");
    assert!(!raw.site_id.trim().is_empty(), "site_id must be non-empty");
    assert!(
        raw.canonical_base_url.starts_with("https://")
            || raw.canonical_base_url.starts_with("http://"),
        "canonical_base_url must be a valid URI"
    );
    assert!(
        raw.switchboard_base_url.starts_with("https://")
            || raw.switchboard_base_url.starts_with("http://"),
        "switchboard_base_url must be a valid URI"
    );
    assert!(!raw.entries.is_empty(), "catalog entries must not be empty");

    let switchboard_base = raw.switchboard_base_url.trim_end_matches('/').to_string();
    let mut seen_codes = HashSet::new();
    let mut export_entries = Vec::with_capacity(raw.entries.len());

    for (idx, entry) in raw.entries.into_iter().enumerate() {
        assert!(
            is_valid_code_format(&entry.code),
            "Invalid diagnostic code format '{}'",
            entry.code
        );
        let expected_prefix = format!("{}-{}-", raw.prefix, entry.domain.to_ascii_uppercase());
        assert!(
            entry.code.starts_with(&expected_prefix),
            "Diagnostic code '{}' does not match service prefix '{}' and domain '{}'",
            entry.code,
            raw.prefix,
            entry.domain
        );
        assert!(
            seen_codes.insert(entry.code.clone()),
            "Duplicate diagnostic code '{}'",
            entry.code
        );
        assert!(
            VALID_DOMAINS.contains(&entry.domain.as_str()),
            "Invalid domain '{}' on '{}'",
            entry.domain,
            entry.code
        );
        assert!(
            VALID_KINDS.contains(&entry.kind.as_str()),
            "Invalid kind '{}' on '{}'",
            entry.kind,
            entry.code
        );
        assert!(
            VALID_SEVERITIES.contains(&entry.severity.as_str()),
            "Invalid severity '{}' on '{}'",
            entry.severity,
            entry.code
        );
        if let Some(status) = entry.http_status {
            assert!(
                (100..=599).contains(&status),
                "Invalid http_status {} on '{}'",
                status,
                entry.code
            );
        }
        assert!(!entry.stage.trim().is_empty(), "Empty stage on '{}'", entry.code);
        assert!(!entry.title.trim().is_empty(), "Empty title on '{}'", entry.code);
        assert!(!entry.nature.trim().is_empty(), "Empty nature on '{}'", entry.code);
        assert!(
            !entry.default_hint.trim().is_empty(),
            "Empty default_hint on '{}'",
            entry.code
        );
        assert!(
            !entry.verification.trim().is_empty(),
            "Empty verification on '{}'",
            entry.code
        );
        assert!(
            !entry.causes.is_empty() && entry.causes.iter().all(|c| !c.trim().is_empty()),
            "causes must be non-empty strings on '{}'",
            entry.code
        );
        assert!(
            !entry.remediation.is_empty() && entry.remediation.iter().all(|r| !r.trim().is_empty()),
            "remediation must be non-empty strings on '{}'",
            entry.code
        );
        for rel in &entry.related {
            assert!(
                is_valid_code_format(rel),
                "Invalid related code '{}' on '{}'",
                rel,
                entry.code
            );
        }
        if let Some(ref dep) = entry.deprecated_by {
            assert!(
                is_valid_code_format(dep),
                "Invalid deprecated_by code '{}' on '{}'",
                dep,
                entry.code
            );
        }

        let slug = entry.code.to_ascii_lowercase();
        let docs_url = format!("{}/{}", switchboard_base, entry.code);
        let order = entry.order.unwrap_or(((idx + 1) * 10) as u32);

        export_entries.push(ExportEntry {
            code: entry.code,
            slug,
            domain: entry.domain,
            kind: entry.kind,
            severity: entry.severity,
            retryable: entry.retryable,
            http_status: entry.http_status,
            stage: entry.stage,
            title: entry.title,
            nature: entry.nature,
            default_hint: entry.default_hint,
            causes: entry.causes,
            remediation: entry.remediation,
            verification: entry.verification,
            related: entry.related,
            deprecated_by: entry.deprecated_by,
            order,
            docs_url,
        });
    }

    export_entries.sort_by_key(|e| (e.order, e.code.clone()));

    let export_catalog = ExportCatalog {
        schema: raw.schema,
        service: raw.service,
        service_label: raw.service_label,
        prefix: raw.prefix,
        site_id: raw.site_id,
        canonical_base_url: raw.canonical_base_url,
        canonical_path: raw.canonical_path,
        switchboard_base_url: switchboard_base.clone(),
        repo_doc_url: raw.repo_doc_url,
        entries: export_entries,
    };

    let mut catalog_json = serde_json::to_string_pretty(&export_catalog)
        .expect("Failed to serialize diagnostic catalog JSON");
    catalog_json.push('\n');

    let catalog_md = render_markdown(&export_catalog);

    if env::var("SPECTRA_WRITE_DIAGNOSTICS").ok().as_deref() == Some("1") {
        let repo_root = catalog_path
            .parent()
            .and_then(|p| p.parent())
            .expect("repo root");
        let json_out = repo_root.join("diagnostics/catalog.json");
        let md_out = repo_root.join("docs/error-codes.md");
        if let Some(parent) = md_out.parent() {
            let _ = fs::create_dir_all(parent);
        }
        fs::write(&json_out, &catalog_json).unwrap_or_else(|e| {
            panic!("Failed to write '{}': {}", json_out.display(), e)
        });
        fs::write(&md_out, &catalog_md).unwrap_or_else(|e| {
            panic!("Failed to write '{}': {}", md_out.display(), e)
        });
    }

    let mut rs = String::new();
    let _ = writeln!(rs, "// GENERATED BY build.rs FROM {} — DO NOT EDIT", CATALOG_REL_PATH);
    let _ = writeln!(rs, "pub const DIAGNOSTIC_ENVELOPE_SCHEMA: &str = \"spectra.diagnostic/v1\";");
    let _ = writeln!(rs, "pub const DIAGNOSTIC_CATALOG_SCHEMA: &str = \"spectra.diagnostic-catalog/v1\";");
    let _ = writeln!(
        rs,
        "pub const SWITCHBOARD_BASE_URL: &str = {};",
        escape_rust_str(&switchboard_base)
    );
    let _ = writeln!(
        rs,
        "pub const CATALOG_SERVICE: &str = {};",
        escape_rust_str(&export_catalog.service)
    );
    let _ = writeln!(
        rs,
        "pub const CATALOG_JSON: &str = {};",
        escape_rust_str(&catalog_json)
    );
    let _ = writeln!(
        rs,
        "pub const CATALOG_MARKDOWN: &str = {};",
        escape_rust_str(&catalog_md)
    );
    let _ = writeln!(
        rs,
        r#"
#[derive(Debug, Clone, Copy)]
pub struct DiagnosticDef {{
    pub code: &'static str,
    pub slug: &'static str,
    pub service: &'static str,
    pub service_label: &'static str,
    pub domain: &'static str,
    pub kind: &'static str,
    pub severity: &'static str,
    pub retryable: bool,
    pub http_status: Option<u16>,
    pub stage: &'static str,
    pub title: &'static str,
    pub nature: &'static str,
    pub default_hint: &'static str,
    pub causes: &'static [&'static str],
    pub remediation: &'static [&'static str],
    pub verification: &'static str,
    pub related: &'static [&'static str],
    pub deprecated_by: Option<&'static str>,
    pub order: u32,
    pub docs_url: &'static str,
}}
"#
    );

    let mut const_idents = Vec::with_capacity(export_catalog.entries.len());
    for e in &export_catalog.entries {
        let ident = e.code.replace('-', "_");
        const_idents.push(ident.clone());

        let http_status_rs = match e.http_status {
            Some(s) => format!("Some({})", s),
            None => "None".to_string(),
        };
        let deprecated_rs = match &e.deprecated_by {
            Some(d) => format!("Some({})", escape_rust_str(d)),
            None => "None".to_string(),
        };
        let causes_rs: Vec<String> = e.causes.iter().map(|s| escape_rust_str(s)).collect();
        let remediation_rs: Vec<String> = e.remediation.iter().map(|s| escape_rust_str(s)).collect();
        let related_rs: Vec<String> = e.related.iter().map(|s| escape_rust_str(s)).collect();

        let _ = writeln!(
            rs,
            "pub const {ident}: DiagnosticDef = DiagnosticDef {{\n\
             \x20   code: {code},\n\
             \x20   slug: {slug},\n\
             \x20   service: {service},\n\
             \x20   service_label: {service_label},\n\
             \x20   domain: {domain},\n\
             \x20   kind: {kind},\n\
             \x20   severity: {severity},\n\
             \x20   retryable: {retryable},\n\
             \x20   http_status: {http_status},\n\
             \x20   stage: {stage},\n\
             \x20   title: {title},\n\
             \x20   nature: {nature},\n\
             \x20   default_hint: {default_hint},\n\
             \x20   causes: &[{causes}],\n\
             \x20   remediation: &[{remediation}],\n\
             \x20   verification: {verification},\n\
             \x20   related: &[{related}],\n\
             \x20   deprecated_by: {deprecated_by},\n\
             \x20   order: {order},\n\
             \x20   docs_url: {docs_url},\n\
             }};\n",
            ident = ident,
            code = escape_rust_str(&e.code),
            slug = escape_rust_str(&e.slug),
            service = escape_rust_str(&export_catalog.service),
            service_label = escape_rust_str(&export_catalog.service_label),
            domain = escape_rust_str(&e.domain),
            kind = escape_rust_str(&e.kind),
            severity = escape_rust_str(&e.severity),
            retryable = e.retryable,
            http_status = http_status_rs,
            stage = escape_rust_str(&e.stage),
            title = escape_rust_str(&e.title),
            nature = escape_rust_str(&e.nature),
            default_hint = escape_rust_str(&e.default_hint),
            causes = causes_rs.join(", "),
            remediation = remediation_rs.join(", "),
            verification = escape_rust_str(&e.verification),
            related = related_rs.join(", "),
            deprecated_by = deprecated_rs,
            order = e.order,
            docs_url = escape_rust_str(&e.docs_url),
        );
    }

    let refs: Vec<String> = const_idents.iter().map(|id| format!("&{}", id)).collect();
    let _ = writeln!(
        rs,
        "pub const ALL_DIAGNOSTICS: &[&DiagnosticDef] = &[{}];\n",
        refs.join(", ")
    );
    let _ = writeln!(
        rs,
        "pub fn lookup(code: &str) -> Option<&'static DiagnosticDef> {{\n\
         \x20   let trimmed = code.trim();\n\
         \x20   ALL_DIAGNOSTICS.iter().copied().find(|d| d.code.eq_ignore_ascii_case(trimmed))\n\
         }}"
    );

    let out_dir = env::var("OUT_DIR").expect("OUT_DIR not set");
    let out_path = Path::new(&out_dir).join("diagnostics_generated.rs");
    fs::write(&out_path, rs).unwrap_or_else(|e| {
        panic!("Failed to write generated diagnostics to '{}': {}", out_path.display(), e)
    });
}
