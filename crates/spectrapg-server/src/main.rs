use anyhow::{Context, Result};
use spectrapg_catalog::{CatalogCache, CatalogRegistry};
use spectrapg_ha::{HaCoordinator, build_prober};
use spectrapg_observe::{ObservabilityEngine, ObserveRegistry};
use spectrapg_pool::{PoolRouter, TransactionPool};
use spectrapg_rest::RestDatabaseTarget;
use spectrapg_server::{SpectraPgConfig, serve_all_routed_with_admin};
use std::collections::BTreeMap;
use std::sync::Arc;
use tokio::net::TcpListener;

#[tokio::main]
async fn main() -> Result<()> {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();

    let args: Vec<String> = std::env::args().skip(1).collect();
    if let Some(pos) = args.iter().position(|a| a == "--explain") {
        let code = args.get(pos + 1).map(|s| s.as_str()).unwrap_or("");
        let as_json = args.iter().any(|a| a == "--json");
        std::process::exit(spectrapg_server::error_codes::handle_explain_cli(code, as_json));
    }
    if args.iter().any(|a| a == "--help" || a == "-h") {
        println!(
            "SpectraPG {} — Standalone-First PGv3 Wire Pooler, Observability Tap & PostgREST Engine\n\n\
             USAGE:\n  \
               spectrapg [OPTIONS]\n\n\
             OPTIONS:\n  \
               -c, --config <PATH>            Path to spectra-pg.toml (default: spectra-pg.toml if present)\n  \
               -u, --upstream <URL>           Single upstream PostgreSQL URL (or DATABASE_URL / SPECTRA_PG__UPSTREAM__URL)\n  \
               -d, --database <NAME=URL|URL>  Explicit isolated database upstream (repeatable; or SPECTRA_PG__DATABASES__<NAME>__URL)\n  \
               -l, --listen <ADDR>            PGv3 wire listen address (default: 0.0.0.0:6432)\n  \
               --admin <ADDR>                 Built-in Admin UI & Prometheus API address (default: 0.0.0.0:6433)\n  \
               --rest <ADDR>                  PostgREST HTTP CRUD & RPC address (default: 0.0.0.0:3000)\n  \
               --pool-size <N>                Default max physical backend connections per database (default: 20)\n  \
               --no-rest                      Disable the PostgREST HTTP endpoint\n  \
               --explain <CODE> [--json]      Print canonical diagnostic details for a PG-* code and exit",
            env!("CARGO_PKG_VERSION")
        );
        return Ok(());
    }

    let config_path = args
        .windows(2)
        .find(|w| w[0] == "--config" || w[0] == "-c")
        .map(|w| w[1].as_str());

    let cfg = SpectraPgConfig::load(config_path, &args)?;
    let resolved_dbs = cfg.resolve_databases()?;

    let router = Arc::new(PoolRouter::new(cfg.pool.admin_databases.clone()));
    let catalog_registry = CatalogRegistry::new();
    let observe_registry = ObserveRegistry::new();
    let mut rest_targets = BTreeMap::new();
    let mut summary_entries = Vec::with_capacity(resolved_dbs.len());

    // Instantiate a completely isolated vertical slice per configured database
    let is_multi_db = resolved_dbs.len() > 1;
    for db in resolved_dbs {
        let catalog = CatalogCache::default();

        let ha_coord = if let Some(ref ha_cfg) = db.ha_config {
            let prober = build_prober(ha_cfg)?;
            let coord = HaCoordinator::spawn(db.name.clone(), ha_cfg.clone(), prober);
            catalog.spawn_schema_reload_watcher_ha(
                db.name.clone(),
                coord.subscribe_primary_url(),
                db.rest_config.db_schema.clone(),
            );
            Some(coord)
        } else {
            catalog.spawn_schema_reload_watcher_named(
                db.name.clone(),
                db.url.clone(),
                db.rest_config.db_schema.clone(),
            );
            None
        };

        let observe = ObservabilityEngine::new_for_database(
            cfg.observability.clone(),
            &db.name,
            is_multi_db,
        )
        .with_catalog(catalog.clone())
        .spawn_background_worker();

        let upstream_addr = db.pool_config.upstream_addr.clone();
        let mut pool = TransactionPool::new(db.pool_config, observe.clone());
        if let Some(ref coord) = ha_coord {
            pool = pool.with_ha_coordinator(coord.clone(), db.min_idle);
        }
        let pool_arc = router.register_pool(db.name.clone(), pool);

        catalog_registry.insert(db.name.clone(), catalog.clone());
        observe_registry.insert(db.name.clone(), observe);
        rest_targets.insert(
            db.name.clone(),
            RestDatabaseTarget {
                pool: pool_arc,
                catalog,
                config: Arc::new(db.rest_config),
                enabled: db.enable_rest,
            },
        );
        if let Some(ref ha_cfg) = db.ha_config {
            summary_entries.push(format!(
                "{}=ha({}:{} nodes)",
                db.name,
                ha_cfg.mode.as_str(),
                ha_cfg.upstreams.len()
            ));
        } else {
            summary_entries.push(format!("{}={}", db.name, upstream_addr));
        }
    }

    let wire_listener = TcpListener::bind(&cfg.server.listen_addr)
        .await
        .with_context(|| format!("Failed to bind PGv3 wire listener on {}", cfg.server.listen_addr))?;
    let admin_listener = TcpListener::bind(&cfg.server.admin_addr)
        .await
        .with_context(|| format!("Failed to bind Admin HTTP listener on {}", cfg.server.admin_addr))?;

    let any_rest_enabled = rest_targets.values().any(|t| t.enabled);
    let rest_listener = if cfg.server.enable_rest && any_rest_enabled {
        Some(
            TcpListener::bind(&cfg.server.rest_addr)
                .await
                .with_context(|| {
                    format!("Failed to bind PostgREST listener on {}", cfg.server.rest_addr)
                })?,
        )
    } else {
        None
    };

    log::info!(
        "SpectraPG listening: PGv3 Wire={} | Admin UI & Metrics=http://{} | PostgREST={} | Isolated Databases=[{}]",
        cfg.server.listen_addr,
        cfg.server.admin_addr,
        if rest_listener.is_some() {
            &cfg.server.rest_addr
        } else {
            "disabled"
        },
        summary_entries.join(", ")
    );

    serve_all_routed_with_admin(
        wire_listener,
        admin_listener,
        rest_listener,
        router,
        observe_registry,
        catalog_registry,
        Arc::new(rest_targets),
        Arc::new(cfg.admin.clone()),
    )
    .await
}
