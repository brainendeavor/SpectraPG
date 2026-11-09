use anyhow::{Context, Result};
use spectrapg_catalog::CatalogCache;
use spectrapg_observe::ObservabilityEngine;
use spectrapg_pool::TransactionPool;
use spectrapg_server::{SpectraPgConfig, serve_all};
use std::sync::Arc;
use tokio::net::TcpListener;

#[tokio::main]
async fn main() -> Result<()> {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();

    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.iter().any(|a| a == "--help" || a == "-h") {
        println!(
            "SpectraPG {} — Standalone-First PGv3 Wire Pooler, Observability Tap & PostgREST Engine\n\n\
             USAGE:\n  \
               spectrapg [OPTIONS]\n\n\
             OPTIONS:\n  \
               -c, --config <PATH>      Path to spectra-pg.toml (default: spectra-pg.toml if present)\n  \
               -u, --upstream <URL>     Upstream PostgreSQL URL (or DATABASE_URL / SPECTRA_PG__UPSTREAM__URL)\n  \
               -l, --listen <ADDR>      PGv3 wire listen address (default: 0.0.0.0:6432)\n  \
               --admin <ADDR>           Built-in Admin UI & Prometheus API address (default: 0.0.0.0:6433)\n  \
               --rest <ADDR>            PostgREST HTTP CRUD & RPC address (default: 0.0.0.0:3000)\n  \
               --pool-size <N>          Maximum physical PostgreSQL backend connections (default: 20)\n  \
               --no-rest                Disable the PostgREST HTTP endpoint",
            env!("CARGO_PKG_VERSION")
        );
        return Ok(());
    }

    let config_path = args
        .windows(2)
        .find(|w| w[0] == "--config" || w[0] == "-c")
        .map(|w| w[1].as_str());

    let cfg = SpectraPgConfig::load(config_path, &args)?;
    let pool_cfg = cfg.build_pool_config()?;

    let catalog = CatalogCache::default();
    let observe = ObservabilityEngine::new(cfg.observability.clone())
        .with_catalog(catalog.clone())
        .spawn_background_worker();
    let pool = Arc::new(TransactionPool::new(pool_cfg.clone(), observe.clone()));

    // Attempt initial non-blocking catalog introspection + LISTEN/NOTIFY watcher if upstream is reachable
    {
        let upstream_url = cfg.upstream.url.clone();
        let default_schema = cfg.rest.db_schema.clone();
        let cat_clone = catalog.clone();
        tokio::spawn(async move {
            if let Ok((client, conn)) =
                tokio_postgres::connect(&upstream_url, tokio_postgres::NoTls).await
            {
                tokio::spawn(async move {
                    let _ = conn.await;
                });
                if let Err(e) = cat_clone
                    .reload_from_postgres(&client, &default_schema)
                    .await
                {
                    log::warn!("Initial pg_catalog introspection warning: {}", e);
                } else {
                    log::info!(
                        "Loaded live pg_catalog schema snapshot for schema '{}'",
                        default_schema
                    );
                }
            }
        });
    }

    let wire_listener = TcpListener::bind(&cfg.server.listen_addr)
        .await
        .with_context(|| format!("Failed to bind PGv3 wire listener on {}", cfg.server.listen_addr))?;
    let admin_listener = TcpListener::bind(&cfg.server.admin_addr)
        .await
        .with_context(|| format!("Failed to bind Admin HTTP listener on {}", cfg.server.admin_addr))?;

    let rest_listener = if cfg.server.enable_rest {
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
        "SpectraPG listening: PGv3 Wire={} | Admin UI & Metrics=http://{} | PostgREST={} -> Upstream={}",
        cfg.server.listen_addr,
        cfg.server.admin_addr,
        if cfg.server.enable_rest {
            &cfg.server.rest_addr
        } else {
            "disabled"
        },
        pool_cfg.upstream_addr
    );

    serve_all(
        wire_listener,
        admin_listener,
        rest_listener,
        pool,
        observe,
        catalog,
        Arc::new(cfg.rest),
    )
    .await
}
