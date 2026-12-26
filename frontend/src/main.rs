use std::net::SocketAddr;
use std::path::Path;

use axum_server::tls_rustls::RustlsConfig;
use tracing::{error, info, warn};
use tracing_subscriber::EnvFilter;

use mandala_lta_fe_rust::config::AppConfig;
use mandala_lta_fe_rust::routes::build_router;
use mandala_lta_fe_rust::state::AppState;

#[tokio::main]
async fn main() {
    // Load .env from current working directory if present
    let _ = dotenvy::dotenv();

    // Ensure rustls uses aws-lc-rs crypto provider consistently across axum-server & reqwest
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();

    let cfg = AppConfig::from_env();

    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new(format!("{},hyper=warn,reqwest=warn", cfg.log_level.to_lowercase())));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(true)
        .init();

    let addr: SocketAddr = format!("{}:{}", cfg.host, cfg.port)
        .parse()
        .expect("Invalid HOST:PORT bind address");

    let cert_path = cfg.ssl_cert.clone();
    let key_path = cfg.ssl_key.clone();

    let state = match AppState::new(cfg).await {
        Ok(s) => s,
        Err(e) => {
            error!("Failed to initialize Mandala LTA FE Rust Gateway: {}", e);
            std::process::exit(1);
        }
    };

    info!(
        "Initialized Mandala LTA FE Rust Gateway (cache={}, prefix={}, db={}, spatial_wms={})",
        state.cache.cache_type_name(),
        state.config.cache_key_prefix,
        state.config.user_db_path,
        state.spatial.config.wms_base_url
    );

    // Sync WMS GetCapabilities once on startup (non-blocking warning on failure) & spawn watcher
    if let Err(e) = state.spatial.sync_capabilities_once().await {
        warn!(err = %e, "Initial spatial WMS GetCapabilities sync failed; background watcher will retry");
    }
    state.spatial.clone().spawn_capabilities_watcher();

    let app = build_router(state);

    if Path::new(&cert_path).exists() && Path::new(&key_path).exists() {
        info!(
            "Starting HTTPS (Rustls) server on https://{} using cert={} key={}",
            addr, cert_path, key_path
        );
        let tls_config = match RustlsConfig::from_pem_file(&cert_path, &key_path).await {
            Ok(c) => c,
            Err(e) => {
                error!("Failed to load TLS certificate/key: {}", e);
                std::process::exit(1);
            }
        };
        if let Err(e) = axum_server::bind_rustls(addr, tls_config)
            .serve(app.into_make_service())
            .await
        {
            error!("HTTPS server exited with error: {}", e);
            std::process::exit(1);
        }
    } else {
        info!(
            "SSL cert/key not found ({}, {}); starting HTTP server on http://{}",
            cert_path, key_path, addr
        );
        let listener = match tokio::net::TcpListener::bind(addr).await {
            Ok(l) => l,
            Err(e) => {
                error!("Failed to bind {}: {}", addr, e);
                std::process::exit(1);
            }
        };
        if let Err(e) = axum::serve(listener, app).await {
            error!("HTTP server exited with error: {}", e);
            std::process::exit(1);
        }
    }
}
