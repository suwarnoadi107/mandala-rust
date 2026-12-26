use std::net::SocketAddr;
use std::path::Path;

use anyhow::Result;
use axum_server::tls_rustls::RustlsConfig;

use mandala_backend_rust::config::AppConfig;
use mandala_backend_rust::routes::build_router;
use mandala_backend_rust::state::AppState;
use mandala_backend_rust::telemetry::init_telemetry;

#[tokio::main]
async fn main() -> Result<()> {
    let _ = rustls::crypto::ring::default_provider().install_default();

    let cfg = AppConfig::from_env()?;
    init_telemetry(&cfg.otel_service_name, cfg.otel_endpoint.as_deref());

    let port = cfg.port;
    let cert_path = cfg.tls_cert_path.clone();
    let key_path = cfg.tls_key_path.clone();

    let state = AppState::init(cfg).await?;
    let app = build_router(state);

    let addr = SocketAddr::from(([0, 0, 0, 0], port));

    if Path::new(&cert_path).exists() && Path::new(&key_path).exists() {
        tracing::info!(
            "SSL certificates detected ({}, {}), starting HTTPS on {}",
            cert_path,
            key_path,
            addr
        );
        let tls_config = RustlsConfig::from_pem_file(&cert_path, &key_path).await?;
        axum_server::bind_rustls(addr, tls_config)
            .serve(app.into_make_service())
            .await?;
    } else {
        tracing::info!("Starting HTTP server on {}", addr);
        let listener = tokio::net::TcpListener::bind(addr).await?;
        axum::serve(listener, app).await?;
    }

    Ok(())
}
