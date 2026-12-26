use opentelemetry::KeyValue;
use opentelemetry_otlp::WithExportConfig;
use opentelemetry_sdk::{runtime, trace as sdktrace, Resource};
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt, EnvFilter};

pub fn init_telemetry(service_name: &str, otlp_endpoint: Option<&str>) {
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("info,mandala_backend_rust=info"));

    let fmt_layer = tracing_subscriber::fmt::layer().with_target(false);

    if let Some(endpoint) = otlp_endpoint {
        let exporter_res = opentelemetry_otlp::SpanExporter::builder()
            .with_tonic()
            .with_endpoint(endpoint)
            .build();

        match exporter_res {
            Ok(exporter) => {
                let provider = sdktrace::TracerProvider::builder()
                    .with_batch_exporter(exporter, runtime::Tokio)
                    .with_resource(Resource::new(vec![KeyValue::new(
                        "service.name",
                        service_name.to_string(),
                    )]))
                    .build();

                use opentelemetry::trace::TracerProvider as _;
                let tracer = provider.tracer(service_name.to_string());
                opentelemetry::global::set_tracer_provider(provider);

                let otel_layer = tracing_opentelemetry::layer().with_tracer(tracer);
                tracing_subscriber::registry()
                    .with(filter)
                    .with(fmt_layer)
                    .with(otel_layer)
                    .init();
                tracing::info!(
                    "OpenTelemetry tracing initialized (service={}, endpoint={})",
                    service_name,
                    endpoint
                );
                return;
            }
            Err(err) => {
                eprintln!("Warning: Failed to initialize OTLP exporter ({err}); falling back to stdout logs.");
            }
        }
    }

    tracing_subscriber::registry()
        .with(filter)
        .with(fmt_layer)
        .init();
}
