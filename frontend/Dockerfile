# Stage 1: Build statically-linked release binary
FROM rust:1-slim-bookworm AS builder

WORKDIR /usr/src/app
RUN apt-get update && apt-get install -y pkg-config gcc cmake curl ca-certificates && rm -rf /var/lib/apt/lists/*

# Cache dependency compilation
COPY Cargo.toml Cargo.lock* ./
RUN mkdir -p src && echo "fn main() {}" > src/main.rs && echo "" > src/lib.rs \
    && cargo build --release || true

# Build actual source
COPY src ./src
RUN touch src/main.rs src/lib.rs && cargo build --release

# Stage 2: Minimal runtime image (~35 MB)
FROM debian:bookworm-slim

WORKDIR /app
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl && rm -rf /var/lib/apt/lists/*

COPY --from=builder /usr/src/app/target/release/mandala_lta_fe_rust /app/mandala_lta_fe_rust

EXPOSE 2008

CMD ["/app/mandala_lta_fe_rust"]
