# Stage 1: Build binary with Debian Bookworm system libs (libnetcdf, libhdf5, libblosc)
FROM rust:1-bookworm AS builder

RUN apt-get update && apt-get install -y --no-install-recommends \
    pkg-config \
    libnetcdf-dev \
    libhdf5-dev \
    libblosc-dev \
    cmake \
    clang \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /usr/src/app

# Pre-cache dependencies layer using a dummy main.rs
COPY Cargo.toml build.rs ./
RUN mkdir -p src && echo "fn main() {}" > src/main.rs \
    && cargo build --release \
    && rm -rf src

# Copy actual source, templates, and config
COPY src ./src
COPY config ./config
COPY templates ./templates
COPY tests ./tests

# Touch main.rs so cargo rebuilds our crate cleanly and run unit tests
RUN touch src/main.rs && cargo build --release && cargo test --release

# Stage 2: Minimal runtime image
FROM debian:bookworm-slim AS runtime

RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    curl \
    libnetcdf19 \
    libhdf5-103-1 \
    libhdf5-hl-100 \
    libblosc1 \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY --from=builder /usr/src/app/target/release/mandala_backend_rust /usr/local/bin/mandala_backend_rust
COPY config ./config
COPY templates ./templates
COPY docker-entrypoint.sh ./docker-entrypoint.sh
RUN chmod +x /app/docker-entrypoint.sh

EXPOSE 8450

ENTRYPOINT ["/app/docker-entrypoint.sh"]
