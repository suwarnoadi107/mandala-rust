# Mandala MetOcean Data Platform (Rust Full-Stack)

[![CI](https://github.com/suwarnoadi107/mandala-rust/actions/workflows/ci.yml/badge.svg)](https://github.com/suwarnoadi107/mandala-rust/actions/workflows/ci.yml)
[![Open in GitHub Codespaces](https://github.com/codespaces/badge.svg)](https://codespaces.new/suwarnoadi107/mandala-rust)

A high-performance, end-to-end **Rust** geospatial & meteorological-oceanographic (**MetOcean**) platform designed for full API parity with the Python implementation while delivering lower latency, minimal memory footprint, and high async concurrency:

1. **Frontend API Gateway + Spatial WMS Middleware (`frontend/`)** — Axum + Tokio + Rustls + JWT HS256 (100% compatible with `Flask-JWT-Extended` & AES-256-CBC `users.db`) + Redis singleflight caching + Moka in-memory spatial/tile cache + Power-of-2 Virtual Grid WMS middleware + non-blocking streaming downloads & SSE.
2. **Backend Data Engine (`backend/`)** — Axum + Tokio + `object_store` S3 + native Rust Zarr v2 reader/writer (Blosc/Zlib/Gzip + delta filters) + NetCDF-4 / CSV / Zarr Zip export + config-driven datasets (`config/datasets.toml`).

> **Portfolio / Public Edition Notice:** All production credentials, private IP addresses, SSL private keys, user databases, and institutional infrastructure paths have been completely removed. This repository ships with a **one-command local demo stack (MinIO + synthetic Zarr v2 seeder + Redis + Rust Backend + Rust Frontend Gateway)** using safe demo defaults.

---

## Architecture

```mermaid
flowchart LR
    Client["Web Dashboard / Curl / Swagger UI / Leaflet"] --> FE["Rust Frontend Gateway + Spatial WMS (Axum + JWT + Moka :2010)"]
    FE -- "Async Proxy + Singleflight + Var Validation" --> BE["Rust Backend Data Engine (Axum + Native Zarr v2 :18448)"]
    FE -- "Response Cache (mandala_fe_rs_*)" --> Redis["Redis 7"]
    BE -- "Response Cache (mandala_rust_*) / Async Jobs" --> Redis
    Seeder["demo-seeder (Python stdlib)"] -- "Seeds synthetic Zarr v2" --> MinIO["Local MinIO S3 (:19100 / :19101)"]
    BE -- "object_store S3 + Moka/Disk Chunk Cache" --> MinIO
    BE -- "External Dataset Specs" --> Config["backend/config/datasets.toml"]
    BE -- "Health CSVs" --> Health["backend/demo/sample_data_health/*.csv"]
```

---

## Repository Structure

```text
mandala-rust/
├── backend/                # Native Rust Zarr v2 / S3 Data Engine (Axum + Tokio)
│   ├── config/datasets.toml
│   ├── demo/               # Synthetic Zarr v2 seeder + sample health CSVs
│   ├── src/                # cache/, engine/, routes/, services/, zarr/
│   ├── templates/
│   └── tests/              # Rust unit tests + Python/Rust parity checks
├── frontend/               # Rust API Gateway + Spatial/Tiles WMS Middleware
│   ├── src/                # auth, crypto (AES-256-CBC + scrypt/pbkdf2), db, cache, routes/, spatial/
│   ├── Cargo.toml
│   ├── Dockerfile
│   └── USER_MANUAL.md
├── demo/
│   └── verify_fullstack.sh # End-to-end verification (Auth -> Rust FE -> Rust Backend -> MinIO)
├── docker-compose.yml      # Unified full-stack orchestration
├── .env.example            # Safe demo configuration template
└── README.md
```

---

## Quick Start (Full-Stack Local Demo)

No local Rust toolchain, AWS credentials, or TLS certificates required. Docker Compose compiles both Rust release binaries, starts MinIO, seeds synthetic Zarr v2 datasets for all 13 collections, starts Redis, boots the Rust Backend, and connects the Rust Frontend Gateway:

```bash
# Optional: customize ports, demo passwords, or external S3/WMS settings
cp .env.example .env

# Build and start the complete Rust stack
docker compose up -d --build
```

Once healthy:
- **Frontend API Gateway**: `http://localhost:2010`
- **Frontend Swagger UI**: `http://localhost:2010/apidocs/`
- **Backend Data API (internal/direct)**: `http://localhost:18448` (`http://localhost:18448/apidocs/`)
- **MinIO Console**: `http://localhost:19101` (`minioadmin` / `minioadmin`, bucket `mandala-demo`)

> Default host ports (`:2010`, `:18448`, `:19100`, `:19101`, `:16688`) are chosen so `mandala-rust` can run side-by-side with `mandala-python` (`:2008`, `:18450`, `:19000`, `:19001`, `:16687`) with zero port collisions.

*(Optional)* Enable Jaeger distributed tracing UI (`http://localhost:16688`):
```bash
docker compose --profile observability up -d
```

### Default Local Demo Accounts *(Change via `.env` before production!)*

| Username | Password | Role |
| :--- | :--- | :--- |
| `admin` | `demo-admin-pass` | `admin` |
| `super_admin` | `demo-superadmin-pass` | `super_admin` |
| `user` | `demo-user-pass` | `user` |

---

## End-to-End API Flow (cURL)

```bash
# 1. Obtain a Guest JWT token (or login via /API/auth/user-login)
TOKEN=$(curl -s -X POST http://localhost:2010/API/auth/guest-login \
  -H "Content-Type: application/json" \
  -d '{"client_id":"demo_cli_rs"}' | python3 -c "import sys,json; print(json.load(sys.stdin)['access_token'])")

# 2. Query Data Health Summary through the Rust Gateway
curl -s -H "Authorization: Bearer $TOKEN" \
  "http://localhost:2010/API/health/summary?format=json"

# 3. Inspect dataset metadata
curl -s -H "Authorization: Bearer $TOKEN" \
  "http://localhost:2010/API/metadata1?datatype=model&dataname=inacawo_wrf_2d"

# 4. Query 2D model time series (Rust FE -> Rust Native Zarr v2 Engine -> MinIO)
D_M1=$(date -u -d "1 day ago" +%Y-%m-%d 2>/dev/null || date -u -v-1d +%Y-%m-%d)
curl -s -H "Authorization: Bearer $TOKEN" \
  "http://localhost:2010/API/data?datatype=model&dataname=inacawo_wrf_2d&lat=-6.2&lon=106.85&var=TEMP_AIR_2M,RELHUM_2M&starttime=${D_M1}T00:00:00&endtime=${D_M1}T12:00:00"

# 5. Discover nearby stations & HF Radar around Sunda Strait
curl -s -H "Authorization: Bearer $TOKEN" \
  "http://localhost:2010/API/nearby-stations?lat=-5.90&lon=105.95&radius=50"

# 6. Download filtered slice as NetCDF-4
curl -s -H "Authorization: Bearer $TOKEN" -o sample_wave.nc \
  "http://localhost:2010/API/download?datatype=model&dataname=inawaves&lat=-6.2&lon=106.85&var=hs&starttime=${D_M1}T00:00:00&endtime=${D_M1}T06:00:00&format=netcdf"
```

---

## Verification & Parity Testing

```bash
# Run full-stack integration verification (Auth -> Rust FE -> Rust Backend -> MinIO)
bash demo/verify_fullstack.sh

# Run Rust backend direct verification (25 checks)
bash backend/demo/verify_demo.sh

# Run Python vs Rust backend parity check (if mandala-python stack is also running)
PY_BASE=http://127.0.0.1:18450 RS_BASE=http://127.0.0.1:18448 python3 backend/tests/parity_check.py
```

---

## Free Cloud Demo (GitHub Codespaces & GitHub Actions)

- **Run Full Stack in the Cloud (Free via GitHub Codespaces)**: Click the **Open in GitHub Codespaces** badge above, then run `docker compose up -d --build`. GitHub Codespaces automatically forwards ports `2010` (Rust Frontend Swagger UI), `18448` (Rust Backend), and `19101` (MinIO Console) to HTTPS preview URLs.
- **Automated CI (Free via GitHub Actions)**: Every push to `main` runs `cargo test` for both `backend/` and `frontend/`, builds the Docker Compose stack, and executes all end-to-end verification scripts.

---

## Documentation

- **Frontend Gateway & Spatial WMS**: [frontend/README.md](frontend/README.md) · [frontend/USER_MANUAL.md](frontend/USER_MANUAL.md)
- **Backend Zarr v2 Engine**: [backend/README.md](backend/README.md)
