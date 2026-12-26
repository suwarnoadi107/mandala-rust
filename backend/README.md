# Mandala Data API (Rust / Axum)

A high-performance **Rust** re-implementation of the Mandala MetOcean Data API built with **Axum, Tokio, `object_store` (S3), and a native Zarr v2 reader/writer**. Designed for full API parity with the Python/Flask implementation while delivering lower latency, minimal memory footprint, and high concurrency for multidimensional geospatial datasets.

> **Portfolio / Public Edition Notice:** All production credentials, private endpoints, and institutional infrastructure paths have been removed. This repository ships with a **self-contained local demo stack (MinIO + zero-dependency synthetic Zarr v2 seeder + sample health CSVs)** so you can run, test, and benchmark every endpoint locally in one command without external AWS credentials.

---

## Architecture

```mermaid
flowchart LR
    Client["Client / Curl / Swagger UI"] --> API["Rust Axum API (:18448)"]
    Seeder["demo-seeder (Python stdlib)"] -- "Seeds synthetic Zarr v2 + .zcollection" --> MinIO["Local MinIO S3 (:19100 / :19101)"]
    API -- "object_store S3 + Native Zarr v2 + Moka/Disk Chunk Cache" --> MinIO
    API -- "Response Cache / Singleflight / History / Async Jobs" --> Redis["Redis 7"]
    API -- "External Dataset Specs" --> Config["config/datasets.toml"]
    API -- "Health CSVs" --> Health["demo/sample_data_health/*.csv"]
```

## Key Technical Highlights

- **Native Rust Zarr v2 Engine (`src/zarr/`)**:
  - Parses consolidated `.zmetadata`, computes overlapping N-dimensional chunk coordinates, fetches only required chunks concurrently over S3 via `object_store`, and decodes Blosc/Zlib/Gzip + delta filters natively.
  - Exports filtered datasets to **NetCDF-4 (`.nc`)**, **CSV (`.csv`)**, and **Zarr v2 Zip (`.zarr.zip`)**.
- **Config-Driven Datasets (`config/datasets.toml`)**: Add or update model, HF Radar grid, or observation collections without recompiling Rust.
- **Full Spatial Extraction Engine (`src/engine/`)**:
  - Point nearest, bounding box slicing, polyline interpolation, cosine-weighted polygon clipping (`geo`), `masking`, `trajectory` (Haversine distance cross-section), and 4D `tracktime` trilinear interpolation.
  - Nearby stations & HF Radar bounding-box edge-distance discovery (`/internal/nearby-stations`).
- **Multi-Layer Caching & Async Architecture**:
  - In-memory Moka TTL cache for Zarr metadata + shared local disk chunk cache with per-chunk singleflight coalescing.
  - Redis response cache, singleflight locking, request history tracker, and background async jobs (`/internal/data/jobs/<job_id>`).
- **Interactive OpenAPI/Swagger (`utoipa`)**: Built-in Swagger UI at `/apidocs/`, request history UI at `/history`, Gzip/Brotli/Zstd compression, optional Rustls TLS, and optional OpenTelemetry/Jaeger tracing.

---

## Quick Start (Local Demo with Dummy Data)

No AWS account, local Rust toolchain, or external credentials required. Docker Compose builds the Rust release binary (running `cargo test --release` during the build stage), starts **MinIO (local S3)**, seeds **synthetic Zarr v2 datasets** for all 13 collections, starts **Redis**, and boots the API:

```bash
# Optional: copy .env.example to .env if you want to customize ports or S3 settings
cp .env.example .env

# Build and start the full local demo stack
docker compose up -d --build
```

Once healthy:
- **API Base URL**: `http://localhost:18448`
- **Swagger UI**: `http://localhost:18448/apidocs/`
- **Request History Dashboard**: `http://localhost:18448/history`
- **MinIO Console**: `http://localhost:19101` (`minioadmin` / `minioadmin`, bucket `mandala-demo`)

*(Optional)* Enable Jaeger distributed tracing UI (`http://localhost:16688`):
```bash
docker compose --profile observability up -d
```

---

## Example API Requests

```bash
# 1. Service liveness & Data Health summary
curl -s http://localhost:18448/health
curl -s "http://localhost:18448/health/summary?format=json"

# 2. Dataset metadata (Zarr inspection & .zcollection descriptor)
curl -s "http://localhost:18448/internal/metadata1?datatype=model&dataname=inacawo_wrf_2d"
curl -s "http://localhost:18448/internal/metadata2?datatype=obs&dataname=maws"

# 3. Nearby stations & HF Radar around Sunda Strait (50 km radius)
curl -s "http://localhost:18448/internal/nearby-stations?lat=-5.90&lon=105.95&radius=50"

# 4. Query 2D model time series at a coordinate (yesterday)
D_M1=$(date -u -d "1 day ago" +%Y-%m-%d 2>/dev/null || date -u -v-1d +%Y-%m-%d)
curl -s "http://localhost:18448/internal/data?datatype=model&dataname=inacawo_wrf_2d&lat=-6.2&lon=106.85&var=TEMP_AIR_2M,RELHUM_2M&starttime=${D_M1}T00:00:00&endtime=${D_M1}T12:00:00"

# 5. Query 3D model at pressure level 100000 Pa
curl -s "http://localhost:18448/internal/data?datatype=model&dataname=inacawo_wrf_3d&lat=-6.2&lon=106.85&var=TEMP_AIR&level=100000&starttime=${D_M1}T00:00:00&endtime=${D_M1}T12:00:00"

# 6. Query maritime observation records (with auto-computed status_data)
curl -s "http://localhost:18448/internal/data?datatype=obs&dataname=maws&starttime=${D_M1}T00:00:00&endtime=${D_M1}T06:00:00"

# 7. Download filtered slice as NetCDF / CSV / Zarr Zip
curl -s -o sample_wave.nc "http://localhost:18448/internal/download?datatype=model&dataname=inawaves&lat=-6.2&lon=106.85&var=hs&starttime=${D_M1}T00:00:00&endtime=${D_M1}T06:00:00&format=netcdf"
curl -s -o sample_maws.csv "http://localhost:18448/internal/download?datatype=obs&dataname=maws&starttime=${D_M1}T00:00:00&endtime=${D_M1}T06:00:00&format=csv"
```

---

## Verification & Python/Rust Parity Testing

```bash
# Run end-to-end verification against the local Rust demo stack (25 checks)
bash demo/verify_demo.sh

# If you also run the Python mandala_backend demo stack (default :18450),
# compare API parity & latency side-by-side:
PY_BASE=http://127.0.0.1:18450 RS_BASE=http://127.0.0.1:18448 python3 tests/parity_check.py
```

---

## Connecting to Your Own AWS S3 / S3-Compatible Storage

To connect to your own S3 datalake instead of the local MinIO demo:
1. Copy `.env.example` to `.env` (`.env` is gitignored).
2. Configure `S3_ENDPOINT`, `S3_BUCKET`, `S3_REGION`, `S3_KEY_API`, and `S3_SECRET_API` with your private credentials.
3. Optionally mount TLS certificates and set `TLS_CERT_PATH` and `TLS_KEY_PATH` to enable HTTPS (Rustls) automatically.
