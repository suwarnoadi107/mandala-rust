# Mandala MMS Web Dashboard API Gateway + Spatial WMS Middleware (Rust)

Implementasi terpadu berbasis **Rust (Axum + Tokio + Rustls)** yang menggabungkan:
1. **Mandala LTA FE API Gateway** (100% drop-in compatible dengan `mandala_lta_fe` Python Flask), dan
2. **Spatial & Tiles WMS Middleware** (terintegrasi dari `mandala_rust` dengan Power-of-2 Virtual Grid, Point/Polyline/Trajectory/Polygon time-series, cached XYZ Tiles PNG, dan in-memory cache `moka` + Capabilities Watcher).

Lihat dokumentasi lengkap penggunaan seluruh endpoint pada [USER_MANUAL.md](./USER_MANUAL.md).

## Ringkasan Fitur Utama
- **100% Kompatibel `users.db` & JWT**: AES-256-CBC (`ENC:U:` / `ENC:P:`), Werkzeug `scrypt:32768:8:1` & `pbkdf2`, serta JWT HS256 `Flask-JWT-Extended` (`Authorization: Bearer` & `?token=`).
- **Skalabilitas Async Penuh**: Streaming `/API/download` dan SSE `/API/TCFPS/lightning/stream` (`/streams`) berjalan non-blocking tanpa mengunci OS thread.
- **Dual-Layer Caching**:
  - **Redis** (prefix terisolasi `mandala_fe_rs_`) + async singleflight `tokio::sync::watch` untuk `/API/data`, `/API/metadata*`, `/API/health*`, `/API/TCFPS/metadata/wms/layers`.
  - **Moka In-Memory Cache** (W-TinyLFU + byte-weighted eviction + singleflight `try_get_with`) untuk endpoint spatial, time-series grid, XYZ tiles, map/legend, dan `/API/TCFPS/wms/cached`.
- **Terproteksi JWT Menyeluruh**: Seluruh endpoint `/API/TCFPS/*` maupun alias `/v1/*` wajib menyertakan JWT (`Bearer` atau `?token=`).
- **Swagger UI Terpadu**: Tersedia di `/apidocs/` dan `/apispec_1.json`.

## Menjalankan Layanan

```bash
# 1. Build binary release
cargo build --release

# 2. Jalankan (uji paralel port 2010 atau produksi port 2008)
PORT=2010 ./target/release/mandala_lta_fe_rust

# Atau via Docker Compose
docker compose up -d --build
```

## Pengujian Otomatis

```bash
cargo test
```
