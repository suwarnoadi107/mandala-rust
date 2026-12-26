# User Manual Sistem Mandala LTA FE Rust
## (Mandala MMS Web Dashboard API Gateway & Spatial WMS Middleware)

**Versi Dokumen:** 2.0 (Terpadu Gateway + Spatial/Tiles Middleware)  
**Platform:** Rust (Axum 0.8 + Tokio + Rustls + SQLite + Redis + Moka)  
**Kompatibilitas:** 100% *Drop-in Compatible* dengan `mandala_lta_fe` (Python Flask) & `mandala_rust`

---

## 1. Pengenalan Sistem

**Mandala LTA FE Rust** (`mandala_lta_fe_rust`) adalah layanan gateway HTTPS performa tinggi yang menyatukan seluruh fungsi **Mandala MMS Web Dashboard API Gateway** (`mandala_lta_fe`) dan **WMS Spatial & Tiles Middleware** (`mandala_rust`) ke dalam satu binary native Rust.

### 1.1 Arsitektur Ringkas

```text
Klien (Web Dashboard / Leaflet / MapLibre / SDK / EventSource)
        │  HTTPS (TLS Rustls, port 2008 produksi / 2010 paralel)
        ▼
┌────────────────────────────────────────────────────────────────────┐
│                    Mandala LTA FE Rust Gateway                     │
│  • Auth JWT HS256 (Header Bearer / ?token=) & RBAC (SQLite AES256) │
│  • Middleware Observability (X-Cache, X-Response-Time) & Gzip      │
│  • Layer 1 Cache: Redis (prefix mandala_fe_rs_) + Async Singleflight│
│  • Layer 2 Cache: Moka In-Memory (Grid Time-Series & XYZ/WMS Tiles)│
│  • Capabilities Watcher + Self-Learning Pre-Warmer (Background)    │
└───────────────┬───────────────────────────────────┬────────────────┘
                │                                   │
                ▼                                   ▼
   Dashboard Backend (HTTPS)             TCFPS WMS & Lightning Server
   (/internal/data, /download,           (/wms, /wms/archive, /lightning,
    /metadata1-2, /health/*)              /lightning/stream, X-API-Key)
```

### 1.2 Keunggulan Utama Dibanding Versi Python

| Aspek | `mandala_lta_fe` (Python Flask) | `mandala_lta_fe_rust` (Rust Axum) |
| :--- | :--- | :--- |
| **Konkurensi & SSE** | Gunicorn 4×16 = maks. 64 OS thread (1 SSE = 1 thread terblokir) | Async non-blocking Tokio (ribuan SSE & streaming paralel) |
| **Throughput Cache HIT (`c=80`)** | ~2.090 req/s (p50 `28,4 ms`) | **~6.919 req/s** (**3,3×**, p50 **`2,9 ms`**) |
| **Proxy Upstream (`c=30`)** | ~120 req/s (p99 `2.170 ms`) | **~1.754 req/s** (**14,6×**, p99 **`109,7 ms`**) |
| **Konsumsi Memori (RSS)** | ~310–324 MB (5 proses) | **~12–24 MB** dasar (+ kapasitas cache `moka` terukur) |
| **Fitur Spatial & Tiles** | Belum ada (layanan terpisah) | **Terintegrasi langsung** (Point/Polyline/Trajectory/Polygon + XYZ Tiles) |
| **Kompatibilitas `users.db` & JWT** | Native | **100% kompatibel byte-per-byte** (tanpa migrasi/reset password) |

---

## 2. Instalasi, Konfigurasi, & Menjalankan Layanan

### 2.1 Persiapan File Lingkungan (`.env`), Sertifikat TLS, & Database

Salin `.env.example` menjadi `.env` dan sesuaikan variabel utama berikut:

```env
# Server & TLS
HOST=0.0.0.0
PORT=2010                      # Gunakan 2010 untuk uji paralel, 2008 untuk produksi
SSL_CERT=ssl/mandala-lta.crt
SSL_KEY=ssl/mandala-lta.key
LOG_LEVEL=INFO

# Database & Keamanan (harus sama dengan mandala_lta_fe agar 100% kompatibel)
USER_DB_PATH=users.db
DB_ENCRYPTION_KEY=<KUNCI_ENKRIPSI_DB>
JWT_SECRET_KEY=<KUNCI_RAHASIA_JWT>
CACHE_CLEAR_API_KEY=<KUNCI_CLEAR_CACHE>

# Layanan Upstream
DASHBOARD_SERVER_URL=http://127.0.0.1:18448
WMS_SERVER_URL=http://127.0.0.1:8080
WMS_API_KEY=<API_KEY_WMS>

# Redis Cache (prefix terisolasi dari cache pickle Python mandala_fe_)
CACHE_TYPE=RedisCache
REDIS_HOST=127.0.0.1
REDIS_PORT=6379
CACHE_KEY_PREFIX=mandala_fe_rs_

# Spatial & Moka In-Memory Cache (Opsional — sudah memiliki nilai default aman)
WMS_MOKA_CACHE_ENABLED=true    # Aktifkan Moka cache pada /API/TCFPS/wms & /wms/archive
GLOBAL_CONCURRENCY=20
MAX_CELLS_PER_QUERY=20
MIN_K_RULES=CAWO_Atmosphere=5
CACHE_MAX_ENTRIES=1000000
CACHE_TTL_SECS=43200
TILE_CACHE_MAX_BYTES=134217728
TILE_CACHE_TTL_SECS=21600
CAPABILITIES_REFRESH_SECS=600
PREWARM_TOP_N=20
```

> **Catatan Keamanan:** Jika file `SSL_CERT` dan `SSL_KEY` ditemukan, server otomatis berjalan dalam mode **HTTPS (Rustls)**. Jika tidak ditemukan (misalnya saat pengembangan lokal), server akan fallback ke mode HTTP.

### 2.2 Menjalankan Binary Release (Lokal / Uji Paralel)

```bash
cd frontend
cargo build --release

# Menjalankan secara lokal pada port 2010
PORT=2010 ./target/release/mandala_lta_fe_rust
```

### 2.3 Menjalankan dengan Docker Compose

```bash
# Uji paralel pada port 2010 (default di docker-compose.yml)
docker compose up -d --build

# Cutover ke port produksi 2008 (setelah container mandala_lta_fe dihentikan)
PORT=2008 docker compose up -d
```

### 2.4 Kompatibilitas Skrip Otomasi Python

Skrip `watch_model_updates.py` dan `prewarm_cache.py` (dari repositori Python) tetap dapat digunakan langsung tanpa perubahan kode dengan mengarahkan URL target ke gateway Rust:

```bash
# Contoh prewarm terhadap gateway Rust di port 2010
python3 prewarm_cache.py --base-url http://127.0.0.1:2010 --limit 10

# Contoh model watcher terhadap gateway Rust di port 2010
FE_BASE_URL=http://127.0.0.1:2010 python3 watch_model_updates.py --dry-run
```

---

## 3. Autentikasi JWT & Peran Pengguna (RBAC)

Seluruh endpoint data, metadata, health, TCFPS WMS, Lightning, dan Spatial/Tiles **wajib terautentikasi JWT** (algoritma HS256, 100% kompatibel dengan `Flask-JWT-Extended`).

### 3.1 Tingkatan Peran & Masa Berlaku Token

| Peran (`role`) | Access Token | Refresh Token | Hak Akses Utama |
| :--- | :---: | :---: | :--- |
| `super_admin` / `admin` | 7 Hari (`604800s`) | 7 Hari (`604800s`) | Seluruh endpoint + `/API/admin/users` + `/API/admin/cache/*` |
| `forecaster` | 7 Hari (`604800s`) | 7 Hari (`604800s`) | Seluruh endpoint data, WMS, Lightning, & Spatial/Tiles |
| `user` / `operator` / kustom | 12 Jam (`43200s`) | 12 Jam (`43200s`) | Seluruh endpoint data, WMS, Lightning, & Spatial/Tiles |
| `guest` | 3 Jam (`10800s`) | 3 Jam (`10800s`) | Akses cepat anonim untuk seluruh endpoint non-admin |

### 3.2 Cara Mengirimkan Token

Gateway menerima JWT melalui **2 metode** (keduanya valid untuk semua endpoint terproteksi):
1. **Header HTTP (Direkomendasikan untuk REST API):**
   `Authorization: Bearer <ACCESS_TOKEN>`
2. **Query Parameter (Khusus browser `EventSource`, `<img>`, Leaflet, & MapLibre):**
   `?token=<ACCESS_TOKEN>` *(otomatis dihapus sebelum request diteruskan ke upstream atau dijadikan cache key)*.

### 3.3 Endpoint Autentikasi

#### A. Login Tamu (`POST /API/auth/guest-login`)
```bash
curl -sk -X POST https://127.0.0.1:2010/API/auth/guest-login \
  -H "Content-Type: application/json" \
  -d '{"client_id": "web_dashboard_01"}'
```

#### B. Login Pengguna Terdaftar / Admin (`POST /API/auth/user-login`)
```bash
curl -sk -X POST https://127.0.0.1:2010/API/auth/user-login \
  -H "Content-Type: application/json" \
  -d '{"username": "<USERNAME>", "password": "<PASSWORD>"}'
```

Contoh respons `200 OK`:
```json
{
  "status": "success",
  "username": "admin",
  "role": "admin",
  "access_token": "eyJ0eXAiOiJKV1QiLCJhbGciOiJIUzI1NiJ9...",
  "refresh_token": "eyJ0eXAiOiJKV1QiLCJhbGciOiJIUzI1NiJ9...",
  "access_expires_in": 604800,
  "refresh_expires_in": 604800,
  "token_type": "Bearer"
}
```

#### C. Perbarui Token (`POST /API/auth/refresh`)
Gunakan `refresh_token` pada header `Authorization`:
```bash
curl -sk -X POST https://127.0.0.1:2010/API/auth/refresh \
  -H "Authorization: Bearer <REFRESH_TOKEN>"
```

---

## 4. Endpoint Data, Async Jobs, Download, Metadata, & Health

### 4.1 Mengambil Data (`GET /API/data`)

Mengambil data model numerik, observasi, radar, atau satelit dengan validasi variabel otomatis, normalisasi cache key (urutan `var` disortir, `token` diabaikan, koordinat `lat`/`lon`/`bbox` dibulatkan 2 desimal khusus `datatype=model`), singleflight anti-stampede, dan kompresi Gzip.

```bash
curl -sk "https://127.0.0.1:2010/API/data?datatype=model&dataname=inacawo_wrf_2d&starttime=2026-12-13T00:00:00&endtime=2026-12-13T06:00:00&lat=-6.18&lon=106.82&var=ACCUM_PCP_FRZN" \
  -H "Authorization: Bearer <ACCESS_TOKEN>" \
  -H "Accept-Encoding: gzip"
```

Jika variabel tidak terdaftar di metadata, server mengembalikan `422 Unprocessable Entity` berisi daftar `available_variables`.

### 4.2 Query Rentang Panjang / Background Jobs

Untuk query berat yang mengembalikan status `202 Accepted`, URL internal backend otomatis ditulis ulang menjadi `/API/data/jobs/<job_id>`:

- **Cek Status Job:** `GET /API/data/jobs/{job_id}` *(alias: `/internal/data/jobs/{job_id}`)* — dilengkapi 3× retry otomatis bila upstream 404.
- **Ambil Hasil Job:** `GET /API/data/jobs/{job_id}/result` *(alias: `/internal/data/jobs/{job_id}/result`)*.

### 4.3 Streaming Download Dataset (`GET /API/download`)

Mengunduh berkas NetCDF/CSV secara streaming asinkron (tanpa buffering penuh di memori) sambil meneruskan header `Content-Disposition`:

```bash
curl -skOJ "https://127.0.0.1:2010/API/download?datatype=model&dataname=inacawo_wrf_2d&starttime=2026-12-13T00:00:00&endtime=2026-12-13T06:00:00&lat=-6.18&lon=106.82&var=ACCUM_PCP_FRZN" \
  -H "Authorization: Bearer <ACCESS_TOKEN>"
```

### 4.4 Inspeksi Metadata (`GET /API/metadata1` & `GET /API/metadata2`)

```bash
# Metadata ringkas (variabel & rentang waktu tersedia)
curl -sk "https://127.0.0.1:2010/API/metadata1?datatype=model&dataname=inacawo_wrf_2d" \
  -H "Authorization: Bearer <ACCESS_TOKEN>"

# Metadata spasial-temporal detail
curl -sk "https://127.0.0.1:2010/API/metadata2?datatype=model&dataname=inacawo_wrf_2d" \
  -H "Authorization: Bearer <ACCESS_TOKEN>"
```

### 4.5 Monitoring Kesehatan Data (`GET /API/health/*`)

| Endpoint | Keterangan |
| :--- | :--- |
| `GET /API/health` atau `/API/health/summary` | Ringkasan seluruh pipeline data |
| `GET /API/health/model/forecast` | Status model numerik (`inacawo_wrf_2d`, `inaflows`, `inawaves`, dll.) |
| `GET /API/health/obs/maws`, `/obs/vaws`, `/obs/svp`, `/obs/arvor_i`, `/obs/arvor_c` | Instrumen observasi maritim |
| `GET /API/health/radar/hf`, `/radar/weather` | HF Radar & Radar Cuaca |
| `GET /API/health/satellite/himawari` *(alias `/satellite/hima`)* | Citra Satelit Himawari-9 |

---

## 5. Endpoint TCFPS WMS & Petir Real-Time (Lightning)

Gateway otomatis menyisipkan header `X-API-Key` (dan `api_key` untuk Lightning) ke server WMS upstream serta membuang query `token` klien agar kredensial tidak bocor.

| Method & Path | Keterangan | Cache |
| :--- | :--- | :--- |
| `GET /API/TCFPS/metadata/wms/layers` | Metadata seluruh layer WMS yang tersedia | Redis (300 detik) |
| `GET /API/TCFPS/wms` | OGC WMS (`GetCapabilities`, `GetMap`, `GetFeatureInfo`) — ber-cache **Moka** (`WMS_MOKA_CACHE_ENABLED=true`) | Moka (6j / 60d) |
| `GET /API/TCFPS/wms/archive` | Arsip WMS historis (`GetMap`) — ber-cache **Moka** panjang | Moka (6 jam) |
| `GET /API/TCFPS/wms/cache/stats` | Statistik disk/tile cache server WMS upstream | Tidak di-cache |
| `POST /API/TCFPS/wms/cache/clear` | Membersihkan cache server WMS upstream **sekaligus** mengosongkan Moka WMS cache lokal | Auto-invalidate |
| `GET /API/TCFPS/wms/health` | Status kesehatan & jumlah layer server WMS upstream | Tidak di-cache |
| `GET /API/TCFPS/lightning` | Snapshot/backfill sambaran petir (`since_id`, `start`, `end`, `bbox`, `limit`, `offset`, `format=geojson`) | Tidak di-cache |
| `GET /API/TCFPS/lightning/stream` *(alias `/streams`)* | Live feed petir real-time via **Server-Sent Events (SSE)** non-blocking | Stream (no-cache) |

### Contoh Live SSE Petir di Browser (JavaScript)

```javascript
const url = `https://127.0.0.1:2010/API/TCFPS/lightning/stream?backfill_minutes=15&bbox=95,-11,141,6&token=${accessToken}`;
const evtSource = new EventSource(url);
evtSource.onmessage = (event) => {
  const geojson = JSON.parse(event.data);
  console.log("Sambaran petir baru:", geojson);
};
```

---

## 6. Endpoint Spatial, Time-Series, & WebMap Tiles (Terintegrasi dari `mandala_rust`)

Seluruh fitur `mandala_rust` kini terintegrasi di bawah `/API/TCFPS/...` **beserta alias `/v1/*`**, seluruhnya **terproteksi JWT** (`Authorization: Bearer <token>` atau `?token=<token>`), dan didukung **Moka In-Memory Cache** + **Power-of-2 Virtual Grid (`BASE = 0.0005°` ≈ 55 m)**.

### 6.1 Daftar Lengkap Endpoint Spatial & Tiles

| Endpoint Utama (Opsi A) | Alias Kompatibilitas | Method | Deskripsi |
| :--- | :--- | :---: | :--- |
| `/API/TCFPS/spatial/health` | `/v1/health` | `GET` | Status sinkronisasi `GetCapabilities` & jumlah entri cache Moka |
| `/API/TCFPS/spatial/stats` | `/v1/stats` | `GET` | Metrik hit/miss cache Moka (grid & tile), upstream requests, & popular cells |
| `/API/TCFPS/layers` | `/v1/layers` | `GET` | Cari & daftar layer WMS (`?q=CAWO`), `reference_time`, jumlah `TIME`, & `configured_min_k` |
| `/API/TCFPS/wms/timeseries` | `/v1/wms/timeseries` | `POST` | Ekstraksi time-series **Point**, **Polyline**, **4D Trajectory**, & **Polygon** |
| `/API/TCFPS/tiles/{layer}/{z}/{x}/{y}.png` | `/v1/tiles/{layer}/{z}/{x}/{y}.png` | `GET` | Slippy/XYZ WebMap PNG Tiles (`EPSG:3857`) ber-cache Moka untuk Leaflet/MapLibre |
| `/API/TCFPS/wms/map` | `/v1/wms/map` | `GET` | Proxy `GetMap` PNG ber-cache Moka (`EPSG:3857`, `EPSG:4326`, `CRS:84`) |
| `/API/TCFPS/wms/legend` | `/v1/wms/legend` | `GET` | Proxy `GetLegendGraphic` PNG ber-cache Moka |
| `/API/TCFPS/wms/cached` | `/v1/wms` | `GET` | 1:1 OGC WMS proxy dengan **Moka cache** (TTL panjang untuk ber-`TIME`/`REFERENCE_TIME`, 60 detik untuk `GetCapabilities`) |

### 6.2 Referensi Parameter `POST /API/TCFPS/wms/timeseries`

| Field JSON | Tipe | Wajib | Default | Keterangan |
| :--- | :--- | :---: | :---: | :--- |
| `layer` | `string` | Ya | — | Nama layer WMS dari `/API/TCFPS/layers` (mis. `CAWO_Atmosphere__TEMP_AIR__2-HTGL`) |
| `geometry` | `GeoJSON` | Ya | — | `Point` (`[lon, lat]`), `LineString` (`[[lon, lat], ...]`), atau `Polygon` (`[[[lon, lat], ...]]`) |
| `horizon_hours` | `integer` | Tidak | `60` | Jumlah langkah waktu (`1`–`240`) |
| `start_time` | `string` | Tidak | Jam sekarang | Timestamp RFC3339/ISO-8601 awal (mis. `2026-12-07T00:00:00Z`) |
| `reference_time` | `string` | Tidak | Terbaru | Model run `REFERENCE_TIME` spesifik |
| `output_mode` | `string` | Tidak | `"both"` | `"raw"` (per sel), `"aggregate"` (statistik saja), atau `"both"` |
| `aggregations` | `string[]` | Tidak | `["mean"]` | Pilihan: `"mean"`, `"std"`, `"min"`, `"max"` (diabaikan untuk `Point`) |
| `max_cells` | `integer` | Tidak | `20` | Batas maksimum titik sampel grid (`1`–`MAX_CELLS_PER_QUERY`) |
| `min_k` | `integer` | Tidak | Per model | Level resolusi virtual grid `k` (`step = 0.0005° × 2^k`; mis. `k=5` → `0.016°` ≈ 1,8 km) |
| `point_times` | `string[]` | Tidak | `null` | Khusus `LineString` (mode **4D Trajectory**): 1 timestamp per titik koordinat |

### 6.3 Contoh Penggunaan (`curl`)

#### A. Cek Layer Tersedia
```bash
curl -sk "https://127.0.0.1:2010/API/TCFPS/layers?q=CAWO_Atmosphere" \
  -H "Authorization: Bearer <ACCESS_TOKEN>"
```

#### B. Skema 1 — Single Point
```bash
curl -sk -X POST "https://127.0.0.1:2010/API/TCFPS/wms/timeseries" \
  -H "Authorization: Bearer <ACCESS_TOKEN>" \
  -H "Content-Type: application/json" \
  -d '{
    "layer": "CAWO_Atmosphere__TEMP_AIR__2-HTGL",
    "horizon_hours": 12,
    "geometry": { "type": "Point", "coordinates": [106.8456, -6.2088] }
  }'
```

#### C. Skema 2 — Polyline / Rute (`LineString`)
```bash
curl -sk -X POST "https://127.0.0.1:2010/API/TCFPS/wms/timeseries" \
  -H "Authorization: Bearer <ACCESS_TOKEN>" \
  -H "Content-Type: application/json" \
  -d '{
    "layer": "CAWO_Atmosphere__TEMP_AIR__2-HTGL",
    "horizon_hours": 24,
    "geometry": { "type": "LineString", "coordinates": [[106.8, -6.2], [107.6, -6.9]] },
    "output_mode": "both",
    "aggregations": ["mean", "min", "max"]
  }'
```

#### D. Skema 3 — 4D Space-Time Trajectory (`LineString` + `point_times`)
Ideal untuk rute pelayaran/penerbangan di mana setiap waypoint memiliki estimasi waktu tempuh (ETA) berbeda:
```bash
curl -sk -X POST "https://127.0.0.1:2010/API/TCFPS/wms/timeseries" \
  -H "Authorization: Bearer <ACCESS_TOKEN>" \
  -H "Content-Type: application/json" \
  -d '{
    "layer": "CAWO_Atmosphere__TEMP_AIR__2-HTGL",
    "geometry": { "type": "LineString", "coordinates": [[106.8, -6.2], [107.2, -6.5], [107.6, -6.9]] },
    "point_times": ["2026-12-07T06:00:00Z", "2026-12-07T09:00:00Z", "2026-12-07T12:00:00Z"]
  }'
```

#### E. Skema 4 — Polygon Area
```bash
curl -sk -X POST "https://127.0.0.1:2010/API/TCFPS/wms/timeseries" \
  -H "Authorization: Bearer <ACCESS_TOKEN>" \
  -H "Content-Type: application/json" \
  -d '{
    "layer": "CAWO_Atmosphere__TEMP_AIR__2-HTGL",
    "horizon_hours": 24,
    "geometry": {
      "type": "Polygon",
      "coordinates": [[[108.40, -1.60], [108.70, -1.60], [108.70, -1.30], [108.40, -1.30], [108.40, -1.60]]]
    },
    "output_mode": "aggregate",
    "aggregations": ["mean", "std", "min", "max"]
  }'
```

#### F. XYZ WebMap Tile PNG di Leaflet / MapLibre (`?token=`)
```javascript
const tileUrl =
  `https://127.0.0.1:2010/API/TCFPS/tiles/CAWO_Atmosphere__TEMP_AIR__2-HTGL/{z}/{x}/{y}.png` +
  `?token=${encodeURIComponent(accessToken)}`;

L.tileLayer(tileUrl, { tileSize: 256, opacity: 0.75 }).addTo(map);
```

#### G. Cached WMS Map, Legend, & OGC WMS Proxy
```bash
# GetMap PNG ber-cache Moka
curl -sk "https://127.0.0.1:2010/API/TCFPS/wms/map?layer=CAWO_Atmosphere__TEMP_AIR__2-HTGL&crs=EPSG:4326&bbox=-11,95,6,141&width=512&height=256&token=<ACCESS_TOKEN>" -o map.png

# Legend PNG ber-cache Moka
curl -sk "https://127.0.0.1:2010/API/TCFPS/wms/legend?layer=CAWO_Atmosphere__TEMP_AIR__2-HTGL&token=<ACCESS_TOKEN>" -o legend.png

# Drop-in OGC WMS ber-cache Moka
curl -sk "https://127.0.0.1:2010/API/TCFPS/wms/cached?SERVICE=WMS&VERSION=1.3.0&REQUEST=GetCapabilities&token=<ACCESS_TOKEN>"
```

---

## 7. Endpoint Administrator

### 7.1 Manajemen Pengguna (`/API/admin/users`) — *Wajib Role `admin` / `super_admin`*

| Method & Path | Fungsi | Catatan |
| :--- | :--- | :--- |
| `POST /API/admin/users` | Membuat user baru (`username`, `password`, `role`) | Otomatis di-hash Werkzeug `scrypt` & dienkripsi AES-256-CBC |
| `GET /API/admin/users` | Melihat seluruh user terdaftar | Username didekripsi otomatis untuk admin |
| `DELETE /API/admin/users/{username}` | Menghapus user | Akun root (`super_admin`, `admin`) dilindungi (`400`) |

### 7.2 Manajemen Cache Terpadu (`/API/admin/cache/*`)

Mendukung autentikasi melalui **Admin JWT** *atau* header least-privilege **`X-Cache-Clear-Key`** (tidak dapat mengakses `/API/admin/users`):

- `GET /API/admin/cache/status` — Status gabungan Redis FE Gateway & Dashboard Backend.
- `POST` / `DELETE /API/admin/cache/clear?target=<targets>&include_running=<bool>`
  - Target FE: `fe`, `fe_redis` *(menggunakan `SCAN + DEL` aman per prefix `mandala_fe_rs_*`)*, `fe_metadata_vars`
  - Target Backend: `flask`, `s3`, `jobs`
  - Default: `all`

---

## 8. Arsitektur Dual-Layer Cache (Redis vs Moka), Timeout, & Observabilitas

### 8.1 Layer 1: Redis Cache (Untuk `/API/data`, `/API/metadata*`, `/API/health*`)

| Jenis Data | Default TTL | Keterangan |
| :--- | :---: | :--- |
| Query Historis (`endtime` > 6 jam lalu UTC) | **6 Jam** (`21600s`) | Data lampau bersifat final |
| Prakiraan Model (`datatype=model`) | **30 Menit** (`1800s`) | Disinkronkan oleh `watch_model_updates.py` |
| Observasi (`datatype=obs`) & Grid (`grid`) | **5 Menit** (`300s`) | Data near-realtime |
| Metadata (`metadata1`, `metadata2`) | **10 Menit** (`600s`) | Struktur variabel & ketersediaan |
| Health Monitoring (`/API/health/*`) | **1 Menit** (`60s`) | Ringkasan status pipeline |

### 8.2 Layer 2: Moka In-Memory Cache (Untuk Spatial, Time-Series, & WebMap Tiles)

**Moka** adalah library in-memory cache berkinerja tinggi di Rust (terinspirasi Caffeine di Java) dengan algoritma eviksi **W-TinyLFU**, *byte-weighted capacity* (memori terikat ketat), dan **singleflight bawaan (`try_get_with`)**.

| Aspek | Keuntungan Moka | Kerugian / Keterbatasan Moka |
| :--- | :--- | :--- |
| **Latensi** | Sangat cepat (**~mikrodetik**, tanpa hop jaringan/serialisasi) — krusial saat 1 query Polygon membaca 20 sel × 60 jam = 1.200 titik cache sekaligus | Bersifat *ephemeral* (hilang saat proses/container restart; perlu warm-up ulang) |
| **Proteksi Upstream** | `try_get_with` otomatis menggabungkan ribuan request bersamaan menjadi 1 panggilan WMS; error tidak pernah diracuni ke cache | Tidak terbagi antar-node jika menjalankan >1 container/replica (setiap instance punya cache sendiri) |
| **Kontrol Memori** | Dibatasi ketat per jumlah entri (`CACHE_MAX_ENTRIES`) & per byte PNG (`TILE_CACHE_MAX_BYTES=128 MB`) | Mengonsumsi RAM lokal proses (di atas ~24 MB baseline, hingga batas konfigurasi) |
| **Kesegaran Data** | Kunci cache menyertakan `reference_time`; saat model baru terbit, **Capabilities Watcher** otomatis berganti key & menjalankan *pre-warmer* | Tidak dikosongkan lewat Redis; jika butuh pembersihan manual tanpa ganti `reference_time`, perlu restart atau invalidate endpoint |

> **Pengaturan Moka pada `/API/TCFPS/wms` & `/API/TCFPS/wms/archive`:**
> - Secara default `WMS_MOKA_CACHE_ENABLED=true`, sehingga `GET /API/TCFPS/wms` (TTL 6 jam untuk query ber-`TIME`/`REFERENCE_TIME`/`GetLegendGraphic`, TTL 60 detik untuk `GetCapabilities`) dan `GET /API/TCFPS/wms/archive` (TTL 6 jam) langsung dipercepat oleh **Moka cache** dengan singleflight anti-stampede.
> - Saat `POST /API/TCFPS/wms/cache/clear` atau `POST /API/admin/cache/clear?target=fe` dipanggil, Moka cache otomatis di-invalidate. Jika ingin mode pass-through murni tanpa cache Moka, cukup set `WMS_MOKA_CACHE_ENABLED=false` di `.env`.

### 8.3 Header Observabilitas & Timeout

Setiap respons API menyertakan header diagnostik:
- `X-Cache`: `HIT`, `MISS`, atau `BYPASS`
- `X-Singleflight`: `LEADER` atau `WAITED` (saat terjadi konkurensi cold-cache)
- `X-Upstream-Time` & `X-Response-Time`: durasi pemanggilan upstream dan total waktu gateway dalam milidetik
- `Content-Encoding: gzip` & `Vary: Accept-Encoding`: otomatis aktif untuk respons teks/JSON `>= 1024 B`

| Operasi Upstream | Timeout Default |
| :--- | :---: |
| Connect Timeout | `20s` |
| Metadata, Health, & Cache Admin | `10s` |
| WMS Archive & Lightning Snapshot | `30s` |
| Data Query (`/API/data`) | `45s` |
| WMS Service (`/API/TCFPS/wms`) & Download (`/API/download`) | `120s` |
| Lightning Live SSE (`/API/TCFPS/lightning/stream`) | Tanpa batas read timeout |

---

## 9. Swagger UI & Kode Status HTTP

### 9.1 Dokumentasi Interaktif (Swagger UI)
- **Antarmuka Swagger UI:** `https://<HOST>:<PORT>/apidocs/`
- **Spesifikasi OpenAPI 3 JSON:** `https://<HOST>:<PORT>/apispec_1.json`

### 9.2 Daftar Kode Status HTTP & Solusi

| Status | `error` | Penyebab Umum & Solusi |
| :---: | :--- | :--- |
| `200` / `201` | — | Permintaan berhasil / user berhasil dibuat |
| `202` | — | Query berat diproses asinkron; polling `/API/data/jobs/{job_id}` |
| `400` | `invalid_target` / `Bad request` | Parameter kurang, target cache tidak valid, atau koordinat/geometri salah |
| `401` | `authorization_required` / `token_expired` / `invalid_token` | Header `Bearer` / `?token=` belum dikirim, rusak, atau kadaluarsa (panggil `/API/auth/refresh`) |
| `403` | `forbidden` | Endpoint khusus admin diakses oleh role non-admin, atau akun dinonaktifkan |
| `404` | `Layer ... not found` / `Job not found` | Layer WMS tidak ditemukan di `GetCapabilities` atau job ID/data tidak ada |
| `422` | `invalid_variable` | Variabel di parameter `var` tidak valid; pilih dari daftar `available_variables` |
| `502` | `Dashboard Server / WMS Server is unreachable` | Layanan backend atau server WMS sedang down/tidak terjangkau |
| `504` | `upstream_timeout` | Upstream melewati batas waktu tunggu; perkecil rentang waktu/area query |
