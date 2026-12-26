#!/usr/bin/env bash
# End-to-end local demo verification script for Mandala Data API (Rust)
set -euo pipefail

BASE_URL="${BASE_URL:-http://127.0.0.1:18448}"
TODAY=$(date -u +%Y-%m-%d)
D_M1=$(date -u -d "1 day ago" +%Y-%m-%d 2>/dev/null || date -u -v-1d +%Y-%m-%d)
D_M3=$(date -u -d "3 days ago" +%Y-%m-%d 2>/dev/null || date -u -v-3d +%Y-%m-%d)

PASS=0
FAIL=0

check() {
    local label="$1"
    local url="$2"
    local expect_code="${3:-200}"
    local tmp_body
    tmp_body=$(mktemp)
    local code
    code=$(curl -sS -o "$tmp_body" -w "%{http_code}" "$url")
    local size
    size=$(wc -c < "$tmp_body")
    if [ "$code" = "$expect_code" ]; then
        printf "  [PASS] %-40s HTTP=%s (%s bytes)\n" "$label" "$code" "$size"
        PASS=$((PASS + 1))
    else
        printf "  [FAIL] %-40s HTTP=%s (expected %s) body=%s\n" "$label" "$code" "$expect_code" "$(head -c 200 "$tmp_body")"
        FAIL=$((FAIL + 1))
    fi
    rm -f "$tmp_body"
}

echo "============================================================"
echo "  MANDALA RUST DEMO VERIFICATION ($BASE_URL | $TODAY UTC)"
echo "============================================================"

check "Liveness /health" "$BASE_URL/health"
check "Swagger UI /apidocs/" "$BASE_URL/apidocs/"
check "Cache status" "$BASE_URL/internal/cache/status"
check "Health summary JSON" "$BASE_URL/health/summary?format=json"
check "Health model forecast" "$BASE_URL/health/model/forecast?format=json"
check "Health obs maws" "$BASE_URL/health/obs/maws?format=json"
check "Health radar hf" "$BASE_URL/health/radar/hf?format=json"
check "Metadata1 model inacawo_wrf_2d" "$BASE_URL/internal/metadata1?datatype=model&dataname=inacawo_wrf_2d"
check "Metadata2 model inacawo_wrf_2d" "$BASE_URL/internal/metadata2?datatype=model&dataname=inacawo_wrf_2d"
check "Metadata1 grid bada" "$BASE_URL/internal/metadata1?datatype=grid&dataname=bada"
check "Metadata1 obs maws" "$BASE_URL/internal/metadata1?datatype=obs&dataname=maws"
check "Metadata2 obs maws" "$BASE_URL/internal/metadata2?datatype=obs&dataname=maws"
check "Nearby stations Sunda Strait" "$BASE_URL/internal/nearby-stations?lat=-5.90&lon=105.95&radius=50"
check "Data model inacawo_wrf_2d point" "$BASE_URL/internal/data?datatype=model&dataname=inacawo_wrf_2d&lat=-6.2&lon=106.85&var=TEMP_AIR_2M,RELHUM_2M&starttime=${D_M1}T00:00:00&endtime=${D_M1}T12:00:00"
check "Data model inacawo_ocean_2d 3d" "$BASE_URL/internal/data?datatype=model&dataname=inacawo_ocean_2d&lat=-6.2&lon=106.85&var=sig_wave_height,temp_sur&starttime=${D_M3}T00:00:00&endtime=${D_M1}T23:00:00"
check "Data model inacawo_wrf_3d level" "$BASE_URL/internal/data?datatype=model&dataname=inacawo_wrf_3d&lat=-6.2&lon=106.85&var=TEMP_AIR&level=100000&starttime=${D_M1}T00:00:00&endtime=${D_M1}T12:00:00"
check "Data model inawaves trajectory" "$BASE_URL/internal/data?datatype=model&dataname=inawaves&mode=trajectory&lat=-6.0,-5.5&lon=105.5,107.0&var=hs&starttime=${D_M1}T00:00:00&endtime=${D_M1}T06:00:00"
check "Data grid bada bbox" "$BASE_URL/internal/data?datatype=grid&dataname=bada&minlat=-5.95&maxlat=-5.75&minlon=105.75&maxlon=105.95&starttime=${D_M1}T00:00:00&endtime=${D_M1}T06:00:00"
check "Data obs maws 6h" "$BASE_URL/internal/data?datatype=obs&dataname=maws&starttime=${D_M1}T00:00:00&endtime=${D_M1}T06:00:00"
check "Data obs arvor_i (NaN -> null)" "$BASE_URL/internal/data?datatype=obs&dataname=arvor_i&starttime=${D_M3}T00:00:00&endtime=${TODAY}T23:00:00"
check "Data obs arvor_c empty range" "$BASE_URL/internal/data?datatype=obs&dataname=arvor_c&starttime=2099-01-01T00:00:00&endtime=2099-01-01T23:00:00"
check "Download NetCDF (.nc)" "$BASE_URL/internal/download?datatype=model&dataname=inawaves&lat=-6.2&lon=106.85&var=hs&starttime=${D_M1}T00:00:00&endtime=${D_M1}T06:00:00&format=netcdf"
check "Download CSV (.csv)" "$BASE_URL/internal/download?datatype=obs&dataname=maws&starttime=${D_M1}T00:00:00&endtime=${D_M1}T06:00:00&format=csv"
check "Download Zarr (.zarr.zip)" "$BASE_URL/internal/download?datatype=model&dataname=inawaves&lat=-6.2&lon=106.85&var=hs&starttime=${D_M1}T00:00:00&endtime=${D_M1}T06:00:00&format=zarr"
check "Error 404 JSON" "$BASE_URL/internal/data?datatype=model&dataname=inacawo_ocean_2d&starttime=2099-01-01T00:00:00&endtime=2099-01-01T23:00:00" 404

echo "============================================================"
echo "  Summary: PASS=$PASS  FAIL=$FAIL"
echo "============================================================"
[ "$FAIL" -eq 0 ]
