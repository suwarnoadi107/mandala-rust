#!/usr/bin/env bash
# End-to-end full-stack verification for Mandala Rust (Rust FE Gateway -> Rust Backend -> MinIO Zarr v2)
set -euo pipefail

FE_URL="${FE_URL:-http://127.0.0.1:2010}"
ADMIN_USERNAME="${ADMIN_USERNAME:-admin}"
ADMIN_PASSWORD="${ADMIN_PASSWORD:-demo-admin-pass}"
TODAY=$(date -u +%Y-%m-%d)
D_M1=$(date -u -d "1 day ago" +%Y-%m-%d 2>/dev/null || date -u -v-1d +%Y-%m-%d)

PASS=0
FAIL=0

check() {
    local label="$1"
    local url="$2"
    local expect_code="${3:-200}"
    local auth_header="${4:-}"
    local tmp_body
    tmp_body=$(mktemp)
    local code
    if [ -n "$auth_header" ]; then
        code=$(curl -sS -H "$auth_header" -o "$tmp_body" -w "%{http_code}" "$url")
    else
        code=$(curl -sS -o "$tmp_body" -w "%{http_code}" "$url")
    fi
    local size
    size=$(wc -c < "$tmp_body")
    if [ "$code" = "$expect_code" ]; then
        printf "  [PASS] %-44s HTTP=%s (%s bytes)\n" "$label" "$code" "$size"
        PASS=$((PASS + 1))
    else
        printf "  [FAIL] %-44s HTTP=%s (expected %s) body=%s\n" "$label" "$code" "$expect_code" "$(head -c 200 "$tmp_body")"
        FAIL=$((FAIL + 1))
    fi
    rm -f "$tmp_body"
}

echo "================================================================="
echo "  MANDALA RUST FULL-STACK VERIFICATION ($FE_URL | $TODAY UTC)"
echo "================================================================="

# 1. Public OpenAPI & Auth Protection
check "Swagger UI /apidocs/" "$FE_URL/apidocs/" 200
check "OpenAPI spec /apispec_1.json" "$FE_URL/apispec_1.json" 200
check "Unauthenticated /API/data rejected (401)" "$FE_URL/API/data?datatype=model&dataname=inacawo_wrf_2d" 401

# 2. Guest Login
GUEST_RESP=$(curl -sS -X POST "$FE_URL/API/auth/guest-login" -H "Content-Type: application/json" -d '{"client_id":"verify_script_rs"}')
GUEST_TOKEN=$(printf '%s' "$GUEST_RESP" | python3 -c "import sys,json; print(json.load(sys.stdin).get('access_token',''))")
if [ -n "$GUEST_TOKEN" ]; then
    printf "  [PASS] %-44s token acquired\n" "POST /API/auth/guest-login"
    PASS=$((PASS + 1))
else
    printf "  [FAIL] %-44s resp=%s\n" "POST /API/auth/guest-login" "$GUEST_RESP"
    FAIL=$((FAIL + 1))
fi

# 3. Admin Login
ADMIN_RESP=$(curl -sS -X POST "$FE_URL/API/auth/user-login" -H "Content-Type: application/json" -d "{\"username\":\"${ADMIN_USERNAME}\",\"password\":\"${ADMIN_PASSWORD}\"}")
ADMIN_TOKEN=$(printf '%s' "$ADMIN_RESP" | python3 -c "import sys,json; print(json.load(sys.stdin).get('access_token',''))")
if [ -n "$ADMIN_TOKEN" ]; then
    printf "  [PASS] %-44s token acquired\n" "POST /API/auth/user-login (admin)"
    PASS=$((PASS + 1))
else
    printf "  [FAIL] %-44s resp=%s\n" "POST /API/auth/user-login (admin)" "$ADMIN_RESP"
    FAIL=$((FAIL + 1))
fi

AUTH_GUEST="Authorization: Bearer ${GUEST_TOKEN}"
AUTH_ADMIN="Authorization: Bearer ${ADMIN_TOKEN}"

# 4. RBAC Enforcement & Admin Endpoints
check "Guest blocked from /API/admin/users (403)" "$FE_URL/API/admin/users" 403 "$AUTH_GUEST"
check "Admin list users /API/admin/users" "$FE_URL/API/admin/users" 200 "$AUTH_ADMIN"
check "Admin combined cache status" "$FE_URL/API/admin/cache/status" 200 "$AUTH_ADMIN"

# 5. Gateway -> Rust Backend -> MinIO Zarr v2 End-to-End Queries
check "Health summary /API/health/summary" "$FE_URL/API/health/summary?format=json" 200 "$AUTH_GUEST"
check "Health model forecast" "$FE_URL/API/health/model/forecast?format=json" 200 "$AUTH_GUEST"
check "Metadata1 inacawo_wrf_2d" "$FE_URL/API/metadata1?datatype=model&dataname=inacawo_wrf_2d" 200 "$AUTH_GUEST"
check "Metadata2 obs maws" "$FE_URL/API/metadata2?datatype=obs&dataname=maws" 200 "$AUTH_GUEST"
check "Nearby stations Sunda Strait" "$FE_URL/API/nearby-stations?lat=-5.90&lon=105.95&radius=50" 200 "$AUTH_GUEST"
check "Data model inacawo_wrf_2d point" "$FE_URL/API/data?datatype=model&dataname=inacawo_wrf_2d&lat=-6.2&lon=106.85&var=TEMP_AIR_2M,RELHUM_2M&starttime=${D_M1}T00:00:00&endtime=${D_M1}T12:00:00" 200 "$AUTH_GUEST"
check "Data model invalid variable (422)" "$FE_URL/API/data?datatype=model&dataname=inacawo_wrf_2d&lat=-6.2&lon=106.85&var=NOT_A_VALID_VAR&starttime=${D_M1}T00:00:00&endtime=${D_M1}T12:00:00" 422 "$AUTH_GUEST"
check "Data obs maws 6h" "$FE_URL/API/data?datatype=obs&dataname=maws&starttime=${D_M1}T00:00:00&endtime=${D_M1}T06:00:00" 200 "$AUTH_GUEST"
check "Data grid bada bbox" "$FE_URL/API/data?datatype=grid&dataname=bada&minlat=-5.95&maxlat=-5.75&minlon=105.75&maxlon=105.95&starttime=${D_M1}T00:00:00&endtime=${D_M1}T06:00:00" 200 "$AUTH_GUEST"
check "Spatial middleware health" "$FE_URL/API/TCFPS/spatial/health" 200 "$AUTH_GUEST"
check "Download CSV /API/download" "$FE_URL/API/download?datatype=obs&dataname=maws&starttime=${D_M1}T00:00:00&endtime=${D_M1}T06:00:00&format=csv" 200 "$AUTH_ADMIN"
check "Download NetCDF /API/download" "$FE_URL/API/download?datatype=model&dataname=inawaves&lat=-6.2&lon=106.85&var=hs&starttime=${D_M1}T00:00:00&endtime=${D_M1}T06:00:00&format=netcdf" 200 "$AUTH_ADMIN"

echo "================================================================="
echo "  Summary: PASS=$PASS  FAIL=$FAIL"
echo "================================================================="
[ "$FAIL" -eq 0 ]
