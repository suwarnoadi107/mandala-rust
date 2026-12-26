#!/usr/bin/env python3
"""
Side-by-side parity & performance comparison between:
  - Python mandala_backend (https://127.0.0.1:8448)
  - Rust   mandala_backend_rust (https://127.0.0.1:8450)
"""

import io
import json
import math
import os
import ssl
import sys
import time
import urllib.request
import urllib.error
from datetime import datetime, timedelta, timezone

PY_BASE = os.getenv("PY_BASE", "http://127.0.0.1:18450")
RS_BASE = os.getenv("RS_BASE", "http://127.0.0.1:18448")


def ssl_ctx():
    ctx = ssl.create_default_context()
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_NONE
    return ctx


def fetch(url, timeout=120):
    req = urllib.request.Request(url, headers={"Accept": "application/json"})
    t0 = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=timeout, context=ssl_ctx()) as resp:
            body = resp.read()
            return resp.status, dict(resp.headers), body, (time.perf_counter() - t0) * 1000.0
    except urllib.error.HTTPError as e:
        return e.code, dict(e.headers), e.read(), (time.perf_counter() - t0) * 1000.0


def approx_equal(a, b, tol=1e-4):
    if a is None and b is None:
        return True
    if isinstance(a, (int, float)) and isinstance(b, (int, float)):
        if math.isnan(a) and math.isnan(b):
            return True
        return abs(a - b) <= tol * max(1.0, abs(a), abs(b))
    if isinstance(a, list) and isinstance(b, list):
        return len(a) == len(b) and all(approx_equal(x, y, tol) for x, y in zip(a, b))
    if isinstance(a, dict) and isinstance(b, dict):
        return set(a.keys()) == set(b.keys()) and all(approx_equal(a[k], b[k], tol) for k in a)
    return a == b


def main():
    today = datetime.now(timezone.utc).date()
    d_m1 = (today - timedelta(days=1)).isoformat()
    d_m3 = (today - timedelta(days=3)).isoformat()
    today_s = today.isoformat()

    cases = [
        ("health", "/health"),
        ("health_model", "/health/model/forecast?format=json"),
        ("meta1_inawaves", "/internal/metadata1?datatype=model&dataname=inawaves"),
        ("meta2_inawaves", "/internal/metadata2?datatype=model&dataname=inawaves"),
        (
            "data_inawaves_point_3d",
            f"/internal/data?datatype=model&dataname=inawaves&lat=-6&lon=106&starttime={d_m3}T00:00:00&endtime={d_m1}T23:00:00",
        ),
        (
            "data_ocean2d_point_1d",
            f"/internal/data?datatype=model&dataname=inacawo_ocean_2d&lat=-6.2&lon=106.85&var=sig_wave_height,temp_sur&starttime={d_m1}T00:00:00&endtime={d_m1}T23:00:00",
        ),
        (
            "data_wrf2d_point_1d",
            f"/internal/data?datatype=model&dataname=inacawo_wrf_2d&lat=-6.2&lon=106.85&var=TEMP_AIR_2M,RELHUM_2M&starttime={d_m1}T00:00:00&endtime={d_m1}T23:00:00",
        ),
        (
            "data_wrf3d_level",
            f"/internal/data?datatype=model&dataname=inacawo_wrf_3d&lat=-6.2&lon=106.85&var=TEMP_AIR&level=100000&starttime={d_m1}T00:00:00&endtime={d_m1}T12:00:00",
        ),
        (
            "data_obs_maws_3h",
            f"/internal/data?datatype=obs&dataname=maws&starttime={d_m1}T00:00:00&endtime={d_m1}T03:00:00",
        ),
        (
            "data_obs_arvor_c_empty",
            "/internal/data?datatype=obs&dataname=arvor_c&starttime=2026-12-31T00:00:00&endtime=2026-12-31T23:00:00",
        ),
        (
            "error_404_json",
            "/internal/data?datatype=model&dataname=inacawo_ocean_2d&starttime=2099-01-01T00:00:00&endtime=2099-01-01T23:00:00",
        ),
    ]

    failures = 0
    print(f"{'TEST':<26} {'PY_ST':>5} {'RS_ST':>5} {'PY_ms':>9} {'RS_ms':>9} {'PARITY':>10}")
    print("-" * 74)
    for name, path in cases:
        py_st, _, py_body, py_ms = fetch(PY_BASE + path)
        rs_st, _, rs_body, rs_ms = fetch(RS_BASE + path)
        status_ok = py_st == rs_st
        parity = "PASS"
        if not status_ok:
            parity = f"FAIL(st)"
            failures += 1
        elif name not in ("health", "error_404_json", "meta1_inawaves"):
            try:
                py_j = json.loads(py_body)
                rs_j = json.loads(rs_body)
                if name.startswith("data_obs_"):
                    if len(py_j) != len(rs_j):
                        parity = f"DIFF(n:{len(py_j)}/{len(rs_j)})"
                elif not approx_equal(py_j, rs_j, tol=1e-3):
                    parity = "DIFF(val)"
            except Exception as e:
                parity = f"ERR({e})"
                failures += 1
        print(f"{name:<26} {py_st:>5} {rs_st:>5} {py_ms:>8.1f} {rs_ms:>8.1f} {parity:>10}")

    # Download checks (.nc, .csv, .zarr.zip)
    print("\n--- Download Checks (INAWAVES 3 days bbox) ---")
    for fmt in ("netcdf", "csv", "zarr"):
        dl_path = (
            f"/internal/download?datatype=model&dataname=inawaves"
            f"&starttime={d_m3}T00:00:00&endtime={today_s}T00:00:00"
            f"&minlat=-10&maxlat=-5&minlon=105&maxlon=110&format={fmt}"
        )
        py_st, _, py_b, py_ms = fetch(PY_BASE + dl_path)
        rs_st, _, rs_b, rs_ms = fetch(RS_BASE + dl_path)
        rs_ok = rs_st == 200 and len(rs_b) > 0
        if not rs_ok:
            failures += 1
        tag = "PASS" if (rs_ok and py_st == 200) else ("RS_OK(PY_500)" if rs_ok else "FAIL")
        print(
            f"download_{fmt:<17} PY={py_st}({len(py_b)}B, {py_ms:.0f}ms) | "
            f"RS={rs_st}({len(rs_b)}B, {rs_ms:.0f}ms) | {tag}"
        )

    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
