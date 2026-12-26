#!/usr/bin/env python3
"""
Comprehensive end-to-end parity test across ALL endpoints of:
  - Python mandala_backend      (https://127.0.0.1:8448)
  - Rust   mandala_backend_rust (https://127.0.0.1:8450)
"""

import csv
import io
import json
import math
import os
import ssl
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone

PY_BASE = os.getenv("PY_BASE", "http://127.0.0.1:18450")
RS_BASE = os.getenv("RS_BASE", "http://127.0.0.1:18448")


def ssl_ctx():
    ctx = ssl.create_default_context()
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_NONE
    return ctx


def req_http(url, method="GET", headers=None, body=None, timeout=120):
    hdrs = {"Accept": "application/json"}
    if headers:
        hdrs.update(headers)
    data = None
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        hdrs.setdefault("Content-Type", "application/json")
    r = urllib.request.Request(url, data=data, method=method, headers=hdrs)
    t0 = time.perf_counter()
    try:
        with urllib.request.urlopen(r, timeout=timeout, context=ssl_ctx()) as resp:
            raw = resp.read()
            return resp.status, dict(resp.headers), raw, (time.perf_counter() - t0) * 1000.0
    except urllib.error.HTTPError as e:
        return e.code, dict(e.headers), e.read(), (time.perf_counter() - t0) * 1000.0
    except Exception as e:
        return 0, {}, str(e).encode(), (time.perf_counter() - t0) * 1000.0


def approx_equal(a, b, tol=1e-3, path=""):
    if a is None and b is None:
        return True, ""
    if isinstance(a, bool) or isinstance(b, bool):
        return (a == b), f"{path}: {a!r} != {b!r}"
    if isinstance(a, (int, float)) and isinstance(b, (int, float)):
        if math.isnan(a) and math.isnan(b):
            return True, ""
        if abs(a - b) <= tol * max(1.0, abs(a), abs(b)):
            return True, ""
        return False, f"{path}: {a} != {b}"
    if isinstance(a, list) and isinstance(b, list):
        if len(a) != len(b):
            return False, f"{path}: len {len(a)} != {len(b)}"
        for i, (x, y) in enumerate(zip(a, b)):
            ok, msg = approx_equal(x, y, tol, f"{path}[{i}]")
            if not ok:
                return False, msg
        return True, ""
    if isinstance(a, dict) and isinstance(b, dict):
        if set(a.keys()) != set(b.keys()):
            return False, f"{path}: keys {sorted(a.keys())} != {sorted(b.keys())}"
        for k in a:
            ok, msg = approx_equal(a[k], b[k], tol, f"{path}.{k}")
            if not ok:
                return False, msg
        return True, ""
    return (a == b), f"{path}: {a!r} != {b!r}"


def compare_obs_records(py_recs, rs_recs):
    if len(py_recs) != len(rs_recs):
        return False, f"row count py={len(py_recs)} rs={len(rs_recs)}"
    if not py_recs:
        return True, "empty []"
    py_keys = set(py_recs[0].keys())
    rs_keys = set(rs_recs[0].keys())
    # Compare common keys on first & last rows
    missing = py_keys - rs_keys
    extra = rs_keys - py_keys
    if missing or extra:
        return False, f"cols missing={sorted(missing)[:5]} extra={sorted(extra)[:5]}"
    for idx in (0, len(py_recs) - 1):
        ok, msg = approx_equal(py_recs[idx], rs_recs[idx], tol=1e-3, path=f"row[{idx}]")
        if not ok:
            return False, msg
    return True, f"rows={len(py_recs)}"


def compare_metadata1(py_j, rs_j):
    if set(py_j.keys()) != set(rs_j.keys()):
        return False, f"keys py={sorted(py_j.keys())} rs={sorted(rs_j.keys())}"
    for k in ("dataname", "minlat", "maxlat", "minlon", "maxlon", "levels"):
        if k in py_j:
            ok, msg = approx_equal(py_j[k], rs_j[k], tol=1e-4, path=k)
            if not ok:
                return False, msg
    for k in ("variables", "bmkgid_list"):
        if k in py_j:
            if sorted(py_j[k]) != sorted(rs_j[k]):
                return False, f"{k} diff: py={len(py_j[k])} rs={len(rs_j[k])}"
    return True, "ok"


def main():
    today = datetime.now(timezone.utc).date()
    d_m1 = (today - timedelta(days=1)).isoformat()
    d_m2 = (today - timedelta(days=2)).isoformat()
    d_m3 = (today - timedelta(days=3)).isoformat()
    today_s = today.isoformat()

    results = []

    def run_case(group, name, path, mode="json_exact", method="GET", headers=None, body=None, tol=1e-3):
        py_st, py_h, py_b, py_ms = req_http(PY_BASE + path, method=method, headers=headers, body=body)
        rs_st, rs_h, rs_b, rs_ms = req_http(RS_BASE + path, method=method, headers=headers, body=body)

        status = "PASS"
        detail = ""

        if mode == "status_only":
            if py_st != rs_st:
                status = "FAIL"
                detail = f"status py={py_st} rs={rs_st}"
        elif mode == "text_exact":
            if py_st != rs_st:
                status = "FAIL"
                detail = f"status py={py_st} rs={rs_st}"
            elif py_b.decode("utf-8", errors="replace").strip() != rs_b.decode("utf-8", errors="replace").strip():
                status = "DIFF"
                detail = f"text len py={len(py_b)} rs={len(rs_b)}"
        elif mode == "html_ok":
            if py_st != rs_st or rs_st != 200:
                status = "FAIL"
                detail = f"status py={py_st} rs={rs_st}"
            elif "<html" not in rs_b.decode("utf-8", errors="ignore").lower():
                status = "FAIL"
                detail = "missing <html>"
        elif mode == "json_schema":
            if py_st != rs_st:
                status = "FAIL"
                detail = f"status py={py_st} rs={rs_st}"
            else:
                try:
                    py_j = json.loads(py_b)
                    rs_j = json.loads(rs_b)
                    if isinstance(py_j, dict) and isinstance(rs_j, dict):
                        missing = set(py_j.keys()) - set(rs_j.keys())
                        if missing:
                            status = "DIFF"
                            detail = f"missing keys: {sorted(missing)}"
                except Exception as e:
                    status = "FAIL"
                    detail = f"json err: {e}"
        elif mode == "meta1":
            if py_st != rs_st:
                status = "FAIL"
                detail = f"status py={py_st} rs={rs_st}"
            elif py_st == 200:
                ok, detail = compare_metadata1(json.loads(py_b), json.loads(rs_b))
                if not ok:
                    status = "DIFF"
        elif mode == "obs":
            if py_st != rs_st:
                status = "FAIL"
                detail = f"status py={py_st} rs={rs_st}"
            elif py_st == 200:
                ok, detail = compare_obs_records(json.loads(py_b), json.loads(rs_b))
                if not ok:
                    status = "DIFF"
        elif mode == "json_data_only":
            if py_st != rs_st:
                status = "FAIL"
                detail = f"status py={py_st} rs={rs_st}"
            elif py_st == 200:
                py_j = json.loads(py_b)
                rs_j = json.loads(rs_b)
                for k in ("dimensions", "coordinates", "variables"):
                    ok, detail = approx_equal(py_j.get(k), rs_j.get(k), tol=tol, path=k)
                    if not ok:
                        status = "DIFF"
                        break
        elif mode == "json_exact":
            if py_st != rs_st:
                status = "FAIL"
                detail = f"status py={py_st} rs={rs_st}"
            elif py_st == 200:
                try:
                    ok, detail = approx_equal(json.loads(py_b), json.loads(rs_b), tol=tol)
                    if not ok:
                        status = "DIFF"
                except Exception as e:
                    status = "FAIL"
                    detail = f"json err: {e}"
        elif mode == "csv_dl":
            if py_st != rs_st or rs_st != 200:
                status = "FAIL"
                detail = f"status py={py_st} rs={rs_st}"
            else:
                py_rows = list(csv.reader(io.StringIO(py_b.decode("utf-8"))))
                rs_rows = list(csv.reader(io.StringIO(rs_b.decode("utf-8"))))
                if len(py_rows) != len(rs_rows):
                    status = "DIFF"
                    detail = f"rows py={len(py_rows)} rs={len(rs_rows)}"
                elif sorted(py_rows[0]) != sorted(rs_rows[0]):
                    status = "DIFF"
                    detail = f"hdr py={py_rows[0]} rs={rs_rows[0]}"
                else:
                    detail = f"rows={len(rs_rows)-1} cols={len(rs_rows[0])}"
        elif mode == "bin_dl":
            if rs_st == 200 and len(rs_b) > 0:
                if py_st != 200:
                    status = "RS_OK(PY_ERR)"
                    detail = f"py={py_st} rs=200({len(rs_b)}B)"
                else:
                    detail = f"py={len(py_b)}B rs={len(rs_b)}B"
            else:
                status = "FAIL"
                detail = f"status py={py_st} rs={rs_st}"

        results.append((group, name, py_st, rs_st, py_ms, rs_ms, status, detail))
        print(f"[{group:<9}] {name:<32} PY={py_st:<3}({py_ms:7.1f}ms) RS={rs_st:<3}({rs_ms:7.1f}ms) | {status:<13} {detail}")

    # 1. SYSTEM & DOCS
    run_case("SYSTEM", "GET /health", "/health", mode="json_schema")
    run_case("SYSTEM", "GET /apidocs/", "/apidocs/", mode="html_ok", headers={"Accept": "text/html"})
    run_case("SYSTEM", "GET /apispec_1.json", "/apispec_1.json", mode="status_only")

    # 2. DATA HEALTH (/health/*)
    run_case("HEALTH", "GET /health/model/forecast json", "/health/model/forecast?format=json", mode="json_exact")
    run_case("HEALTH", "GET /health/model/forecast text", "/health/model/forecast", mode="text_exact", headers={"Accept": "*/*"})
    run_case("HEALTH", "GET /health/model filter", "/health/model/forecast?format=json&model=inawaves", mode="json_exact")
    for obs in ("maws", "vaws", "svp", "arvor_i", "arvor_c"):
        run_case("HEALTH", f"GET /health/obs/{obs} json", f"/health/obs/{obs}?format=json", mode="json_exact")
    run_case("HEALTH", "GET /health/obs/unknown 404", "/health/obs/nonexistent_obs?format=json", mode="status_only")
    run_case("HEALTH", "GET /health/radar/hf json", "/health/radar/hf?format=json", mode="json_exact")
    run_case("HEALTH", "GET /health/radar/hf text", "/health/radar/hf", mode="text_exact", headers={"Accept": "*/*"})
    run_case("HEALTH", "GET /health/radar/weather json", "/health/radar/weather?format=json&location=Jakarta", mode="json_exact")
    run_case("HEALTH", "GET /health/satellite/himawari", "/health/satellite/himawari?format=json", mode="json_exact")
    run_case("HEALTH", "GET /health/satellite/hima", "/health/satellite/hima?format=json", mode="json_exact")
    run_case("HEALTH", "GET /health/summary json", "/health/summary?format=json", mode="json_exact")
    run_case("HEALTH", "GET /health/summary text", "/health/summary", mode="text_exact", headers={"Accept": "*/*"})

    # 3. METADATA (/internal/metadata1 & /internal/metadata2)
    for dt, dn in [
        ("model", "inawaves"),
        ("model", "inacawo_wrf_2d"),
        ("model", "inacawo_wrf_3d"),
        ("model", "inacawo_ocean_2d"),
        ("model", "inacawo_ocean_3d"),
        ("model", "inaflows"),
        ("grid", "bada"),
        ("grid", "sega"),
        ("obs", "maws"),
        ("obs", "svp"),
        ("obs", "arvor_c"),
    ]:
        run_case("META1", f"metadata1 {dt}/{dn}", f"/internal/metadata1?datatype={dt}&dataname={dn}", mode="meta1")
    run_case("META1", "metadata1 weather_radar 400", "/internal/metadata1?datatype=weather_radar&dataname=x", mode="status_only")

    for dt, dn in [
        ("model", "inawaves"),
        ("model", "inacawo_ocean_2d"),
        ("grid", "bada"),
        ("obs", "maws"),
        ("obs", "svp"),
    ]:
        run_case("META2", f"metadata2 {dt}/{dn}", f"/internal/metadata2?datatype={dt}&dataname={dn}", mode="json_exact")
    run_case("META2", "metadata2 weather_radar 400", "/internal/metadata2?datatype=weather_radar&dataname=x", mode="status_only")

    # 3B. NEARBY STATIONS (/internal/nearby-stations)
    run_case("NEARBY", "nearby bada outer edge r=1", "/internal/nearby-stations?lat=-5.70&lon=105.86&radius=1")
    run_case("NEARBY", "nearby bada outer edge r=5", "/internal/nearby-stations?lat=-5.70&lon=105.86&radius=5")
    run_case("NEARBY", "nearby sega inside r=1", "/internal/nearby-stations?lat=-8.60&lon=115.60&radius=1")
    run_case("NEARBY", "nearby custom r=50", "/internal/nearby-stations?lat=-5.85&lon=105.95&radius=50")
    run_case("NEARBY", "nearby types=obs max_age=30", "/internal/nearby-stations?lat=-5.85&lon=105.95&radius=50&types=obs&max_age_days=30")
    run_case("NEARBY", "nearby historical Dec 3", "/internal/nearby-stations?lat=-5.85&lon=105.95&radius=50&starttime=2026-12-03T00:00:00&endtime=2026-12-03T23:59:59")
    run_case("NEARBY", "nearby missing lat 400", "/internal/nearby-stations?lon=105.95", mode="status_only")
    run_case("NEARBY", "nearby bad radius 400", "/internal/nearby-stations?lat=-5.85&lon=105.95&radius=-1", mode="status_only")

    # 4. DATA QUERY (/internal/data) - ALL MODELS, GRIDS, OBS & MODES
    run_case("DATA", "model inawaves point 3d", f"/internal/data?datatype=model&dataname=inawaves&lat=-6&lon=106&starttime={d_m3}T00:00:00&endtime={d_m1}T23:00:00")
    run_case("DATA", "model inawaves single time", f"/internal/data?datatype=model&dataname=inawaves&lat=-6&lon=106&var=hs,hmax&time={d_m1}T06:00:00")
    run_case("DATA", "model inawaves time_step=6", f"/internal/data?datatype=model&dataname=inawaves&lat=-6&lon=106&var=hs&starttime={d_m1}T00:00:00&endtime={d_m1}T23:00:00&time_step=6")
    run_case("DATA", "model inawaves bbox", f"/internal/data?datatype=model&dataname=inawaves&minlat=-6.5&maxlat=-6.0&minlon=106.0&maxlon=106.5&var=hs&starttime={d_m1}T00:00:00&endtime={d_m1}T06:00:00")
    run_case("DATA", "model inawaves line (2pts)", f"/internal/data?datatype=model&dataname=inawaves&lat=-6.5,-6.0&lon=106.0,106.5&var=hs&starttime={d_m1}T00:00:00&endtime={d_m1}T06:00:00", tol=1e-2)
    run_case("DATA", "model inawaves polygon avg", f"/internal/data?datatype=model&dataname=inawaves&lat=-6.5,-6.5,-6.0,-6.0&lon=106.0,106.5,106.5,106.0&var=hs&starttime={d_m1}T00:00:00&endtime={d_m1}T06:00:00", mode="json_data_only", tol=1e-2)
    run_case("DATA", "model inawaves polygon masking", f"/internal/data?datatype=model&dataname=inawaves&lat=-6.5,-6.5,-6.0,-6.0&lon=106.0,106.5,106.5,106.0&var=hs&starttime={d_m1}T00:00:00&endtime={d_m1}T06:00:00&mode=masking", mode="json_schema")
    run_case("DATA", "model inawaves trajectory", f"/internal/data?datatype=model&dataname=inawaves&lat=-6.5,-6.0&lon=106.0,106.5&var=hs&starttime={d_m1}T00:00:00&endtime={d_m1}T06:00:00&mode=trajectory", tol=1e-2)
    run_case("DATA", "model inawaves tracktime", f"/internal/data?datatype=model&dataname=inawaves&lat=-6.5,-6.0&lon=106.0,106.5&time={d_m1}T00:00:00,{d_m1}T06:00:00&var=hs&mode=tracktime", tol=1e-2)
    run_case("DATA", "model inawaves stream=true", f"/internal/data?datatype=model&dataname=inawaves&lat=-6&lon=106&var=hs&starttime={d_m1}T00:00:00&endtime={d_m1}T06:00:00&stream=true")
    run_case("DATA", "model inawaves HTML preview", f"/internal/data?datatype=model&dataname=inawaves&lat=-6&lon=106&var=hs&starttime={d_m1}T00:00:00&endtime={d_m1}T03:00:00", mode="html_ok", headers={"Accept": "text/html"})

    run_case("DATA", "model wrf_2d point", f"/internal/data?datatype=model&dataname=inacawo_wrf_2d&lat=-6.2&lon=106.85&var=TEMP_AIR_2M,RELHUM_2M&starttime={d_m1}T00:00:00&endtime={d_m1}T06:00:00")
    run_case("DATA", "model wrf_3d level=100000", f"/internal/data?datatype=model&dataname=inacawo_wrf_3d&lat=-6.2&lon=106.85&var=TEMP_AIR&level=100000&starttime={d_m1}T00:00:00&endtime={d_m1}T06:00:00")
    run_case("DATA", "model ocean_2d point", f"/internal/data?datatype=model&dataname=inacawo_ocean_2d&lat=-6.2&lon=106.85&var=sig_wave_height,temp_sur&starttime={d_m1}T00:00:00&endtime={d_m1}T06:00:00")
    run_case("DATA", "model ocean_3d level=0", f"/internal/data?datatype=model&dataname=inacawo_ocean_3d&lat=-6.2&lon=106.85&level=0&starttime={d_m1}T00:00:00&endtime={d_m1}T06:00:00")
    run_case("DATA", "model inaflows latest", "/internal/data?datatype=model&dataname=inaflows&lat=-6.2&lon=106.85&level=0&starttime=2026-11-16T00:00:00&endtime=2026-11-16T06:00:00")

    run_case("DATA", "grid bada point", f"/internal/data?datatype=grid&dataname=bada&lat=-5.85&lon=105.85&starttime={d_m1}T00:00:00&endtime={d_m1}T06:00:00")
    run_case("DATA", "grid sega point", f"/internal/data?datatype=grid&dataname=sega&lat=-8.60&lon=115.60&starttime={d_m1}T00:00:00&endtime={d_m1}T06:00:00")

    run_case("DATA", "obs maws non-empty (Dec 3)", "/internal/data?datatype=obs&dataname=maws&starttime=2026-12-03T22:00:00&endtime=2026-12-03T23:59:59", mode="obs")
    run_case("DATA", "obs maws var + bmkgid=ADL", "/internal/data?datatype=obs&dataname=maws&bmkgid=ADL&var=temperature,pressure&starttime=2026-12-03T20:00:00&endtime=2026-12-03T23:59:59", mode="obs")
    run_case("DATA", "obs vaws non-empty (Dec 3)", "/internal/data?datatype=obs&dataname=vaws&starttime=2026-12-03T22:00:00&endtime=2026-12-03T23:59:59", mode="obs")
    run_case("DATA", "obs svp non-empty (2022-12-03)", "/internal/data?datatype=obs&dataname=svp&starttime=2022-12-03T00:00:00&endtime=2022-12-03T23:59:59", mode="obs")
    run_case("DATA", "obs arvor_i non-empty (Nov 30)", "/internal/data?datatype=obs&dataname=arvor_i&starttime=2026-11-30T00:00:00&endtime=2026-11-30T23:59:59", mode="obs")
    run_case("DATA", "obs arvor_c non-empty (2024)", "/internal/data?datatype=obs&dataname=arvor_c&starttime=2024-08-23T00:00:00&endtime=2024-08-23T23:59:59", mode="obs")
    run_case("DATA", "obs arvor_c empty -> 200 []", "/internal/data?datatype=obs&dataname=arvor_c&starttime=2026-12-31T00:00:00&endtime=2026-12-31T23:00:00", mode="obs")
    run_case("DATA", "obs unknown -> 404", "/internal/data?datatype=obs&dataname=unknown_obs&starttime=2026-12-06T00:00:00&endtime=2026-12-06T03:00:00", mode="status_only")

    run_case("ERROR", "data weather_radar 400", "/internal/data?datatype=weather_radar&dataname=x", mode="status_only")
    run_case("ERROR", "data missing date 404 JSON", "/internal/data?datatype=model&dataname=inacawo_ocean_2d&starttime=2099-01-01T00:00:00&endtime=2099-01-01T06:00:00", mode="json_exact", headers={"Accept": "*/*"})
    run_case("ERROR", "unknown route 404 JSON", "/does/not/exist", mode="status_only", headers={"Accept": "*/*"})
    run_case("ERROR", "unknown route 404 HTML", "/does/not/exist", mode="status_only", headers={"Accept": "text/html"})

    # 5. ASYNC JOBS (/internal/data?async=true -> /jobs/:id -> /jobs/:id/result)
    for label, base in [("PY", PY_BASE), ("RS", RS_BASE)]:
        st, _, b, ms = req_http(f"{base}/internal/data?datatype=model&dataname=inawaves&lat=-6&lon=106&var=hs&starttime={d_m1}T00:00:00&endtime={d_m1}T06:00:00&async=true")
        jid = json.loads(b).get("job_id") if st == 202 else None
        poll_st, res_st, res_data = 0, 0, None
        if jid:
            for _ in range(30):
                poll_st, _, pb, _ = req_http(f"{base}/internal/data/jobs/{jid}")
                pj = json.loads(pb)
                if pj.get("status") in ("completed", "failed"):
                    break
                time.sleep(0.2)
            res_st, _, rb, _ = req_http(f"{base}/internal/data/jobs/{jid}/result")
            if res_st == 200:
                res_data = json.loads(rb)
        if label == "PY":
            py_async = (st, poll_st, res_st, res_data, ms)
        else:
            rs_async = (st, poll_st, res_st, res_data, ms)
    ok_async, det_async = approx_equal(py_async[3], rs_async[3], tol=1e-3)
    st_async = "PASS" if (py_async[:3] == (202, 200, 200) and rs_async[:3] == (202, 200, 200) and ok_async) else "DIFF"
    results.append(("ASYNC", "async=true + jobs + result", py_async[2], rs_async[2], py_async[4], rs_async[4], st_async, det_async))
    print(f"[{'ASYNC':<9}] {'async=true + jobs + result':<32} PY={py_async[2]:<3}({py_async[4]:7.1f}ms) RS={rs_async[2]:<3}({rs_async[4]:7.1f}ms) | {st_async:<13} {det_async}")
    run_case("ASYNC", "jobs/missing 404", "/internal/data/jobs/00000000-0000-0000-0000-000000000000", mode="status_only")

    # 6. DOWNLOADS (/internal/download)
    run_case("DOWNLOAD", "model inawaves 3d .nc", f"/internal/download?datatype=model&dataname=inawaves&starttime={d_m3}T00:00:00&endtime={today_s}T00:00:00&minlat=-10&maxlat=-5&minlon=105&maxlon=110&format=netcdf", mode="bin_dl")
    run_case("DOWNLOAD", "model inawaves .csv", f"/internal/download?datatype=model&dataname=inawaves&starttime={d_m1}T00:00:00&endtime={d_m1}T06:00:00&minlat=-6.5&maxlat=-6.0&minlon=106.0&maxlon=106.5&var=hs&format=csv", mode="csv_dl")
    run_case("DOWNLOAD", "model inawaves .zarr.zip", f"/internal/download?datatype=model&dataname=inawaves&starttime={d_m1}T00:00:00&endtime={d_m1}T06:00:00&minlat=-6.5&maxlat=-6.0&minlon=106.0&maxlon=106.5&var=hs&format=zarr", mode="bin_dl")
    run_case("DOWNLOAD", "grid bada .nc", f"/internal/download?datatype=grid&dataname=bada&starttime={d_m1}T00:00:00&endtime={d_m1}T06:00:00&format=netcdf", mode="bin_dl")
    run_case("DOWNLOAD", "obs maws default (.csv)", "/internal/download?datatype=obs&dataname=maws&var=temperature&starttime=2026-12-03T22:00:00&endtime=2026-12-03T23:59:59", mode="csv_dl")
    run_case("DOWNLOAD", "obs maws .nc", "/internal/download?datatype=obs&dataname=maws&var=temperature&starttime=2026-12-03T22:00:00&endtime=2026-12-03T23:59:59&format=netcdf", mode="bin_dl")
    run_case("DOWNLOAD", "download weather_radar 400", "/internal/download?datatype=weather_radar&dataname=x", mode="status_only")

    # 7. CACHE, HISTORY, CUSTOM API
    run_case("CACHE", "GET /internal/cache/status", "/internal/cache/status", mode="json_schema")
    run_case("CACHE", "GET /cache/status", "/cache/status", mode="json_schema")
    run_case("HISTORY", "GET /history?format=json", "/history?format=json&limit=5", mode="json_schema")
    run_case("HISTORY", "GET /internal/history json", "/internal/history?format=json&limit=5", mode="json_schema")
    run_case("HISTORY", "GET /history HTML", "/history", mode="html_ok", headers={"Accept": "text/html"})
    run_case("CUSTOM", "GET /api/backend-endpoint", "/api/backend-endpoint", mode="json_exact")
    run_case("CUSTOM", "POST /api/backend-endpoint", "/api/backend-endpoint", mode="json_exact", method="POST", body={"user_id": "test_1", "action": "ping"})

    # Safe destructive checks on Rust (:8450) ONLY
    c_st, _, c_b, c_ms = req_http(f"{RS_BASE}/internal/cache/clear?target=jobs", method="POST")
    h_st, _, h_b, h_ms = req_http(f"{RS_BASE}/history/clear", method="POST")
    print(f"[{'RS_ONLY':<9}] {'POST /cache/clear?target=jobs':<32} RS={c_st} ({c_ms:.1f}ms) | {'PASS' if c_st == 200 else 'FAIL'}")
    print(f"[{'RS_ONLY':<9}] {'POST /history/clear':<32} RS={h_st} ({h_ms:.1f}ms) | {'PASS' if h_st == 200 else 'FAIL'}")

    # Summary
    total = len(results)
    passed = sum(1 for r in results if r[6] in ("PASS", "RS_OK(PY_ERR)"))
    diffs = [r for r in results if r[6] == "DIFF"]
    fails = [r for r in results if r[6] == "FAIL"]

    print("\n" + "=" * 95)
    print(f"SUMMARY: {passed}/{total} PASS | {len(diffs)} DIFF | {len(fails)} FAIL")
    if diffs:
        print("\nDIFFS:")
        for r in diffs:
            print(f"  - [{r[0]}] {r[1]}: {r[7]}")
    if fails:
        print("\nFAILS:")
        for r in fails:
            print(f"  - [{r[0]}] {r[1]}: PY={r[2]} RS={r[3]} {r[7]}")
    print("=" * 95)


if __name__ == "__main__":
    main()
