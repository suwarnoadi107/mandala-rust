#!/usr/bin/env python3
"""
Zero-Dependency Synthetic Zarr v2 & Data Health Seeder for Mandala Local Demo.

Populates a local S3-compatible object store (MinIO) with realistic synthetic
meteorological, oceanographic, HF Radar, and marine observation datasets in
consolidated Zarr v2 format (100% compatible with both Python xarray/zarr and
Rust S3ZarrStore).

Uses ONLY the Python 3 standard library (no pip install required).

Environment variables:
    S3_ENDPOINT        S3-compatible endpoint (default: http://127.0.0.1:19000)
    S3_BUCKET          Target bucket name (default: mandala-demo)
    S3_REGION          S3 region (default: us-east-1)
    S3_KEY_API         Access key (default: minioadmin)
    S3_SECRET_API      Secret key (default: minioadmin)
    SEED_DAYS          Number of recent days for model/grid/obs (default: 4)
    SAMPLE_HEALTH_DIR  Optional directory to also write synthetic health_*.csv
"""

from __future__ import annotations

import argparse
import concurrent.futures
import csv
import datetime as dt
import hashlib
import hmac
import json
import math
import os
import ssl
import struct
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import zlib
from typing import Any, Dict, List, Optional, Sequence, Tuple


# ---------------------------------------------------------------------------
# Pure-stdlib AWS SigV4 S3 Client (path-style, MinIO & S3 compatible)
# ---------------------------------------------------------------------------
class SimpleS3Client:
    def __init__(
        self,
        endpoint: str,
        bucket: str,
        access_key: str,
        secret_key: str,
        region: str = "us-east-1",
    ) -> None:
        self.endpoint = endpoint.rstrip("/")
        self.bucket = bucket
        self.access_key = access_key
        self.secret_key = secret_key
        self.region = region
        parsed = urllib.parse.urlparse(self.endpoint)
        self.scheme = parsed.scheme or "http"
        self.host = parsed.netloc
        self._ssl_ctx = None
        if self.scheme == "https":
            ctx = ssl.create_default_context()
            ctx.check_hostname = False
            ctx.verify_mode = ssl.CERT_NONE
            self._ssl_ctx = ctx

    @staticmethod
    def _sign(key: bytes, msg: str) -> bytes:
        return hmac.new(key, msg.encode("utf-8"), hashlib.sha256).digest()

    def _signing_key(self, date_stamp: str) -> bytes:
        k_date = self._sign(("AWS4" + self.secret_key).encode("utf-8"), date_stamp)
        k_region = self._sign(k_date, self.region)
        k_service = self._sign(k_region, "s3")
        return self._sign(k_service, "aws4_request")

    def _request(
        self,
        method: str,
        path: str,
        body: bytes = b"",
        content_type: str = "application/octet-stream",
        timeout: int = 30,
    ) -> Tuple[int, bytes]:
        now = dt.datetime.now(dt.timezone.utc)
        amz_date = now.strftime("%Y%m%dT%H%M%SZ")
        date_stamp = now.strftime("%Y%m%d")

        # Encode path segments preserving '/'
        canonical_uri = "/" + "/".join(
            urllib.parse.quote(seg, safe="-_.~")
            for seg in path.lstrip("/").split("/")
        )
        payload_hash = hashlib.sha256(body).hexdigest()

        headers = {
            "host": self.host,
            "x-amz-content-sha256": payload_hash,
            "x-amz-date": amz_date,
        }
        signed_headers = ";".join(sorted(headers.keys()))
        canonical_headers = "".join(
            f"{k}:{headers[k]}\n" for k in sorted(headers.keys())
        )
        canonical_request = "\n".join(
            [
                method,
                canonical_uri,
                "",
                canonical_headers,
                signed_headers,
                payload_hash,
            ]
        )

        credential_scope = f"{date_stamp}/{self.region}/s3/aws4_request"
        string_to_sign = "\n".join(
            [
                "AWS4-HMAC-SHA256",
                amz_date,
                credential_scope,
                hashlib.sha256(canonical_request.encode("utf-8")).hexdigest(),
            ]
        )
        signature = hmac.new(
            self._signing_key(date_stamp),
            string_to_sign.encode("utf-8"),
            hashlib.sha256,
        ).hexdigest()

        auth_header = (
            f"AWS4-HMAC-SHA256 Credential={self.access_key}/{credential_scope}, "
            f"SignedHeaders={signed_headers}, Signature={signature}"
        )

        req_headers = {
            "Host": self.host,
            "x-amz-date": amz_date,
            "x-amz-content-sha256": payload_hash,
            "Authorization": auth_header,
        }
        if body or method == "PUT":
            req_headers["Content-Type"] = content_type

        url = f"{self.endpoint}{canonical_uri}"
        req = urllib.request.Request(url, data=body if method == "PUT" else None, headers=req_headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=timeout, context=self._ssl_ctx) as resp:
                return resp.status, resp.read()
        except urllib.error.HTTPError as exc:
            return exc.code, exc.read()

    def wait_until_ready(self, max_wait_sec: int = 60) -> None:
        deadline = time.monotonic() + max_wait_sec
        health_url = f"{self.endpoint}/minio/health/live"
        last_err = None
        while time.monotonic() < deadline:
            try:
                req = urllib.request.Request(health_url, method="GET")
                with urllib.request.urlopen(req, timeout=5, context=self._ssl_ctx) as resp:
                    if resp.status == 200:
                        return
            except Exception as exc:
                last_err = exc
                # Fallback: check bucket HEAD for non-MinIO S3 endpoints
                try:
                    code, _ = self._request("HEAD", f"/{self.bucket}", timeout=5)
                    if code in (200, 403, 404):
                        return
                except Exception as exc2:
                    last_err = exc2
            time.sleep(1.0)
        raise RuntimeError(f"S3 endpoint {self.endpoint} not ready after {max_wait_sec}s: {last_err}")

    def ensure_bucket(self) -> None:
        code, body = self._request("HEAD", f"/{self.bucket}")
        if code == 200:
            return
        code, body = self._request("PUT", f"/{self.bucket}")
        if code not in (200, 204, 409):
            raise RuntimeError(f"Failed to create bucket '{self.bucket}': HTTP {code} {body.decode('utf-8', 'ignore')}")

    def put_object(self, key: str, data: bytes, content_type: str = "application/octet-stream") -> None:
        clean_key = key.lstrip("/")
        path = f"/{self.bucket}/{clean_key}"
        for attempt in range(3):
            code, body = self._request("PUT", path, body=data, content_type=content_type)
            if code in (200, 201, 204):
                return
            if attempt < 2:
                time.sleep(0.5 * (attempt + 1))
            else:
                raise RuntimeError(f"PUT {path} failed: HTTP {code} {body.decode('utf-8', 'ignore')}")


# ---------------------------------------------------------------------------
# Zarr v2 Consolidated Group Builder (Python xarray + Rust S3ZarrStore parity)
# ---------------------------------------------------------------------------
class ZarrV2GroupBuilder:
    """Constructs a consolidated Zarr v2 store in memory and uploads objects to S3."""

    def __init__(self, prefix: str, group_attrs: Optional[Dict[str, Any]] = None) -> None:
        self.prefix = prefix.strip("/")
        self.group_attrs = group_attrs if group_attrs is not None else {}
        self.metadata_entries: Dict[str, Any] = {
            ".zgroup": {"zarr_format": 2},
            ".zattrs": self.group_attrs,
        }
        self.objects: Dict[str, Tuple[bytes, str]] = {}

    def _add_meta(self, rel_path: str, obj: Dict[str, Any]) -> None:
        self.metadata_entries[rel_path] = obj
        raw = json.dumps(obj, separators=(",", ":")).encode("utf-8")
        self.objects[f"{self.prefix}/{rel_path}"] = (raw, "application/json")

    def add_1d_time_ns(self, name: str, dim_name: str, timestamps_ns: Sequence[int]) -> None:
        n = len(timestamps_ns)
        zarray = {
            "chunks": [max(1, n)],
            "compressor": {"id": "zlib", "level": 1},
            "dimension_separator": ".",
            "dtype": "<M8[ns]",
            "fill_value": None,
            "filters": None,
            "order": "C",
            "shape": [n],
            "zarr_format": 2,
        }
        self._add_meta(f"{name}/.zarray", zarray)
        self._add_meta(f"{name}/.zattrs", {"_ARRAY_DIMENSIONS": [dim_name]})
        raw = struct.pack(f"<{n}q", *timestamps_ns)
        self.objects[f"{self.prefix}/{name}/0"] = (zlib.compress(raw, level=1), "application/octet-stream")

    def add_1d_f64(self, name: str, dim_name: str, values: Sequence[float], attrs: Optional[Dict[str, Any]] = None) -> None:
        n = len(values)
        zarray = {
            "chunks": [max(1, n)],
            "compressor": {"id": "zlib", "level": 1},
            "dimension_separator": ".",
            "dtype": "<f8",
            "fill_value": "NaN",
            "filters": None,
            "order": "C",
            "shape": [n],
            "zarr_format": 2,
        }
        zattrs = {"_ARRAY_DIMENSIONS": [dim_name]}
        if attrs:
            zattrs.update(attrs)
        self._add_meta(f"{name}/.zarray", zarray)
        self._add_meta(f"{name}/.zattrs", zattrs)
        raw = struct.pack(f"<{n}d", *values)
        self.objects[f"{self.prefix}/{name}/0"] = (zlib.compress(raw, level=1), "application/octet-stream")

    def add_1d_f32(self, name: str, dim_name: str, values: Sequence[float], attrs: Optional[Dict[str, Any]] = None) -> None:
        n = len(values)
        zarray = {
            "chunks": [max(1, n)],
            "compressor": {"id": "zlib", "level": 1},
            "dimension_separator": ".",
            "dtype": "<f4",
            "fill_value": "NaN",
            "filters": None,
            "order": "C",
            "shape": [n],
            "zarr_format": 2,
        }
        zattrs = {"_ARRAY_DIMENSIONS": [dim_name]}
        if attrs:
            zattrs.update(attrs)
        self._add_meta(f"{name}/.zarray", zarray)
        self._add_meta(f"{name}/.zattrs", zattrs)
        raw = struct.pack(f"<{n}f", *values)
        self.objects[f"{self.prefix}/{name}/0"] = (zlib.compress(raw, level=1), "application/octet-stream")

    def add_1d_i32(self, name: str, dim_name: str, values: Sequence[int], attrs: Optional[Dict[str, Any]] = None) -> None:
        n = len(values)
        zarray = {
            "chunks": [max(1, n)],
            "compressor": {"id": "zlib", "level": 1},
            "dimension_separator": ".",
            "dtype": "<i4",
            "fill_value": -9999,
            "filters": None,
            "order": "C",
            "shape": [n],
            "zarr_format": 2,
        }
        zattrs = {"_ARRAY_DIMENSIONS": [dim_name]}
        if attrs:
            zattrs.update(attrs)
        self._add_meta(f"{name}/.zarray", zarray)
        self._add_meta(f"{name}/.zattrs", zattrs)
        raw = struct.pack(f"<{n}i", *values)
        self.objects[f"{self.prefix}/{name}/0"] = (zlib.compress(raw, level=1), "application/octet-stream")

    def add_1d_unicode(self, name: str, dim_name: str, values: Sequence[str], width: int = 24) -> None:
        n = len(values)
        zarray = {
            "chunks": [max(1, n)],
            "compressor": {"id": "zlib", "level": 1},
            "dimension_separator": ".",
            "dtype": f"<U{width}",
            "fill_value": "",
            "filters": None,
            "order": "C",
            "shape": [n],
            "zarr_format": 2,
        }
        self._add_meta(f"{name}/.zarray", zarray)
        self._add_meta(f"{name}/.zattrs", {"_ARRAY_DIMENSIONS": [dim_name]})
        buf = bytearray(n * width * 4)
        for i, s in enumerate(values):
            encoded = s[:width].encode("utf-32-le")
            off = i * width * 4
            buf[off : off + len(encoded)] = encoded
        self.objects[f"{self.prefix}/{name}/0"] = (zlib.compress(bytes(buf), level=1), "application/octet-stream")

    def add_3d_f32_chunked(
        self,
        name: str,
        dims: Tuple[str, str, str],
        shape: Tuple[int, int, int],
        chunks: Tuple[int, int, int],
        values_flat: Sequence[float],
        attrs: Optional[Dict[str, Any]] = None,
    ) -> None:
        nt, ny, nx = shape
        ct, cy, cx = chunks
        zarray = {
            "chunks": [ct, cy, cx],
            "compressor": {"id": "zlib", "level": 1},
            "dimension_separator": ".",
            "dtype": "<f4",
            "fill_value": "NaN",
            "filters": None,
            "order": "C",
            "shape": [nt, ny, nx],
            "zarr_format": 2,
        }
        zattrs = {"_ARRAY_DIMENSIONS": list(dims)}
        if attrs:
            zattrs.update(attrs)
        self._add_meta(f"{name}/.zarray", zarray)
        self._add_meta(f"{name}/.zattrs", zattrs)

        for it_c in range((nt + ct - 1) // ct):
            t0 = it_c * ct
            for iy_c in range((ny + cy - 1) // cy):
                y0 = iy_c * cy
                for ix_c in range((nx + cx - 1) // cx):
                    x0 = ix_c * cx
                    chunk_vals: List[float] = []
                    for dt_i in range(ct):
                        t = t0 + dt_i
                        for dy_i in range(cy):
                            y = y0 + dy_i
                            for dx_i in range(cx):
                                x = x0 + dx_i
                                if t < nt and y < ny and x < nx:
                                    chunk_vals.append(values_flat[(t * ny + y) * nx + x])
                                else:
                                    chunk_vals.append(float("nan"))
                    raw = struct.pack(f"<{len(chunk_vals)}f", *chunk_vals)
                    chunk_key = f"{self.prefix}/{name}/{it_c}.{iy_c}.{ix_c}"
                    self.objects[chunk_key] = (zlib.compress(raw, level=1), "application/octet-stream")

    def add_4d_f32_chunked(
        self,
        name: str,
        dims: Tuple[str, str, str, str],
        shape: Tuple[int, int, int, int],
        chunks: Tuple[int, int, int, int],
        values_flat: Sequence[float],
        attrs: Optional[Dict[str, Any]] = None,
    ) -> None:
        nt, nl, ny, nx = shape
        ct, cl, cy, cx = chunks
        zarray = {
            "chunks": [ct, cl, cy, cx],
            "compressor": {"id": "zlib", "level": 1},
            "dimension_separator": ".",
            "dtype": "<f4",
            "fill_value": "NaN",
            "filters": None,
            "order": "C",
            "shape": [nt, nl, ny, nx],
            "zarr_format": 2,
        }
        zattrs = {"_ARRAY_DIMENSIONS": list(dims)}
        if attrs:
            zattrs.update(attrs)
        self._add_meta(f"{name}/.zarray", zarray)
        self._add_meta(f"{name}/.zattrs", zattrs)

        stride_t = nl * ny * nx
        stride_l = ny * nx
        for it_c in range((nt + ct - 1) // ct):
            t0 = it_c * ct
            for il_c in range((nl + cl - 1) // cl):
                l0 = il_c * cl
                for iy_c in range((ny + cy - 1) // cy):
                    y0 = iy_c * cy
                    for ix_c in range((nx + cx - 1) // cx):
                        x0 = ix_c * cx
                        chunk_vals: List[float] = []
                        for dt_i in range(ct):
                            t = t0 + dt_i
                            for dl_i in range(cl):
                                lv = l0 + dl_i
                                for dy_i in range(cy):
                                    y = y0 + dy_i
                                    for dx_i in range(cx):
                                        x = x0 + dx_i
                                        if t < nt and lv < nl and y < ny and x < nx:
                                            chunk_vals.append(values_flat[t * stride_t + lv * stride_l + y * nx + x])
                                        else:
                                            chunk_vals.append(float("nan"))
                        raw = struct.pack(f"<{len(chunk_vals)}f", *chunk_vals)
                        chunk_key = f"{self.prefix}/{name}/{it_c}.{il_c}.{iy_c}.{ix_c}"
                        self.objects[chunk_key] = (zlib.compress(raw, level=1), "application/octet-stream")

    def finalize_objects(self) -> Dict[str, Tuple[bytes, str]]:
        # Write root .zgroup, .zattrs, and consolidated .zmetadata
        self.objects[f"{self.prefix}/.zgroup"] = (
            json.dumps({"zarr_format": 2}, separators=(",", ":")).encode("utf-8"),
            "application/json",
        )
        self.objects[f"{self.prefix}/.zattrs"] = (
            json.dumps(self.group_attrs, separators=(",", ":")).encode("utf-8"),
            "application/json",
        )
        consolidated = {
            "metadata": self.metadata_entries,
            "zarr_consolidated_format": 1,
        }
        self.objects[f"{self.prefix}/.zmetadata"] = (
            json.dumps(consolidated, separators=(",", ":")).encode("utf-8"),
            "application/json",
        )
        return self.objects


# ---------------------------------------------------------------------------
# Synthetic Field Generators
# ---------------------------------------------------------------------------
def linspace(lo: float, hi: float, n: int) -> List[float]:
    if n <= 1:
        return [lo]
    step = (hi - lo) / (n - 1)
    return [lo + i * step for i in range(n)]


def dt_to_ns(d: dt.datetime) -> int:
    return int(d.replace(tzinfo=dt.timezone.utc).timestamp()) * 1_000_000_000


def build_zcollection_json(
    dataname: str,
    datatype: str,
    dimensions: List[str],
    variables: List[Dict[str, Any]],
) -> bytes:
    payload = {
        "name": dataname,
        "datatype": datatype,
        "synthetic": True,
        "description": f"Synthetic portfolio demo collection for {datatype}/{dataname}",
        "dataset": {
            "dimensions": dimensions,
            "variables": variables,
        },
    }
    return json.dumps(payload, indent=2).encode("utf-8")


def synth_field_3d(
    times_hr: List[int],
    lats: List[float],
    lons: List[float],
    base: float,
    amp: float,
    phase: float = 0.0,
    clamp_min: Optional[float] = None,
) -> List[float]:
    out: List[float] = []
    for hr in times_hr:
        t_term = math.sin((hr / 24.0) * 2.0 * math.pi + phase)
        for la in lats:
            lat_term = math.cos(math.radians(la * 3.0))
            for lo in lons:
                lon_term = math.sin(math.radians((lo - 90.0) * 4.0) + phase)
                val = base + amp * (0.5 * t_term + 0.3 * lat_term + 0.2 * lon_term)
                if clamp_min is not None and val < clamp_min:
                    val = clamp_min
                out.append(round(val, 4))
    return out


def synth_field_4d(
    times_hr: List[int],
    levels: List[float],
    lats: List[float],
    lons: List[float],
    base: float,
    amp: float,
    level_slope: float,
    phase: float = 0.0,
) -> List[float]:
    out: List[float] = []
    n_lvl = max(1, len(levels))
    for hr in times_hr:
        t_term = math.sin((hr / 24.0) * 2.0 * math.pi + phase)
        for li, _ in enumerate(levels):
            lvl_offset = (li / max(1, n_lvl - 1)) * level_slope
            for la in lats:
                lat_term = math.cos(math.radians(la * 3.0))
                for lo in lons:
                    lon_term = math.sin(math.radians((lo - 90.0) * 4.0) + phase)
                    val = base + lvl_offset + amp * (0.5 * t_term + 0.3 * lat_term + 0.2 * lon_term)
                    out.append(round(val, 4))
    return out


# ---------------------------------------------------------------------------
# Dataset Builders
# ---------------------------------------------------------------------------
def build_all_demo_objects(today_utc: dt.date, seed_days: int = 4) -> Dict[str, Tuple[bytes, str]]:
    all_objs: Dict[str, Tuple[bytes, str]] = {}
    dates = [today_utc - dt.timedelta(days=offset) for offset in range(seed_days - 1, -1, -1)]
    ny, nx = 24, 44  # Clean 2x2 quadrant chunks: (12, 22)

    # 1. MODELS (daily partitions)
    model_specs: Dict[str, Dict[str, Any]] = {
        "inacawo_wrf_2d": {
            "time_dim": "TSTEP",
            "lat_dim": "ROW",
            "lon_dim": "COL",
            "lat_range": (-15.0, 15.0),
            "lon_range": (90.0, 145.0),
            "vars_2d": [
                ("TEMP_AIR_2M", 301.5, 4.0, 0.2, 290.0, "K"),
                ("RELHUM_2M", 78.0, 12.0, 1.1, 35.0, "%"),
                ("ACCUM_PCP_TOT", 2.5, 3.0, 2.0, 0.0, "mm"),
                ("U_EASTWARD_10M", 3.5, 4.5, 0.5, None, "m/s"),
                ("V_NORTHWARD_10M", -1.2, 3.5, 1.4, None, "m/s"),
                ("GUST_SPEED_10M", 7.5, 4.0, 0.8, 0.5, "m/s"),
            ],
        },
        "inacawo_ocean_2d": {
            "time_dim": "TSTEP",
            "lat_dim": "ROW",
            "lon_dim": "COL",
            "lat_range": (-15.0, 15.0),
            "lon_range": (90.0, 145.0),
            "vars_2d": [
                ("sig_wave_height", 1.35, 0.85, 0.3, 0.1, "m"),
                ("mean_wave_dir", 180.0, 60.0, 0.9, 0.0, "deg"),
                ("prim_swell_swht", 0.95, 0.55, 0.6, 0.05, "m"),
                ("prim_swell_dir", 205.0, 45.0, 1.2, 0.0, "deg"),
                ("wind_sea_swht", 0.65, 0.45, 1.5, 0.05, "m"),
                ("wind_sea_dir", 145.0, 50.0, 1.8, 0.0, "deg"),
                ("salt_sur", 33.4, 1.2, 0.4, 28.0, "psu"),
                ("temp_sur", 29.1, 1.5, 0.1, 24.0, "degC"),
                ("u_sur_eastward", 0.25, 0.55, 0.7, None, "m/s"),
                ("v_sur_northward", -0.15, 0.45, 1.3, None, "m/s"),
                ("net_salt_flux", 0.02, 0.05, 2.1, None, "psu m/s"),
                ("ubar_eastward", 0.18, 0.35, 0.5, None, "m/s"),
            ],
        },
        "inacawo_wrf_3d": {
            "time_dim": "TSTEP",
            "lat_dim": "ROW",
            "lon_dim": "COL",
            "level_dim": "LAY",
            "levels": [
                100000.0, 95000.0, 90000.0, 85000.0, 80000.0,
                75000.0, 70000.0, 65000.0, 60000.0, 55000.0,
                50000.0, 45000.0, 40000.0, 35000.0, 30000.0,
                25000.0, 20000.0, 15000.0, 10000.0, 5000.0,
            ],
            "lat_range": (-15.0, 15.0),
            "lon_range": (90.0, 145.0),
            "vars_3d": [
                ("TEMP_AIR", 300.0, 3.0, -75.0, 0.2, "K"),
                ("RELHUM", 80.0, 10.0, -55.0, 1.0, "%"),
                ("RAIN_WT_FRAC", 0.0005, 0.0003, -0.0004, 1.7, "kg/kg"),
                ("U_WIND", 4.0, 5.0, 12.0, 0.4, "m/s"),
                ("V_WIND", -1.5, 4.0, 5.0, 1.2, "m/s"),
            ],
        },
        "inacawo_ocean_3d": {
            "time_dim": "TSTEP",
            "lat_dim": "ROW",
            "lon_dim": "COL",
            "level_dim": "LAY",
            "levels": [
                0.0, -5.0, -10.0, -15.0, -20.0, -30.0, -40.0, -50.0, -75.0,
                -100.0, -125.0, -150.0, -200.0, -250.0, -300.0, -400.0,
                -500.0, -600.0, -800.0, -1000.0, -1200.0, -1500.0, -2000.0,
            ],
            "lat_range": (-15.0, 15.0),
            "lon_range": (90.0, 145.0),
            "vars_3d": [
                ("temp", 29.0, 1.2, -24.0, 0.2, "degC"),
                ("salt", 33.2, 0.8, 1.8, 0.9, "psu"),
                ("u_eastward", 0.30, 0.40, -0.25, 0.5, "m/s"),
                ("v_northward", -0.10, 0.35, 0.10, 1.3, "m/s"),
            ],
        },
        "inawaves": {
            "time_dim": "time",
            "lat_dim": "lat",
            "lon_dim": "lon",
            "lat_range": (-15.0, 15.0),
            "lon_range": (90.0, 145.0),
            "vars_2d": [
                ("hs", 1.45, 0.95, 0.3, 0.1, "m"),
                ("t02", 6.5, 2.2, 0.8, 2.0, "s"),
                ("dir", 195.0, 55.0, 1.1, 0.0, "deg"),
                ("uwnd", 4.2, 4.0, 0.4, None, "m/s"),
                ("vwnd", -1.8, 3.2, 1.5, None, "m/s"),
            ],
        },
        "inaflows": {
            "time_dim": "time",
            "lat_dim": "lat",
            "lon_dim": "lon",
            "level_dim": "depth",
            "levels": [0.0, 10.0, 25.0, 50.0, 100.0, 250.0],
            "lat_range": (-16.0, 20.0),
            "lon_range": (80.0, 154.959961),
            "vars_2d": [
                ("zeta", 0.15, 0.45, 0.6, None, "m"),
            ],
            "vars_3d": [
                ("u", 0.35, 0.45, -0.20, 0.2, "m/s"),
                ("v", -0.15, 0.40, 0.12, 1.1, "m/s"),
                ("temp", 28.8, 1.4, -12.0, 0.5, "degC"),
                ("salt", 33.5, 0.9, 1.2, 1.4, "psu"),
            ],
        },
    }

    for model_name, spec in model_specs.items():
        t_dim = spec["time_dim"]
        y_dim = spec["lat_dim"]
        x_dim = spec["lon_dim"]
        l_dim = spec.get("level_dim")
        levels = spec.get("levels")
        lats = linspace(spec["lat_range"][0], spec["lat_range"][1], ny)
        lons = linspace(spec["lon_range"][0], spec["lon_range"][1], nx)

        # .zcollection descriptor
        zcol_dims = [t_dim] + ([l_dim] if l_dim else []) + [y_dim, x_dim]
        zcol_vars: List[Dict[str, Any]] = []
        for vname, *_rest, unit in spec.get("vars_2d", []):
            zcol_vars.append({"name": vname, "dimensions": [t_dim, y_dim, x_dim], "dtype": "<f4", "units": unit})
        for vname, *_rest, unit in spec.get("vars_3d", []):
            zcol_vars.append({"name": vname, "dimensions": [t_dim, l_dim, y_dim, x_dim], "dtype": "<f4", "units": unit})
        all_objs[f"datalake/model/collections/{model_name}/.zcollection"] = (
            build_zcollection_json(model_name, "model", zcol_dims, zcol_vars),
            "application/json",
        )

        for d_idx, day in enumerate(dates):
            # Keep 3D partitions compact (2 days for 3D, all seed_days for 2D)
            if l_dim and model_name in ("inacawo_wrf_3d", "inacawo_ocean_3d") and d_idx < len(dates) - 2:
                continue
            prefix = f"datalake/model/collections/{model_name}/year={day.year}/month={day.month:02d}/day={day.day:02d}"
            grp = ZarrV2GroupBuilder(prefix)
            hours = list(range(24))
            ts_ns = [dt_to_ns(dt.datetime(day.year, day.month, day.day, h, 0, 0)) for h in hours]
            grp.add_1d_time_ns(t_dim, t_dim, ts_ns)
            grp.add_1d_f64(y_dim, y_dim, lats)
            grp.add_1d_f64(x_dim, x_dim, lons)
            if l_dim and levels:
                grp.add_1d_f64(l_dim, l_dim, levels)

            day_phase = d_idx * 0.35
            for vname, base, amp, phase, clamp_min, unit in spec.get("vars_2d", []):
                vals = synth_field_3d(hours, lats, lons, base, amp, phase + day_phase, clamp_min)
                grp.add_3d_f32_chunked(
                    vname,
                    (t_dim, y_dim, x_dim),
                    (len(hours), ny, nx),
                    (len(hours), ny // 2, nx // 2),
                    vals,
                    attrs={"units": unit},
                )
            for vname, base, amp, slope, phase, unit in spec.get("vars_3d", []):
                assert l_dim and levels
                vals = synth_field_4d(hours, levels, lats, lons, base, amp, slope, phase + day_phase)
                cl = 5 if len(levels) == 20 else len(levels)
                grp.add_4d_f32_chunked(
                    vname,
                    (t_dim, l_dim, y_dim, x_dim),
                    (len(hours), len(levels), ny, nx),
                    (len(hours), cl, ny // 2, nx // 2),
                    vals,
                    attrs={"units": unit},
                )
            all_objs.update(grp.finalize_objects())

    # 2. HF RADAR GRIDS (monthly partitions)
    grid_specs = {
        "bada": {"lat_range": (-6.0045, -5.7151), "lon_range": (105.7273, 105.9982)},
        "sega": {"lat_range": (-8.7734, -8.4389), "lon_range": (115.4486, 115.7938)},
    }
    g_ny, g_nx = 20, 20
    # Group target dates by (year, month)
    months_map: Dict[Tuple[int, int], List[dt.date]] = {}
    for day in dates:
        months_map.setdefault((day.year, day.month), []).append(day)

    for grid_name, gspec in grid_specs.items():
        g_lats = linspace(gspec["lat_range"][0], gspec["lat_range"][1], g_ny)
        g_lons = linspace(gspec["lon_range"][0], gspec["lon_range"][1], g_nx)
        zcol_vars = [
            {"name": "u", "dimensions": ["time", "lat", "lon"], "dtype": "<f4", "units": "m/s"},
            {"name": "v", "dimensions": ["time", "lat", "lon"], "dtype": "<f4", "units": "m/s"},
            {"name": "speed", "dimensions": ["time", "lat", "lon"], "dtype": "<f4", "units": "m/s"},
            {"name": "direction", "dimensions": ["time", "lat", "lon"], "dtype": "<f4", "units": "deg"},
        ]
        all_objs[f"datalake/grid/collections/radar/{grid_name}/.zcollection"] = (
            build_zcollection_json(grid_name, "grid", ["time", "lat", "lon"], zcol_vars),
            "application/json",
        )
        for (yr, mo), m_days in months_map.items():
            prefix = f"datalake/grid/collections/radar/{grid_name}/year={yr}/month={mo:02d}"
            grp = ZarrV2GroupBuilder(prefix)
            ts_ns: List[int] = []
            hrs: List[int] = []
            for d in m_days:
                for h in range(24):
                    ts_ns.append(dt_to_ns(dt.datetime(d.year, d.month, d.day, h, 0, 0)))
                    hrs.append(h)
            nt_g = len(ts_ns)
            grp.add_1d_time_ns("time", "time", ts_ns)
            grp.add_1d_f64("lat", "lat", g_lats)
            grp.add_1d_f64("lon", "lon", g_lons)

            u_vals = synth_field_3d(hrs, g_lats, g_lons, 0.25, 0.45, 0.3)
            v_vals = synth_field_3d(hrs, g_lats, g_lons, -0.15, 0.40, 1.1)
            spd_vals = [round(math.hypot(u, v), 4) for u, v in zip(u_vals, v_vals)]
            dir_vals = [round((math.degrees(math.atan2(u, v)) + 360.0) % 360.0, 2) for u, v in zip(u_vals, v_vals)]

            ct_g = min(48, nt_g)
            for vname, vals, unit in [
                ("u", u_vals, "m/s"),
                ("v", v_vals, "m/s"),
                ("speed", spd_vals, "m/s"),
                ("direction", dir_vals, "deg"),
            ]:
                grp.add_3d_f32_chunked(
                    vname,
                    ("time", "lat", "lon"),
                    (nt_g, g_ny, g_nx),
                    (ct_g, 10, 10),
                    vals,
                    attrs={"units": unit},
                )
            all_objs.update(grp.finalize_objects())

    # 3. OBSERVATION COLLECTIONS (yearly partitions)
    obs_years = sorted({d.year for d in dates})
    # Hourly timestamps across seed_days (capped at current UTC hour for today)
    now_utc = dt.datetime.now(dt.timezone.utc)
    obs_timestamps_by_year: Dict[int, List[dt.datetime]] = {y: [] for y in obs_years}
    for d in dates:
        max_h = now_utc.hour if d == today_utc else 23
        for h in range(max_h + 1):
            obs_timestamps_by_year[d.year].append(dt.datetime(d.year, d.month, d.day, h, 0, 0))

    # --- 3a. MAWS (static maritime weather stations) ---
    maws_stations = [
        ("DEMO_MAWS_01", "ST-001", "Demo Merak Port MAWS", -5.9300, 105.9950),
        ("DEMO_MAWS_02", "ST-002", "Demo Jakarta Bay MAWS", -6.1050, 106.8800),
        ("DEMO_MAWS_03", "ST-003", "Demo Benoa Strait MAWS", -8.7450, 115.2150),
    ]
    all_objs["datalake/obs/collections/maws/.zcollection"] = (
        build_zcollection_json(
            "maws",
            "obs",
            ["dat"],
            [
                {"name": "bmkg_id", "dimensions": ["dat"], "dtype": "<U24"},
                {"name": "station_id", "dimensions": ["dat"], "dtype": "<U24"},
                {"name": "station_name", "dimensions": ["dat"], "dtype": "<U32"},
                {"name": "lat", "dimensions": ["dat"], "dtype": "<f8"},
                {"name": "lon", "dimensions": ["dat"], "dtype": "<f8"},
                {"name": "temperature", "dimensions": ["dat"], "dtype": "<f4", "units": "degC"},
                {"name": "pressure", "dimensions": ["dat"], "dtype": "<f4", "units": "hPa"},
                {"name": "sea_temperature", "dimensions": ["dat"], "dtype": "<f4", "units": "degC"},
                {"name": "wind_force", "dimensions": ["dat"], "dtype": "<f4", "units": "m/s"},
                {"name": "wind_direction", "dimensions": ["dat"], "dtype": "<f4", "units": "deg"},
                {"name": "temperature_QC", "dimensions": ["dat"], "dtype": "<i4"},
                {"name": "pressure_QC", "dimensions": ["dat"], "dtype": "<i4"},
                {"name": "sea_temperature_QC", "dimensions": ["dat"], "dtype": "<i4"},
            ],
        ),
        "application/json",
    )
    for yr, tlist in obs_timestamps_by_year.items():
        if not tlist:
            continue
        grp = ZarrV2GroupBuilder(f"datalake/obs/collections/maws/year={yr}")
        dat_ns, ids, sids, snames, lats, lons = [], [], [], [], [], []
        temps, pres, seatemp, wforce, wdir = [], [], [], [], []
        t_qc, p_qc, st_qc = [], [], []
        for idx_t, t in enumerate(tlist):
            for idx_s, (bid, sid, sname, la, lo) in enumerate(maws_stations):
                dat_ns.append(dt_to_ns(t))
                ids.append(bid)
                sids.append(sid)
                snames.append(sname)
                lats.append(la)
                lons.append(lo)
                ang = (idx_t / 24.0) * 2.0 * math.pi + idx_s
                temps.append(round(28.5 + 2.1 * math.sin(ang), 3))
                pres.append(round(1010.5 + 1.8 * math.cos(ang), 3))
                seatemp.append(round(29.2 + 0.7 * math.sin(ang), 3))
                wforce.append(round(4.5 + 2.0 * abs(math.sin(ang)), 3))
                wdir.append(round((140.0 + 40.0 * math.cos(ang)) % 360.0, 2))
                # Vary QC flags to exercise good/missing/bad status_data logic
                if idx_t % 17 == 0 and idx_s == 2:
                    t_qc.append(4); p_qc.append(1); st_qc.append(1)  # bad data
                elif idx_t % 11 == 0 and idx_s == 1:
                    t_qc.append(1); p_qc.append(9); st_qc.append(1)  # missing data
                else:
                    t_qc.append(1); p_qc.append(1); st_qc.append(1)  # good data
        grp.add_1d_time_ns("dat", "dat", dat_ns)
        grp.add_1d_unicode("bmkg_id", "dat", ids, width=24)
        grp.add_1d_unicode("station_id", "dat", sids, width=24)
        grp.add_1d_unicode("station_name", "dat", snames, width=32)
        grp.add_1d_f64("lat", "dat", lats)
        grp.add_1d_f64("lon", "dat", lons)
        grp.add_1d_f32("temperature", "dat", temps, {"units": "degC"})
        grp.add_1d_f32("pressure", "dat", pres, {"units": "hPa"})
        grp.add_1d_f32("sea_temperature", "dat", seatemp, {"units": "degC"})
        grp.add_1d_f32("wind_force", "dat", wforce, {"units": "m/s"})
        grp.add_1d_f32("wind_direction", "dat", wdir, {"units": "deg"})
        grp.add_1d_i32("temperature_QC", "dat", t_qc)
        grp.add_1d_i32("pressure_QC", "dat", p_qc)
        grp.add_1d_i32("sea_temperature_QC", "dat", st_qc)
        all_objs.update(grp.finalize_objects())

    # --- 3b. VAWS (moving vessel stations) ---
    vaws_vessels = [
        ("DEMO_VAWS_01", "Demo Ferry Sunda I", -5.9200, 105.9400, -0.002, 0.004),
        ("DEMO_VAWS_02", "Demo Vessel Java II", -6.4500, 110.2000, 0.003, 0.005),
    ]
    all_objs["datalake/obs/collections/vaws/.zcollection"] = (
        build_zcollection_json(
            "vaws",
            "obs",
            ["dat"],
            [
                {"name": "bmkg_id", "dimensions": ["dat"], "dtype": "<U24"},
                {"name": "station_name", "dimensions": ["dat"], "dtype": "<U32"},
                {"name": "lat", "dimensions": ["dat"], "dtype": "<f8"},
                {"name": "lon", "dimensions": ["dat"], "dtype": "<f8"},
                {"name": "temperature", "dimensions": ["dat"], "dtype": "<f4"},
                {"name": "pressure", "dimensions": ["dat"], "dtype": "<f4"},
                {"name": "sea_temperature", "dimensions": ["dat"], "dtype": "<f4"},
                {"name": "rws", "dimensions": ["dat"], "dtype": "<f4"},
                {"name": "sog10", "dimensions": ["dat"], "dtype": "<f4"},
                {"name": "temperature_QC", "dimensions": ["dat"], "dtype": "<i4"},
                {"name": "pressure_QC", "dimensions": ["dat"], "dtype": "<i4"},
            ],
        ),
        "application/json",
    )
    for yr, tlist in obs_timestamps_by_year.items():
        if not tlist:
            continue
        grp = ZarrV2GroupBuilder(f"datalake/obs/collections/vaws/year={yr}")
        dat_ns, ids, snames, lats, lons = [], [], [], [], []
        temps, pres, seatemp, rws, sog, t_qc, p_qc = [], [], [], [], [], [], []
        for idx_t, t in enumerate(tlist):
            for idx_v, (bid, sname, la0, lo0, dla, dlo) in enumerate(vaws_vessels):
                dat_ns.append(dt_to_ns(t))
                ids.append(bid)
                snames.append(sname)
                step = (idx_t % 12) - 6
                lats.append(round(la0 + step * dla, 4))
                lons.append(round(lo0 + step * dlo, 4))
                ang = (idx_t / 24.0) * 2.0 * math.pi + idx_v
                temps.append(round(29.0 + 1.5 * math.sin(ang), 3))
                pres.append(round(1009.8 + 1.5 * math.cos(ang), 3))
                seatemp.append(round(29.4 + 0.5 * math.sin(ang), 3))
                rws.append(round(6.2 + 2.5 * abs(math.cos(ang)), 3))
                sog.append(round(11.5 + 1.8 * math.sin(ang), 3))
                t_qc.append(1)
                p_qc.append(1)
        grp.add_1d_time_ns("dat", "dat", dat_ns)
        grp.add_1d_unicode("bmkg_id", "dat", ids, width=24)
        grp.add_1d_unicode("station_name", "dat", snames, width=32)
        grp.add_1d_f64("lat", "dat", lats)
        grp.add_1d_f64("lon", "dat", lons)
        grp.add_1d_f32("temperature", "dat", temps)
        grp.add_1d_f32("pressure", "dat", pres)
        grp.add_1d_f32("sea_temperature", "dat", seatemp)
        grp.add_1d_f32("rws", "dat", rws)
        grp.add_1d_f32("sog10", "dat", sog)
        grp.add_1d_i32("temperature_QC", "dat", t_qc)
        grp.add_1d_i32("pressure_QC", "dat", p_qc)
        all_objs.update(grp.finalize_objects())

    # --- 3c. SVP (drifter buoys) ---
    svp_buoys = [
        ("DEMO_SVP_01", -5.8800, 105.8900),
        ("DEMO_SVP_02", -8.5500, 115.6200),
    ]
    all_objs["datalake/obs/collections/svp/.zcollection"] = (
        build_zcollection_json(
            "svp",
            "obs",
            ["dat"],
            [
                {"name": "bmkg_id", "dimensions": ["dat"], "dtype": "<U24"},
                {"name": "lat", "dimensions": ["dat"], "dtype": "<f8"},
                {"name": "lon", "dimensions": ["dat"], "dtype": "<f8"},
                {"name": "sst", "dimensions": ["dat"], "dtype": "<f4"},
                {"name": "slp", "dimensions": ["dat"], "dtype": "<f4"},
                {"name": "spd", "dimensions": ["dat"], "dtype": "<f4"},
            ],
        ),
        "application/json",
    )
    for yr, tlist in obs_timestamps_by_year.items():
        if not tlist:
            continue
        grp = ZarrV2GroupBuilder(f"datalake/obs/collections/svp/year={yr}")
        dat_ns, ids, lats, lons, sst, slp, spd = [], [], [], [], [], [], []
        for idx_t, t in enumerate(tlist):
            for idx_b, (bid, la0, lo0) in enumerate(svp_buoys):
                dat_ns.append(dt_to_ns(t))
                ids.append(bid)
                lats.append(round(la0 + 0.001 * math.sin(idx_t / 6.0), 4))
                lons.append(round(lo0 + 0.001 * math.cos(idx_t / 6.0), 4))
                sst.append(round(29.3 + 0.6 * math.sin(idx_t / 12.0 + idx_b), 3))
                slp.append(round(1010.2 + 1.2 * math.cos(idx_t / 12.0), 3))
                spd.append(0.0 if (idx_t % 15 == 0) else round(0.45 + 0.25 * abs(math.sin(idx_t / 5.0)), 3))
        grp.add_1d_time_ns("dat", "dat", dat_ns)
        grp.add_1d_unicode("bmkg_id", "dat", ids, width=24)
        grp.add_1d_f64("lat", "dat", lats)
        grp.add_1d_f64("lon", "dat", lons)
        grp.add_1d_f32("sst", "dat", sst)
        grp.add_1d_f32("slp", "dat", slp)
        grp.add_1d_f32("spd", "dat", spd)
        all_objs.update(grp.finalize_objects())

    # --- 3d. ARVOR_I & ARVOR_C (profiling floats using cycle_time) ---
    for arvor_name, stations in [
        ("arvor_i", [("DEMO_ARVOR_I_01", -8.6100, 115.5800)]),
        ("arvor_c", [("DEMO_ARVOR_C_01", -6.1500, 106.7500)]),
    ]:
        all_objs[f"datalake/obs/collections/{arvor_name}/.zcollection"] = (
            build_zcollection_json(
                arvor_name,
                "obs",
                ["cycle_time"],
                [
                    {"name": "bmkg_id", "dimensions": ["cycle_time"], "dtype": "<U24"},
                    {"name": "lat", "dimensions": ["cycle_time"], "dtype": "<f8"},
                    {"name": "lon", "dimensions": ["cycle_time"], "dtype": "<f8"},
                    {"name": "temp", "dimensions": ["cycle_time"], "dtype": "<f4"},
                    {"name": "psal", "dimensions": ["cycle_time"], "dtype": "<f4"},
                    {"name": "pres", "dimensions": ["cycle_time"], "dtype": "<f4"},
                    {"name": "lon_QC", "dimensions": ["cycle_time"], "dtype": "<i4"},
                    {"name": "lat_QC", "dimensions": ["cycle_time"], "dtype": "<i4"},
                ],
            ),
            "application/json",
        )
        for yr, tlist in obs_timestamps_by_year.items():
            if not tlist:
                continue
            grp = ZarrV2GroupBuilder(f"datalake/obs/collections/{arvor_name}/year={yr}")
            cyc_ns, ids, lats, lons, temp, psal, pres, lon_qc, lat_qc = [], [], [], [], [], [], [], [], []
            for idx_t, t in enumerate(tlist[::3]):  # Every 3 hours
                for bid, la0, lo0 in stations:
                    cyc_ns.append(dt_to_ns(t))
                    ids.append(bid)
                    lats.append(round(la0 + 0.002 * math.sin(idx_t / 4.0), 4))
                    lons.append(round(lo0 + 0.002 * math.cos(idx_t / 4.0), 4))
                    # Include an intentional NaN sample to verify strict JSON null serialization
                    temp.append(float("nan") if idx_t == 2 else round(27.8 + 0.9 * math.sin(idx_t / 3.0), 3))
                    psal.append(round(33.8 + 0.4 * math.cos(idx_t / 3.0), 3))
                    pres.append(round(10.0 + 5.0 * (idx_t % 6), 2))
                    lon_qc.append(1)
                    lat_qc.append(1 if idx_t % 9 != 0 else 4)
            grp.add_1d_time_ns("cycle_time", "cycle_time", cyc_ns)
            grp.add_1d_unicode("bmkg_id", "cycle_time", ids, width=24)
            grp.add_1d_f64("lat", "cycle_time", lats)
            grp.add_1d_f64("lon", "cycle_time", lons)
            grp.add_1d_f32("temp", "cycle_time", temp)
            grp.add_1d_f32("psal", "cycle_time", psal)
            grp.add_1d_f32("pres", "cycle_time", pres)
            grp.add_1d_i32("lon_QC", "cycle_time", lon_qc)
            grp.add_1d_i32("lat_QC", "cycle_time", lat_qc)
            all_objs.update(grp.finalize_objects())

    return all_objs


def write_sample_health_csvs(target_dir: str, today_utc: dt.date) -> None:
    os.makedirs(target_dir, exist_ok=True)
    now_str = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d %H:00:00")
    day_str = today_utc.isoformat()
    runtime_str = f"{today_utc.isoformat()} 00:00:00"

    files: Dict[str, Tuple[List[str], List[List[str]]]] = {
        "health_model.csv": (
            ["model", "latest_runtime", "latest_time"],
            [
                ["inacawo_wrf_2d", runtime_str, day_str],
                ["inacawo_wrf_3d", runtime_str, day_str],
                ["inacawo_ocean_2d", runtime_str, day_str],
                ["inacawo_ocean_3d", runtime_str, day_str],
                ["inawaves", runtime_str, day_str],
                ["inaflows", runtime_str, day_str],
            ],
        ),
        "health_maws.csv": (
            ["obs", "bmkg_id", "latest_time"],
            [
                ["maws", "DEMO_MAWS_01", now_str],
                ["maws", "DEMO_MAWS_02", now_str],
                ["maws", "DEMO_MAWS_03", now_str],
            ],
        ),
        "health_vaws.csv": (
            ["obs", "bmkg_id", "latest_time"],
            [
                ["vaws", "DEMO_VAWS_01", now_str],
                ["vaws", "DEMO_VAWS_02", now_str],
            ],
        ),
        "health_svp.csv": (
            ["obs", "bmkg_id", "latest_time"],
            [
                ["svp", "DEMO_SVP_01", now_str],
                ["svp", "DEMO_SVP_02", now_str],
            ],
        ),
        "health_arvor_i.csv": (
            ["obs", "bmkg_id", "latest_time"],
            [["arvor_i", "DEMO_ARVOR_I_01", now_str]],
        ),
        "health_arvor_c.csv": (
            ["obs", "bmkg_id", "latest_time"],
            [["arvor_c", "DEMO_ARVOR_C_01", now_str]],
        ),
        "health_obs.csv": (
            ["obs", "bmkg_id", "latest_time"],
            [
                ["maws", "DEMO_MAWS_01", now_str],
                ["maws", "DEMO_MAWS_02", now_str],
                ["maws", "DEMO_MAWS_03", now_str],
                ["vaws", "DEMO_VAWS_01", now_str],
                ["vaws", "DEMO_VAWS_02", now_str],
                ["svp", "DEMO_SVP_01", now_str],
                ["svp", "DEMO_SVP_02", now_str],
                ["arvor_i", "DEMO_ARVOR_I_01", now_str],
                ["arvor_c", "DEMO_ARVOR_C_01", now_str],
            ],
        ),
        "health_radar_hf.csv": (
            ["radar", "location", "latest_time"],
            [
                ["hf", "bada", now_str],
                ["hf", "sega", now_str],
            ],
        ),
        "health_radar_weather.csv": (
            ["radar", "variable", "location", "latest_time"],
            [
                ["weather", "rain_rate", "Demo_Jakarta", now_str],
                ["weather", "precipitation_amount_24h", "Demo_Jakarta", now_str],
                ["weather", "rain_rate", "Demo_Surabaya", now_str],
                ["weather", "rain_rate", "Demo_Denpasar", now_str],
            ],
        ),
        "health_satellite_hima.csv": (
            ["satellite", "variable", "latest_time"],
            [
                ["himawari", "B01", now_str],
                ["himawari", "B03", now_str],
                ["himawari", "B13", now_str],
                ["himawari", "natural_color", now_str],
                ["himawari", "convection", now_str],
            ],
        ),
    }

    for fn, (headers, rows) in files.items():
        path = os.path.join(target_dir, fn)
        with open(path, "w", encoding="utf-8", newline="") as f:
            writer = csv.writer(f)
            writer.writerow(headers)
            writer.writerows(rows)


def main() -> int:
    parser = argparse.ArgumentParser(description="Seed synthetic Zarr v2 demo data into S3/MinIO.")
    parser.add_argument("--endpoint", default=os.getenv("S3_ENDPOINT", "http://127.0.0.1:19000"))
    parser.add_argument("--bucket", default=os.getenv("S3_BUCKET", "mandala-demo"))
    parser.add_argument("--region", default=os.getenv("S3_REGION", "us-east-1"))
    parser.add_argument("--access-key", default=os.getenv("S3_KEY_API", "minioadmin"))
    parser.add_argument("--secret-key", default=os.getenv("S3_SECRET_API", "minioadmin"))
    parser.add_argument("--days", type=int, default=int(os.getenv("SEED_DAYS", "4")))
    parser.add_argument("--health-dir", default=os.getenv("SAMPLE_HEALTH_DIR", ""))
    parser.add_argument("--health-only", action="store_true", help="Only generate local sample health CSVs")
    args = parser.parse_args()

    today_utc = dt.datetime.now(dt.timezone.utc).date()

    if args.health_dir:
        write_sample_health_csvs(args.health_dir, today_utc)
        print(f"[SEED] Wrote 10 synthetic health_*.csv files to {args.health_dir}")
        if args.health_only:
            return 0

    t0 = time.monotonic()
    print(f"[SEED] Waiting for S3 endpoint {args.endpoint} ...")
    s3 = SimpleS3Client(
        endpoint=args.endpoint,
        bucket=args.bucket,
        access_key=args.access_key,
        secret_key=args.secret_key,
        region=args.region,
    )
    s3.wait_until_ready(max_wait_sec=60)
    s3.ensure_bucket()
    print(f"[SEED] Bucket '{args.bucket}' ready. Generating synthetic Zarr v2 collections ({args.days} days)...")

    objects = build_all_demo_objects(today_utc=today_utc, seed_days=args.days)
    total_bytes = sum(len(data) for data, _ in objects.values())

    def _upload(item: Tuple[str, Tuple[bytes, str]]) -> None:
        key, (data, ctype) = item
        s3.put_object(key, data, content_type=ctype)

    with concurrent.futures.ThreadPoolExecutor(max_workers=16) as pool:
        list(pool.map(_upload, objects.items()))

    elapsed = time.monotonic() - t0
    print(
        f"[SEED] Successfully uploaded {len(objects)} objects "
        f"({total_bytes / (1024 * 1024):.2f} MB) into s3://{args.bucket}/datalake/ in {elapsed:.2f}s"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
