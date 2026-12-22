#!/usr/bin/env python3
# @online
"""002-T011: public GFS batch points + multi-variable wide benchmark (ONLINE, opt-in).

Reads fixed snapshot `74SR2FAATS3DC9PB21Q0` with 3 stations (including off-grid
and seam-adjacent coordinates) and 3 variables (`temperature_2m`, `wind_u_10m`,
`wind_v_10m`) in wide mode, comparing every row against an independent Python
Icechunk/Zarr baseline.
"""

from __future__ import annotations

import csv
import datetime as dt
import io
import math
import os
import subprocess
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
REPO = os.environ.get("DUCKICE_GFS_REPO", "https://dynamical-noaa-gfs.s3.us-west-2.amazonaws.com/noaa-gfs-forecast/v0.2.7.icechunk")
SNAPSHOT = "74SR2FAATS3DC9PB21Q0"
VARIABLES = ("temperature_2m", "wind_u_10m", "wind_v_10m")
STATIONS = (
    ("xian", 34.265, 108.954),
    ("origin", 0.0, 0.0),
    ("dateline", 0.05, 179.9),
)
EXT = os.environ.get("DUCKICE_EXTENSION") or str(REPO_ROOT / "build" / "release" / "duckice.duckdb_extension")
CLI = os.environ.get("DUCKDB_BIN", "duckdb")


class Failure(RuntimeError):
    pass


def check(name: str, ok: bool, detail: str = "") -> None:
    print(f"[{'PASS' if ok else 'FAIL'}] {name}" + (f" — {detail}" if detail and not ok else ""), flush=True)
    if not ok:
        raise Failure(name)


def nearest_lat_index(axis, value: float) -> int:
    best_i = 0
    best_d = abs(float(axis[0]) - value)
    for i, coord in enumerate(axis):
        d = abs(float(coord) - value)
        if d < best_d:
            best_i = i
            best_d = d
    return best_i


def nearest_lon_index(axis, value: float) -> int:
    best_i = 0
    def pdist(c: float) -> float:
        d = abs(c - value)
        return min(d, 360.0 - d)
    best_d = pdist(float(axis[0]))
    for i, coord in enumerate(axis):
        d = pdist(float(coord))
        if d < best_d:
            best_i = i
            best_d = d
    return best_i


def baseline() -> list[tuple]:
    import icechunk  # type: ignore
    import numpy as np
    import zarr

    repo = icechunk.Repository.open(icechunk.http_storage(REPO))
    session = repo.readonly_session(snapshot_id=SNAPSHOT)
    group = zarr.open_group(store=session.store, mode="r")
    init = group["init_time"][:]
    lead = group["lead_time"][:]
    lat = group["latitude"][:]
    lon = group["longitude"][:]
    i = int(np.where(init == 1735689600)[0][0])
    lead_idxs = [k for k, sec in enumerate(lead) if 0 <= int(sec) <= 4 * 3600]
    arrays = {name: group[name] for name in VARIABLES}
    init_utc = dt.datetime(2025, 1, 1, tzinfo=dt.timezone.utc)
    rows = []
    for sid, rlat, rlon in STATIONS:
        li = nearest_lat_index(lat, rlat)
        lo = nearest_lon_index(lon, rlon)
        vals_per_var = {name: arrays[name][i, lead_idxs, li, lo] for name in VARIABLES}
        for pos, k in enumerate(lead_idxs):
            sec = int(lead[k])
            valid = (init_utc + dt.timedelta(seconds=sec)).strftime("%Y-%m-%d %H:%M:%S+00")
            var_vals = []
            for name in VARIABLES:
                v = float(vals_per_var[name][pos])
                var_vals.append(None if math.isnan(v) else v)
            rows.append((sid, sec, valid, float(lat[li]), float(lon[lo]), *var_vals))
    rows.sort(key=lambda r: (r[0], r[1]))
    return rows


def run_sql(sql: str, timeout: float = 900.0) -> list[list[str]]:
    args = [CLI, "-unsigned", "-no-init", "-batch", "-csv", "-noheader", "-init", "/dev/null", ":memory:"]
    proc = subprocess.run(args, input=sql, capture_output=True, text=True, timeout=timeout)
    if proc.returncode != 0:
        raise Failure(f"duckdb exited {proc.returncode}: {proc.stderr[-800:]}")
    return list(csv.reader(io.StringIO(proc.stdout, newline="")))


def main() -> int:
    if not Path(EXT).is_file():
        print(f"[FAIL] extension missing at {EXT}", file=sys.stderr)
        return 1
    print("[INFO] baseline via Python icechunk/zarr ...", flush=True)
    expected = baseline()
    check("baseline has 15 rows (3 stations x 5 leads)", len(expected) == 15, str(len(expected)))

    pts_sql = ", ".join(
        f"struct_pack(id := '{sid}', latitude := {rlat}, longitude := {rlon})"
        for sid, rlat, rlon in STATIONS
    )
    vars_sql = ", ".join(f"'{v}'" for v in VARIABLES)
    sql = (
        f"SET autoinstall_known_extensions=false; SET autoload_known_extensions=false; "
        f"SET TimeZone='UTC'; LOAD '{os.path.abspath(EXT)}'; "
        f"SELECT point_id, lead_time_sec, strftime(valid_time, '%Y-%m-%d %H:%M:%S+00'), "
        f"latitude, longitude, temperature_2m, wind_u_10m, wind_v_10m "
        f"FROM read_icechunk('{REPO}', snapshot_id := '{SNAPSHOT}', variables := [{vars_sql}], "
        f"init_time := TIMESTAMPTZ '2025-01-01 00:00:00+00', lead_hours := 4, points := [{pts_sql}]) "
        f"ORDER BY point_id, lead_time_sec;"
    )
    rows = run_sql(sql)
    check("query returned 15 rows", len(rows) == 15, str(len(rows)))
    mismatches = []
    for got, exp in zip(rows, expected):
        if got[0] != exp[0] or int(got[1]) != exp[1] or got[2] != exp[2] or float(got[3]) != exp[3] or float(got[4]) != exp[4]:
            mismatches.append((got, exp))
            continue
        for c in range(5, 8):
            ev = exp[c]
            gv = got[c]
            ok = (gv == "NULL" and ev is None) or (ev is not None and gv != "NULL" and abs(float(gv) - ev) < 1e-6)
            if not ok:
                mismatches.append((got, exp))
                break
    check("all 15 wide batch-point rows match Python baseline", not mismatches, str(mismatches[:3]))
    print("[RESULT] gfs_batch_multivar PASSED")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Failure as exc:
        print(f"[RESULT] gfs_batch_multivar FAILED: {exc}")
        sys.exit(1)
