#!/usr/bin/env python3
# @online
"""T029: public GFS snapshot region benchmark (ONLINE, opt-in).

Runs the quickstart's overlapping `box` and `center` regions on the fixed
public snapshot and compares per-lead point counts and means with an
independent Python baseline (numpy) and the quickstart's recorded numbers.
"""

from __future__ import annotations

import math
import os
import subprocess
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
REPO = os.environ.get("DUCKICE_GFS_REPO", "https://dynamical-noaa-gfs.s3.us-west-2.amazonaws.com/noaa-gfs-forecast/v0.2.7.icechunk")
SNAPSHOT = "74SR2FAATS3DC9PB21Q0"
EXT = os.environ.get("DUCKICE_EXTENSION") or str(REPO_ROOT / "build" / "release" / "duckice.duckdb_extension")
CLI = os.environ.get("DUCKDB_BIN", "duckdb")
BOX = [(-0.25, -0.25), (0.25, -0.25), (0.25, 0.25), (-0.25, 0.25)]
CENTER = [(-0.1, -0.1), (0.1, -0.1), (0.1, 0.1), (-0.1, 0.1)]


class Failure(RuntimeError):
    pass


def check(name: str, condition: bool, detail: str = "") -> None:
    print(f"[{'PASS' if condition else 'FAIL'}] {name}" + (f" — {detail}" if detail and not condition else ""), flush=True)
    if not condition:
        raise Failure(name)


def wkt(ring) -> str:
    pts = ",".join(f"{x} {y}" for x, y in ring + [ring[0]])
    return f"POLYGON(({pts}))"


def covered(ring, lon, lat) -> bool:
    xs = [p[0] for p in ring]
    ys = [p[1] for p in ring]
    return min(xs) <= lon <= max(xs) and min(ys) <= lat <= max(ys)


def baseline():
    import icechunk  # type: ignore
    import numpy as np
    import zarr

    repo = icechunk.Repository.open(icechunk.http_storage(REPO))
    session = repo.readonly_session(snapshot_id=SNAPSHOT)
    g = zarr.open_group(store=session.store, mode="r")
    init = g["init_time"][:]
    lead = g["lead_time"][:]
    lat = g["latitude"][:]
    lon = g["longitude"][:]
    i = int(np.where(init == 1735689600)[0][0])
    selected_leads = [k for k, sec in enumerate(lead) if sec <= 4 * 3600]
    selections = {}
    all_lat, all_lon = [], []
    for name, ring in (("box", BOX), ("center", CENTER)):
        la = [k for k, v in enumerate(lat) if covered(ring, 0.0, float(v))]
        lo = [k for k, v in enumerate(lon) if covered(ring, float(v), 0.0)]
        selections[name] = (la, lo)
        all_lat.extend(la)
        all_lon.extend(lo)
    lat_min, lat_max = min(all_lat), max(all_lat)
    lon_min, lon_max = min(all_lon), max(all_lon)
    # One small rectangular Zarr subset avoids re-reading and re-decoding the
    # same compressed GFS chunks for every scalar in the independent baseline.
    block = g["temperature_2m"][i, : max(selected_leads) + 1, lat_min : lat_max + 1, lon_min : lon_max + 1]
    expected = {}
    for name, _ring in (("box", BOX), ("center", CENTER)):
        la, lo = selections[name]
        for k in selected_leads:
            vals = [
                float(block[k, a - lat_min, b - lon_min])
                for a in la
                for b in lo
            ]
            vals = [v for v in vals if not math.isnan(v)]
            expected[(name, int(lead[k]))] = (len(vals), sum(vals) / len(vals) if vals else None)
    return expected


def run_sql(sql: str):
    import csv
    import io

    args = [CLI, "-unsigned", "-no-init", "-batch", "-csv", "-noheader", "-init", "/dev/null", ":memory:"]
    proc = subprocess.run(args, input=sql, capture_output=True, text=True, timeout=900)
    if proc.returncode != 0:
        raise Failure(f"duckdb exited {proc.returncode}: {proc.stderr[-600:]}")
    return list(csv.reader(io.StringIO(proc.stdout, newline="")))


def main() -> int:
    if not Path(EXT).is_file():
        print(f"[FAIL] extension missing at {EXT}", file=sys.stderr)
        return 1
    print("[INFO] baseline via Python icechunk/zarr ...", flush=True)
    expected = baseline()
    sql = (
        "SET autoinstall_known_extensions=false; SET autoload_known_extensions=false; "
        f"LOAD spatial; LOAD '{os.path.abspath(EXT)}'; "
        "SELECT region_id, lead_time_sec, count(*), round(avg(value), 6) FROM read_icechunk_regions("
        f"'{REPO}', snapshot_id := '{SNAPSHOT}', variable := 'temperature_2m', "
        "init_time => TIMESTAMPTZ '2025-01-01 00:00:00+00', lead_hours => 4, region_crs := 'grid_lonlat', regions := ["
        f"struct_pack(id := 'box', wkb := ST_AsWKB(ST_GeomFromText('{wkt(BOX)}'))::BLOB), "
        f"struct_pack(id := 'center', wkb := ST_AsWKB(ST_GeomFromText('{wkt(CENTER)}'))::BLOB)]) "
        "GROUP BY ALL ORDER BY 1, 2;"
    )
    rows = run_sql(sql)
    check("ten (region, lead) groups", len(rows) == 10, str(len(rows)))
    got = {(r[0], int(r[1])): (int(r[2]), float(r[3])) for r in rows}
    mismatches = [(k, got.get(k), v) for k, v in expected.items() if got.get(k) is None or got[k][0] != v[0] or abs(got[k][1] - v[1]) > 1e-6]
    check("counts and means match the numpy baseline for every group", not mismatches, str(mismatches[:3]))
    box_means = [got[("box", h * 3600)][1] for h in range(5)]
    center_means = [got[("center", h * 3600)][1] for h in range(5)]
    check("box counts are 9 and means match the quickstart", all(got[("box", h * 3600)][0] == 9 for h in range(5)) and box_means == [26.861111, 26.75, 26.583333, 26.625, 26.611111], str(box_means))
    check("center counts are 1 and means match the quickstart", all(got[("center", h * 3600)][0] == 1 for h in range(5)) and center_means == [26.875, 26.75, 26.75, 26.625, 26.625], str(center_means))
    print("[RESULT] gfs_regions PASSED")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Failure as exc:
        print(f"[RESULT] gfs_regions FAILED: {exc}")
        sys.exit(1)
