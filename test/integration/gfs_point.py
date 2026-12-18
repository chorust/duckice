#!/usr/bin/env python3
# @online
"""T017: public GFS snapshot point benchmark (ONLINE, opt-in).

Reads the fixed public snapshot `74SR2FAATS3DC9PB21Q0` of the Dynamical
`noaa-gfs-forecast` repository through `read_icechunk` and compares every row
of the 2025-01-01 00 UTC origin run, leads 0..384 h, with an independent
Python Icechunk/Zarr baseline. Also checks the Parquet round trip.
"""

from __future__ import annotations

import json
import math
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
REPO = os.environ.get("DUCKICE_GFS_REPO", "https://dynamical-noaa-gfs.s3.us-west-2.amazonaws.com/noaa-gfs-forecast/v0.2.7.icechunk")
SNAPSHOT = "74SR2FAATS3DC9PB21Q0"
VARIABLE = "temperature_2m"
EXT = os.environ.get("DUCKICE_EXTENSION") or str(REPO_ROOT / "build" / "release" / "duckice.duckdb_extension")
CLI = os.environ.get("DUCKDB_BIN", "duckdb")


class Failure(RuntimeError):
    pass


def check(name: str, condition: bool, detail: str = "") -> None:
    print(f"[{'PASS' if condition else 'FAIL'}] {name}" + (f" — {detail}" if detail and not condition else ""), flush=True)
    if not condition:
        raise Failure(name)


def baseline() -> list[dict]:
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
    la = int(np.where(lat == 0.0)[0][0])
    lo = int(np.where(lon == 0.0)[0][0])
    values = group[VARIABLE][i, :, la, lo]
    import datetime as dt

    init_utc = dt.datetime(2025, 1, 1, tzinfo=dt.timezone.utc)
    rows = []
    for k, v in enumerate(values):
        sec = int(lead[k])
        if 0 <= sec <= 384 * 3600:
            valid = init_utc + dt.timedelta(seconds=sec)
            rows.append(
                {
                    "lead_time_sec": sec,
                    "value": None if math.isnan(float(v)) else float(v),
                    "valid_time": valid.strftime("%Y-%m-%d %H:%M:%S+00"),
                }
            )
    return rows


def run_sql(sql: str, timeout: float = 900.0) -> list[list[str]]:
    import csv
    import io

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
    check("baseline has 209 rows", len(expected) == 209, str(len(expected)))
    mean = sum(r["value"] for r in expected if r["value"] is not None) / len(expected)
    check("baseline mean rounds to 26.96", round(mean, 2) == 26.96, f"{mean:.4f}")

    base = f"SET autoinstall_known_extensions=false; SET autoload_known_extensions=false; SET TimeZone='UTC'; LOAD '{os.path.abspath(EXT)}'; "
    query = (
        f"SELECT lead_time_sec, value, strftime(valid_time, '%Y-%m-%d %H:%M:%S+00'), snapshot_id, latitude, longitude, units "
        f"FROM read_icechunk('{REPO}', snapshot_id := '{SNAPSHOT}', variable := '{VARIABLE}', "
        f"init_time => TIMESTAMPTZ '2025-01-01 00:00:00+00', lead_hours => 384, latitude := 0.0, longitude := 0.0) ORDER BY 1;"
    )
    rows = run_sql(base + query)
    check("read_icechunk returns 209 rows", len(rows) == 209, str(len(rows)))
    mismatches = []
    for got, exp in zip(rows, expected):
        lead, value, valid = int(got[0]), got[1], got[2]
        exp_value = exp["value"]
        value_ok = (value == "NULL" and exp_value is None) or (exp_value is not None and value != "NULL" and abs(float(value) - exp_value) < 1e-6)
        if lead != exp["lead_time_sec"] or not value_ok or valid != exp["valid_time"] or got[3] != SNAPSHOT or float(got[4]) != 0.0 or float(got[5]) != 0.0:
            mismatches.append((got, exp))
    check("every row matches the baseline (lead, value, valid_time, snapshot, coordinates)", not mismatches, str(mismatches[:3]))
    check("units is degree_Celsius", all(r[6] == "degree_Celsius" for r in rows))

    window = run_sql(base + f"SELECT lead_time_sec FROM read_icechunk('{REPO}', snapshot_id := '{SNAPSHOT}', variable := '{VARIABLE}', init_time => TIMESTAMPTZ '2025-01-01 00:00:00+00', min_lead_hours := 120, lead_hours => 124, latitude := 0.0, longitude := 0.0) ORDER BY 1")
    check("120..124 h yields exactly leads 120 and 123", [int(r[0]) // 3600 for r in window] == [120, 123], str(window))

    with tempfile.TemporaryDirectory() as tmp:
        parquet = Path(tmp) / "gfs_point.parquet"
        run_sql(base + f"COPY (SELECT * FROM read_icechunk('{REPO}', snapshot_id := '{SNAPSHOT}', variable := '{VARIABLE}', init_time => TIMESTAMPTZ '2025-01-01 00:00:00+00', lead_hours => 384, latitude := 0.0, longitude := 0.0)) TO '{parquet}' (FORMAT PARQUET)")
        diff = run_sql(base + f"SELECT count(*) FROM ((SELECT * FROM read_icechunk('{REPO}', snapshot_id := '{SNAPSHOT}', variable := '{VARIABLE}', init_time => TIMESTAMPTZ '2025-01-01 00:00:00+00', lead_hours => 384, latitude := 0.0, longitude := 0.0)) EXCEPT ALL (SELECT * FROM read_parquet('{parquet}')))")
        check("Parquet round trip: live minus reloaded difference is empty", diff == [["0"]], str(diff))
        diff2 = run_sql(base + f"SELECT count(*) FROM ((SELECT * FROM read_parquet('{parquet}')) EXCEPT ALL (SELECT * FROM read_icechunk('{REPO}', snapshot_id := '{SNAPSHOT}', variable := '{VARIABLE}', init_time => TIMESTAMPTZ '2025-01-01 00:00:00+00', lead_hours => 384, latitude := 0.0, longitude := 0.0)))")
        check("Parquet round trip: reloaded minus live difference is empty", diff2 == [["0"]], str(diff2))

    print("[RESULT] gfs_point PASSED")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Failure as exc:
        print(f"[RESULT] gfs_point FAILED: {exc}")
        sys.exit(1)
