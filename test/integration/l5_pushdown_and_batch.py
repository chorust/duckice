#!/usr/bin/env python3
"""PR 5 (L5): offline integration tests for projection pushdown, multi-statistic,
and table-driven batch points (`read_icechunk_points`).

Verifies:
- L5a: projection_pushdown skips unprojected variable fetches/decodes for wide
  and single-var scans while still running full `open_data` validation on ALL
  declared variables (`bad_5d`, `absent_var`).
- L5a: `SELECT count(*)` and metadata-only projections perform 0 variable GETs
  across both 4D and 5D statistical layouts (and still validate all variables).
- L5b: `statistics := ['mean', 'p10', 'p90']` and 1-element `['mean']` match
  UNION ALL of single-`statistic` scans across point, wide, points, and regions;
  rejects conflict with `statistic`, NULL/empty/blank/dup/>64/absent labels, and
  reserved `'statistic'` wide variable collision with 0 variable GETs.
- L5c: `read_icechunk_points(source, (SELECT id, latitude, longitude FROM ...), ...)`
  matches literal `points := [...]` exactly (including `variables[]`, `statistics[]`,
  and `match`), rejects empty/wrong-schema/NULL/blank/dup/>4096/>1024B/out-of-range
  and `enable_external_access = false` with 0 network calls, and supports `conn.interrupt()`.
"""

from __future__ import annotations

import os
import shutil
import struct
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "test" / "fixtures"))
from https_server import HttpsServer  # noqa: E402
from multivar_forecast import build_multivar_repository, build_statistic_repository  # noqa: E402

EXT = (
    os.environ.get("DUCKICE_TEST_EXTENSION")
    or os.environ.get("DUCKICE_EXTENSION")
    or str(ROOT / "build/test/duckice.duckdb_extension")
)
CLI = os.environ.get("DUCKDB_BIN", "duckdb")


class Failure(RuntimeError):
    pass


def check(name: str, ok: bool, detail: str = "") -> None:
    print(f"[{'PASS' if ok else 'FAIL'}] {name}" + (f" — {detail}" if detail and not ok else ""), flush=True)
    if not ok:
        raise Failure(name)


def polygon_wkb(ring: list[tuple[float, float]]) -> bytes:
    pts = ring + [ring[0]]
    return (
        struct.pack("<BII", 1, 3, 1)
        + struct.pack("<I", len(pts))
        + b"".join(struct.pack("<dd", x, y) for x, y in pts)
    )


def run_sql(sql: str) -> tuple[list[str], str]:
    full = (
        "SET autoinstall_known_extensions=false; SET autoload_known_extensions=false; "
        f"SET TimeZone='UTC'; LOAD '{os.path.abspath(EXT)}'; {sql}"
    )
    args = [CLI, "-unsigned", "-no-init", "-batch", "-csv", "-noheader", "-init", "/dev/null", ":memory:"]
    proc = subprocess.run(args, input=full, capture_output=True, text=True, env=os.environ.copy(), timeout=120)
    if proc.returncode != 0:
        raise Failure(f"DuckDB failed: {proc.stderr[-800:]}")
    lines = [line.strip() for line in proc.stdout.splitlines() if line.strip()]
    return lines, proc.stderr


def run_expect_error(sql: str) -> str:
    full = (
        "SET autoinstall_known_extensions=false; SET autoload_known_extensions=false; "
        f"SET TimeZone='UTC'; LOAD '{os.path.abspath(EXT)}'; {sql}"
    )
    args = [CLI, "-unsigned", "-no-init", "-batch", "-csv", "-noheader", "-init", "/dev/null", ":memory:"]
    proc = subprocess.run(args, input=full, capture_output=True, text=True, env=os.environ.copy(), timeout=120)
    if proc.returncode == 0:
        raise Failure(f"Expected error but query succeeded: {sql}")
    return proc.stderr


def var_gets(logs, categories: dict[str, str], prefix: str = "var:") -> list[str]:
    return [
        categories[rec.object_name]
        for rec in logs
        if rec.method == "GET" and categories.get(rec.object_name, "").startswith(prefix)
    ]


def verify_4d_pushdown_and_points_table(server: HttpsServer, source: str, snapshot: str, init: str, categories: dict[str, str]) -> None:
    base = f"'{source}', snapshot_id := '{snapshot}', init_time := {init}, lead_hours := 2"
    vars3 = "variables := ['temperature_2m', 'wind_u_10m', 'wind_v_10m']"
    bbox = "bbox := [-180.0, -1.0, 179.5, 1.0]"

    # 1. Wide projection pushdown: selecting 1 of 3 vars fetches only that var.
    server.reset_logs()
    one_var_rows, _ = run_sql(
        f"SELECT lead_time_sec, latitude, longitude, wind_u_10m FROM read_icechunk({base}, {vars3}, {bbox}) "
        "ORDER BY lead_time_sec, latitude, longitude;"
    )
    gets = var_gets(server.logs, categories)
    check("4D wide projection fetches only projected variable",
          bool(gets) and set(gets) == {"var:wind_u_10m"}, f"gets={gets}")

    # Values must match single-variable scan exactly.
    ref_rows, _ = run_sql(
        f"SELECT lead_time_sec, latitude, longitude, value FROM read_icechunk({base}, variable := 'wind_u_10m', {bbox}) "
        "ORDER BY lead_time_sec, latitude, longitude;"
    )
    check("4D projected wide values match single-variable scan", one_var_rows == ref_rows,
          f"len={len(one_var_rows)} vs {len(ref_rows)}")

    # Unprojected invalid/absent variable must still fail pre-fetch with 0 var GETs.
    for bad_var in ("bad_5d", "absent_var"):
        server.reset_logs()
        err = run_expect_error(
            f"SELECT temperature_2m FROM read_icechunk({base}, variables := ['temperature_2m', '{bad_var}'], {bbox});"
        )
        check(f"4D projected wide rejects unprojected {bad_var} with 0 var GETs",
              bad_var in err and not var_gets(server.logs, categories), f"err={err[-300:]} logs={var_gets(server.logs, categories)}")

    # 2. SELECT count(*) and metadata-only projection fetch 0 variable GETs.
    server.reset_logs()
    cnt_single, _ = run_sql(f"SELECT count(*) FROM read_icechunk({base}, variable := 'temperature_2m', {bbox});")
    check("4D single-var SELECT count(*) fetches 0 var GETs",
          int(cnt_single[0]) == len(ref_rows) and not var_gets(server.logs, categories),
          f"cnt={cnt_single} gets={var_gets(server.logs, categories)}")

    server.reset_logs()
    cnt_wide, _ = run_sql(f"SELECT count(*) FROM read_icechunk({base}, {vars3}, {bbox});")
    check("4D wide SELECT count(*) fetches 0 var GETs",
          cnt_wide == cnt_single and not var_gets(server.logs, categories),
          f"cnt={cnt_wide} gets={var_gets(server.logs, categories)}")

    server.reset_logs()
    meta_rows, _ = run_sql(
        f"SELECT valid_time, latitude, longitude FROM read_icechunk({base}, {vars3}, {bbox}) "
        "ORDER BY valid_time, latitude, longitude;"
    )
    check("4D metadata-only projection fetches 0 var GETs",
          len(meta_rows) == int(cnt_single[0]) and not var_gets(server.logs, categories),
          f"len={len(meta_rows)} gets={var_gets(server.logs, categories)}")

    server.reset_logs()
    err = run_expect_error(f"SELECT count(*) FROM read_icechunk({base}, variables := ['temperature_2m', 'bad_5d'], {bbox});")
    check("4D SELECT count(*) still validates bad_5d with 0 var GETs",
          "bad_5d" in err and not var_gets(server.logs, categories), err[-300:])

    # Regions projection pushdown & count(*).
    box = polygon_wkb([(-1.0, -0.5), (1.5, -0.5), (1.5, 0.5), (-1.0, 0.5)])
    reg = f"region_crs := 'grid_lonlat', regions := [struct_pack(id := 'r1', wkb := from_hex('{box.hex()}'))]"
    server.reset_logs()
    reg_cnt, _ = run_sql(f"SELECT count(*) FROM read_icechunk_regions({base}, {vars3}, {reg});")
    check("4D regions SELECT count(*) fetches 0 var GETs",
          int(reg_cnt[0]) > 0 and not var_gets(server.logs, categories),
          f"cnt={reg_cnt} gets={var_gets(server.logs, categories)}")

    server.reset_logs()
    reg_one, _ = run_sql(f"SELECT region_id, wind_v_10m FROM read_icechunk_regions({base}, {vars3}, {reg});")
    reg_gets = var_gets(server.logs, categories)
    check("4D regions wide projection fetches only projected variable",
          len(reg_one) == int(reg_cnt[0]) and set(reg_gets) == {"var:wind_v_10m"}, f"gets={reg_gets}")

    # 3. L5c: read_icechunk_points(source, (SELECT ...), ...)
    setup_stations = (
        "CREATE TEMP TABLE st (id VARCHAR, latitude DOUBLE, longitude DOUBLE); "
        "INSERT INTO st VALUES ('near', 0.1, 0.2), ('seam', 0.5, 179.9), ('west', 2.0, -180.0);"
    )
    literal_pts = (
        "points := ["
        "struct_pack(id := 'near', latitude := 0.1, longitude := 0.2), "
        "struct_pack(id := 'seam', latitude := 0.5, longitude := 179.9), "
        "struct_pack(id := 'west', latitude := 2.0, longitude := -180.0)]"
    )
    tbl_rows, _ = run_sql(
        f"{setup_stations} "
        f"SELECT point_id, lead_time_sec, latitude, longitude, temperature_2m, wind_u_10m "
        f"FROM read_icechunk_points('{source}', (SELECT id, latitude, longitude FROM st), "
        f"snapshot_id := '{snapshot}', init_time := {init}, lead_hours := 2, "
        f"variables := ['temperature_2m', 'wind_u_10m']) "
        f"ORDER BY point_id, lead_time_sec;"
    )
    lit_rows, _ = run_sql(
        f"SELECT point_id, lead_time_sec, latitude, longitude, temperature_2m, wind_u_10m "
        f"FROM read_icechunk({base}, variables := ['temperature_2m', 'wind_u_10m'], {literal_pts}) "
        f"ORDER BY point_id, lead_time_sec;"
    )
    check("read_icechunk_points matches literal points := [...] exactly", tbl_rows == lit_rows,
          f"tbl={tbl_rows[:4]} lit={lit_rows[:4]}")

    # match := 'exact' rejects off-grid row from subquery.
    err = run_expect_error(
        f"{setup_stations} "
        f"SELECT * FROM read_icechunk_points('{source}', (SELECT id, latitude, longitude FROM st WHERE id = 'near'), "
        f"snapshot_id := '{snapshot}', init_time := {init}, lead_hours := 0, "
        f"variable := 'temperature_2m', match := 'exact');"
    )
    check("read_icechunk_points match='exact' rejects off-grid station", "not present" in err.lower(), err[-300:])

    # Offline validation rejects invalid table inputs with 0 network calls.
    bad_cases = [
        ("empty table", "CREATE TEMP TABLE st (id VARCHAR, lat DOUBLE, lon DOUBLE);", "SELECT id, lat, lon FROM st", "between 1 and 4096"),
        ("wrong column count", "CREATE TEMP TABLE st (id VARCHAR, lat DOUBLE);", "SELECT id, lat FROM st", "3 columns"),
        ("wrong column types", "CREATE TEMP TABLE st (id VARCHAR, lat VARCHAR, lon DOUBLE);", "SELECT id, lat, lon FROM st", "varchar, double, double"),
        ("NULL id", "CREATE TEMP TABLE st (id VARCHAR, lat DOUBLE, lon DOUBLE); INSERT INTO st VALUES (NULL, 0.0, 0.0);", "SELECT id, lat, lon FROM st", "must not be null"),
        ("blank id", "CREATE TEMP TABLE st (id VARCHAR, lat DOUBLE, lon DOUBLE); INSERT INTO st VALUES ('   ', 0.0, 0.0);", "SELECT id, lat, lon FROM st", "non-blank"),
        ("duplicate id", "CREATE TEMP TABLE st (id VARCHAR, lat DOUBLE, lon DOUBLE); INSERT INTO st VALUES ('a', 0.0, 0.0), ('a', 1.0, 1.0);", "SELECT id, lat, lon FROM st", "unique"),
        ("too many rows (>4096)", "CREATE TEMP TABLE st AS SELECT i::VARCHAR AS id, 0.0::DOUBLE AS lat, 0.0::DOUBLE AS lon FROM range(4097) t(i);", "SELECT id, lat, lon FROM st", "4096"),
        ("id > 1024 bytes", "CREATE TEMP TABLE st AS SELECT repeat('x', 1025) AS id, 0.0::DOUBLE AS lat, 0.0::DOUBLE AS lon;", "SELECT id, lat, lon FROM st", "1024"),
        ("lat out of range", "CREATE TEMP TABLE st AS SELECT 'a' AS id, 91.0::DOUBLE AS lat, 0.0::DOUBLE AS lon;", "SELECT id, lat, lon FROM st", "[-90, 90]"),
        ("lon out of range", "CREATE TEMP TABLE st AS SELECT 'a' AS id, 0.0::DOUBLE AS lat, 180.0::DOUBLE AS lon;", "SELECT id, lat, lon FROM st", "[-180, 180)"),
    ]
    for label, ddl, subq, needle in bad_cases:
        server.reset_logs()
        err = run_expect_error(
            f"{ddl} SELECT * FROM read_icechunk_points('{source}', ({subq}), "
            f"snapshot_id := '{snapshot}', init_time := {init}, lead_hours := 0, variable := 'temperature_2m');"
        )
        check(f"read_icechunk_points rejects {label} with 0 network calls",
              needle in err.lower() and not server.logs, f"err={err[-300:]} logs={len(server.logs)}")

    # Disabled external access rejects with 0 network calls.
    server.reset_logs()
    err = run_expect_error(
        f"{setup_stations} SET enable_external_access = false; "
        f"SELECT * FROM read_icechunk_points('{source}', (SELECT id, latitude, longitude FROM st), "
        f"snapshot_id := '{snapshot}', init_time := {init}, lead_hours := 0, variable := 'temperature_2m');"
    )
    check("read_icechunk_points enforces enable_external_access = false with 0 network calls",
          "external access" in err.lower() and not server.logs, err[-300:])

    # Mid-stream cancellation on read_icechunk_points.
    import duckdb

    sql = (
        f"SELECT * FROM read_icechunk_points('{source}', "
        f"(SELECT * FROM (VALUES ('a', 0.0::DOUBLE, 0.0::DOUBLE), ('b', 0.1::DOUBLE, 0.1::DOUBLE)) t(id, lat, lon)), "
        f"snapshot_id := '{snapshot}', init_time := {init}, lead_hours := 0, "
        f"variables := ['temperature_2m', 'wind_u_10m']);"
    )
    server.reset_logs()
    run_sql(sql)
    held_path = next(
        (log.path for log in server.logs if log.method == "GET" and categories.get(log.object_name) == "var:temperature_2m"),
        None,
    )
    check("read_icechunk_points issued variable GET for interrupt test", held_path is not None)
    with duckdb.connect(":memory:", config={"allow_unsigned_extensions": "true"}) as conn:
        conn.execute("SET autoinstall_known_extensions=false; SET autoload_known_extensions=false;")
        conn.execute(f"LOAD '{os.path.abspath(EXT)}'")
        server.reset_logs()
        barrier = server.hold_next_request(held_path)
        outcome = []

        def blocked():
            try:
                outcome.append(conn.execute(sql).fetchall())
            except duckdb.Error as error:
                outcome.append(str(error))

        worker = threading.Thread(target=blocked, daemon=True)
        worker.start()
        try:
            entered = barrier.wait_until_entered(5)
            check("read_icechunk_points reached variable barrier", entered, str(outcome))
            t0 = time.monotonic()
            conn.interrupt()
            worker.join(timeout=1.0)
            check("read_icechunk_points cancels within 1s", not worker.is_alive(), f"{time.monotonic() - t0:.3f}s")
            check("read_icechunk_points reports interruption",
                  bool(outcome) and isinstance(outcome[0], str)
                  and any(w in outcome[0].lower() for w in ("interrupt", "cancel")), str(outcome))
        finally:
            barrier.release()
            if worker.is_alive():
                conn.interrupt()
                worker.join(timeout=5)
        check("connection reusable after read_icechunk_points cancel", conn.execute("SELECT 1").fetchone() == (1,))


def verify_5d_statistics_and_pushdown(path: Path, init: str) -> None:
    snapshot, data_keys = build_statistic_repository(path)
    objects = {str(p.relative_to(path)): p.read_bytes() for p in path.rglob("*") if p.is_file()}
    with HttpsServer(objects) as server:
        os.environ["ICECHUNK_TLS_CA_FILE"] = str(server.ca_certificate_path)
        base = f"'{server.base_url}/objects', snapshot_id := '{snapshot}', init_time := {init}, lead_hours := 2"
        pt = "latitude := 0, longitude := -110"
        vars2 = "variables := ['wind_speed_100m', 'temperature_2m']"

        def count_var_gets() -> int:
            return sum(1 for log in server.logs if log.method == "GET" and log.object_name in data_keys)

        # Validation errors (0 variable GETs).
        over64 = "[" + ", ".join(f"'s{i}'" for i in range(65)) + "]"
        for label, extra in (
            ("conflict with statistic", "statistic := 'mean', statistics := ['mean']"),
            ("NULL statistics", "statistics := NULL"),
            ("empty statistics", "statistics := []::VARCHAR[]"),
            ("NULL element", "statistics := ['mean', NULL]"),
            ("blank element", "statistics := ['mean', '  ']"),
            ("duplicate label", "statistics := ['mean', 'mean']"),
            (">64 labels", f"statistics := {over64}"),
            ("missing label", "statistics := ['mean', 'nope']"),
        ):
            server.reset_logs()
            err = run_expect_error(f"SELECT * FROM read_icechunk({base}, variable := 'wind_speed_100m', {pt}, {extra});")
            check(f"statistics rejects {label} with 0 var GETs",
                  count_var_gets() == 0, f"gets={count_var_gets()} err={err[-300:]}")

        server.reset_logs()
        err = run_expect_error(
            f"SELECT * FROM read_icechunk({base}, variables := ['StAtIsTiC'], {pt}, statistics := ['mean']);"
        )
        check("statistics reserves 'statistic' column name offline",
              "statistic" in err.lower() and not server.logs, err[-300:])

        # 5D SELECT count(*) & metadata-only projection (0 var GETs), exact row count = 3 stats * 2 leads = 6.
        server.reset_logs()
        cnt_5d, _ = run_sql(
            f"SELECT count(*) FROM read_icechunk({base}, {vars2}, {pt}, statistics := ['mean', 'p10', 'p90']);"
        )
        check("5D multi-stat SELECT count(*) returns 6 with 0 var GETs",
              cnt_5d == ["6"] and count_var_gets() == 0, f"cnt={cnt_5d} gets={count_var_gets()}")

        server.reset_logs()
        meta_5d, _ = run_sql(
            f"SELECT statistic, lead_time_sec, latitude, longitude FROM read_icechunk({base}, {vars2}, {pt}, "
            "statistics := ['mean', 'p10', 'p90']) ORDER BY statistic, lead_time_sec;"
        )
        check("5D multi-stat metadata-only projection returns exact stat labels with 0 var GETs",
              len(meta_5d) == 6
              and count_var_gets() == 0
              and [r.split(",")[0] for r in meta_5d] == ["mean", "mean", "p10", "p10", "p90", "p90"],
              f"rows={meta_5d} gets={count_var_gets()}")

        # 5D wide projection pushdown fetches only projected variable (3 stats * 2 leads = 6 layer GETs instead of 12).
        server.reset_logs()
        proj_5d, _ = run_sql(
            f"SELECT statistic, lead_time_sec, temperature_2m FROM read_icechunk({base}, {vars2}, {pt}, "
            "statistics := ['mean', 'p10', 'p90']) ORDER BY statistic, lead_time_sec;"
        )
        proj_gets = count_var_gets()
        check("5D projected wide multi-stat fetches half the layers (6 vs 12)",
              proj_gets == 6, f"gets={proj_gets}")

        # Exact parity with UNION ALL of single-statistic scans (1-element and 3-element).
        union_rows, _ = run_sql(
            " UNION ALL ".join(
                f"SELECT statistic, lead_time_sec, temperature_2m FROM read_icechunk({base}, {vars2}, {pt}, statistic := '{s}')"
                for s in ("mean", "p10", "p90")
            )
            + " ORDER BY statistic, lead_time_sec;"
        )
        check("5D statistics := ['mean','p10','p90'] matches UNION ALL", proj_5d == union_rows,
              f"got={proj_5d} want={union_rows}")

        one_stat, _ = run_sql(
            f"SELECT statistic, lead_time_sec, temperature_2m FROM read_icechunk({base}, {vars2}, {pt}, "
            "statistics := ['mean']) ORDER BY statistic, lead_time_sec;"
        )
        one_ref, _ = run_sql(
            f"SELECT statistic, lead_time_sec, temperature_2m FROM read_icechunk({base}, {vars2}, {pt}, "
            "statistic := 'mean') ORDER BY statistic, lead_time_sec;"
        )
        check("5D statistics := ['mean'] matches statistic := 'mean'", one_stat == one_ref,
              f"got={one_stat} want={one_ref}")

        # Regions + multi-statistic parity.
        ring = polygon_wkb([(-1, -0.5), (1, -0.5), (1, 0.5), (-1, 0.5)])
        reg = f"region_crs := 'grid_lonlat', regions := [struct_pack(id := 'greenwich', wkb := from_hex('{ring.hex()}'))]"
        reg_multi, _ = run_sql(
            f"SELECT region_id, statistic, lead_time_sec, longitude, wind_speed_100m, temperature_2m "
            f"FROM read_icechunk_regions({base}, {vars2}, {reg}, statistics := ['p10', 'mean']) "
            "ORDER BY statistic, lead_time_sec, longitude;"
        )
        reg_union, _ = run_sql(
            " UNION ALL ".join(
                f"SELECT region_id, statistic, lead_time_sec, longitude, wind_speed_100m, temperature_2m "
                f"FROM read_icechunk_regions({base}, {vars2}, {reg}, statistic := '{s}')"
                for s in ("p10", "mean")
            )
            + " ORDER BY statistic, lead_time_sec, longitude;"
        )
        check("5D regions multi-statistic matches UNION ALL", reg_multi == reg_union,
              f"got={reg_multi[:4]} want={reg_union[:4]}")

        # read_icechunk_points + multi-statistic + wide parity.
        pts_tbl, _ = run_sql(
            f"SELECT point_id, statistic, lead_time_sec, coalesce(wind_speed_100m::VARCHAR, 'missing'), "
            f"coalesce(temperature_2m::VARCHAR, 'missing') "
            f"FROM read_icechunk_points('{server.base_url}/objects', "
            f"(SELECT * FROM (VALUES ('a', 0.0::DOUBLE, -110.1::DOUBLE), ('b', 0.0::DOUBLE, -0.5::DOUBLE)) t(id, lat, lon)), "
            f"snapshot_id := '{snapshot}', init_time := {init}, lead_hours := 2, {vars2}, "
            f"statistics := ['mean', 'p90']) "
            "ORDER BY point_id, statistic, lead_time_sec;"
        )
        pts_lit, _ = run_sql(
            " UNION ALL ".join(
                f"SELECT point_id, statistic, lead_time_sec, coalesce(wind_speed_100m::VARCHAR, 'missing'), "
                f"coalesce(temperature_2m::VARCHAR, 'missing') "
                f"FROM read_icechunk({base}, {vars2}, statistic := '{s}', "
                "points := [struct_pack(id := 'a', latitude := 0, longitude := -110.1), "
                "struct_pack(id := 'b', latitude := 0, longitude := -0.5)])"
                for s in ("mean", "p90")
            )
            + " ORDER BY point_id, statistic, lead_time_sec;"
        )
        check("5D read_icechunk_points + statistics[] matches literal UNION ALL", pts_tbl == pts_lit,
              f"got={pts_tbl} want={pts_lit}")


def main() -> int:
    if not Path(EXT).is_file():
        raise Failure(f"extension missing: {EXT}")
    temp = Path(os.environ.get("TEST_TMPDIR", tempfile.gettempdir())) / "l5-pushdown-and-batch"
    shutil.rmtree(temp, ignore_errors=True)
    temp.mkdir(parents=True)
    init = "TIMESTAMPTZ '2025-01-01 00:00:00+00'"

    manifest = build_multivar_repository(temp / "fixture")
    repo_dir = temp / "fixture" / manifest["repository"]
    snapshot = manifest["snapshot_id"]
    categories = manifest["object_categories"]
    objects = {str(p.relative_to(repo_dir)): p.read_bytes() for p in repo_dir.rglob("*") if p.is_file()}
    with HttpsServer(objects) as server:
        os.environ["ICECHUNK_TLS_CA_FILE"] = str(server.ca_certificate_path)
        verify_4d_pushdown_and_points_table(server, f"{server.base_url}/objects", snapshot, init, categories)

    verify_5d_statistics_and_pushdown(temp / "statistics", init)
    print("[RESULT] l5_pushdown_and_batch PASSED")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Failure as exc:
        print(f"[RESULT] l5_pushdown_and_batch FAILED: {exc}")
        sys.exit(1)
