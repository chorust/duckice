#!/usr/bin/env python3
"""002-T010: offline integration tests for batch points and multi-variable wide reads.

Verifies:
- Nearest-neighbor matching across the periodic longitude seam and exact tie-breaking.
- Exact matching rejection on off-grid stations.
- Multi-variable wide table outputs across point, bbox, batch points, and regions.
- Independent missing values (NaN and finite _FillValue = -9999.0).
- Heterogeneous chunk shapes (pressure_msl) aligned identically with single-variable joins.
- Zero repeated coordinate requests for multi-variable scans vs single-variable scans.
- Shared variable chunk bytes and decode counts when stations hit the same cell or chunk.
- Distant stations fetch separate variable chunks.
- 5-D layout error and empty-lead shortcut validate every variable with zero variable chunk requests.
"""

from __future__ import annotations

import csv
import math
import os
import re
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
from multivar_forecast import build_budget_repository, build_multivar_repository, build_statistic_repository  # noqa: E402

EXT = os.environ.get("DUCKICE_TEST_EXTENSION") or os.environ.get("DUCKICE_EXTENSION") or str(ROOT / "build/test/duckice.duckdb_extension")
CLI = os.environ.get("DUCKDB_BIN", "duckdb")


class Failure(RuntimeError):
    pass


def check(name: str, ok: bool, detail: str = "") -> None:
    print(f"[{'PASS' if ok else 'FAIL'}] {name}" + (f" — {detail}" if detail and not ok else ""), flush=True)
    if not ok:
        raise Failure(name)


def polygon_wkb(ring: list[tuple[float, float]]) -> bytes:
    pts = ring + [ring[0]]
    return struct.pack("<BII", 1, 3, 1) + struct.pack("<I", len(pts)) + b"".join(
        struct.pack("<dd", x, y) for x, y in pts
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


def parse_stats(stderr: str) -> dict[str, int]:
    match = re.search(
        r"DUCKICE_TEST_STATS decoded_chunks=(\d+) decoded_elements=(\d+) peak_buffer_bytes=(\d+) dispatched_requests=(\d+)",
        stderr,
    )
    if not match:
        raise Failure(f"Missing DUCKICE_TEST_STATS in stderr: {stderr[-400:]}")
    return dict(zip(("decoded_chunks", "decoded_elements", "peak_buffer_bytes", "dispatched_requests"), map(int, match.groups())))


def category_stats(logs, categories: dict[str, str]) -> tuple[dict[str, int], dict[str, int]]:
    req_counts: dict[str, int] = {}
    byte_counts: dict[str, int] = {}
    for rec in logs:
        cat = categories.get(rec.object_name)
        if not cat or rec.object_bytes_written == 0:
            continue
        req_counts[cat] = req_counts.get(cat, 0) + 1
        byte_counts[cat] = byte_counts.get(cat, 0) + rec.object_bytes_written
    return req_counts, byte_counts


def verify_wide_modes(server, repo_dir, snapshot, init, categories):
    import icechunk
    import zarr

    repo = icechunk.Repository.open(icechunk.local_filesystem_storage(str(repo_dir)))
    session = repo.readonly_session(snapshot_id=snapshot)
    group = zarr.open_group(store=session.store, mode="r")
    names = ("wind_v_10m", "temperature_2m", "wind_u_10m")
    leads, lats, lons = (group[name][:] for name in ("lead_time", "latitude", "longitude"))
    values = [group[name][0, :, :, :] for name in names]
    missing = [group[name].fill_value for name in names]
    lead_end = 2 * 3600
    base = f"'{server.base_url}/objects', snapshot_id := '{snapshot}', init_time := {init}, lead_hours := 2"

    bounds = (-0.5, -0.5, 1.5, 1.5)
    west, south, east, north = bounds
    box = polygon_wkb([(west, south), (east, south), (east, north), (west, north)])
    stations = [("near", 0.1, 0.2), ("seam", 0.5, 179.9)]
    points_sql = ", ".join(f"struct_pack(id := '{sid}', latitude := {lat}, longitude := {lon})"
                           for sid, lat, lon in stations)

    cell = [("point", int(list(lats).index(0.0)), int(list(lons).index(0.0)))]
    cells = [("bbox", lat_i, lon_i) for lat_i, lat in enumerate(lats) for lon_i, lon in enumerate(lons)
             if south <= lat <= north and west <= lon <= east]
    station_cells = []
    for sid, lat, lon in stations:
        lat_i = min(range(len(lats)), key=lambda i: abs(float(lats[i]) - lat))
        distances = [abs(float(src_lon) - lon) for src_lon in lons]
        lon_i = min(range(len(lons)), key=lambda i: min(distances[i], 360 - distances[i]))
        station_cells.append((sid, lat_i, lon_i))
    modes = (
        ("read_icechunk", "latitude := 0.0, longitude := 0.0", "'point'", cell),
        ("read_icechunk", f"bbox := {list(bounds)}", "'bbox'", cells),
        ("read_icechunk", f"points := [{points_sql}]", "point_id", station_cells),
        ("read_icechunk_regions", f"region_crs := 'grid_lonlat', regions := [struct_pack(id := 'r1', wkb := from_hex('{box.hex()}'))]",
         "region_id", [("r1", lat_i, lon_i) for _, lat_i, lon_i in cells]),
    )
    for function, spatial, label, selected in modes:
        mode = spatial.split(":=", 1)[0].strip()
        scan = f"{function}({base}, variables := {list(names)}, {spatial})"
        server.reset_logs()
        schema, _ = run_sql(f"DESCRIBE SELECT * FROM {scan};")
        check(f"{mode} DESCRIBE sends zero requests", not server.logs)
        columns = [tuple(col[:2]) for col in csv.reader(schema)]
        meta = {
            "point_id": [("point_id", "VARCHAR"), ("requested_latitude", "DOUBLE"), ("requested_longitude", "DOUBLE")],
            "region_id": [("region_id", "VARCHAR")],
        }.get(label, [])
        check(f"{mode} wide schema order", columns == [
            ("repo_uri", "VARCHAR"), ("snapshot_id", "VARCHAR"), ("init_time", "TIMESTAMP WITH TIME ZONE"),
            ("lead_time_sec", "BIGINT"), ("valid_time", "TIMESTAMP WITH TIME ZONE"), ("latitude", "DOUBLE"),
            ("longitude", "DOUBLE"), *meta, *((name, "FLOAT") for name in names),
        ], str(columns))

        server.reset_logs()
        run_sql(f"SELECT count(*) FROM {function}({base}, variable := '{names[0]}', {spatial});")
        single, _ = category_stats(server.logs, categories)
        server.reset_logs()
        output, _ = run_sql(
            f"SELECT {label} AS entity, lead_time_sec, latitude, longitude, {', '.join(names)} FROM {scan} "
            "ORDER BY entity, lead_time_sec, latitude, longitude;"
        )
        actual = [
            (row[0], int(row[1]), float(row[2]), float(row[3]),
             *(None if value in ("", "NULL") else float(value) for value in row[4:]))
            for row in csv.reader(output)
        ]
        expected = []
        for entity, lat_i, lon_i in selected:
            for lead_i, sec in enumerate(leads):
                if sec > lead_end:
                    break
                samples = [float(column[lead_i, lat_i, lon_i]) for column in values]
                expected.append((entity, int(sec), float(lats[lat_i]), float(lons[lon_i]),
                                 *(None if math.isnan(v) or v == fill else v for v, fill in zip(samples, missing))))
        expected.sort(key=lambda row: row[:4])
        check(f"{mode} wide values match Python Zarr", actual == expected, f"got={actual} want={expected}")
        wide, _ = category_stats(server.logs, categories)
        check(f"{mode} wide scans reuse all coordinate requests",
              wide.get("coordinate_chunk", 0) == single.get("coordinate_chunk", 0) > 0,
              f"wide={wide} single={single}")


def verify_budget(path, init):
    snapshot, variables, data_chunks = build_budget_repository(path)
    check("budget fixture contains physical variable chunks", bool(data_chunks))
    objects = {str(p.relative_to(path)): p.read_bytes() for p in path.rglob("*") if p.is_file()}
    with HttpsServer(objects) as server:
        os.environ["ICECHUNK_TLS_CA_FILE"] = str(server.ca_certificate_path)
        common = f"'{server.base_url}/objects', snapshot_id := '{snapshot}', init_time := {init}"
        # 4096 stations x 512 leads x 64 FLOATs exceeds 128 MiB on values alone.
        points = "list_transform(range(4096), lambda i: struct_pack(id := i::VARCHAR, latitude := 0.0, longitude := 0.0))"
        for label, projection, selection, message in (
            ("combined task budget", ", ".join(f"count({v})" for v in variables[:9]), f"variables := {variables[:9]}, lead_hours := 15, bbox := [-64, -64, 63, 63]", "budget"),
            ("wide result budget", ", ".join(f"count({v})" for v in variables), f"variables := {variables}, lead_hours := 511, points := {points}", "would require"),
        ):
            server.reset_logs()
            err = run_expect_error(f"SELECT {projection} FROM read_icechunk({common}, {selection});")
            check(f"{label} returns resource", "Out of Range" in err and message in err.lower(), err)
            check(f"{label} sends zero variable GETs",
                  not any(log.method == "GET" and log.object_name in data_chunks for log in server.logs))
        server.reset_logs()
        empty, _ = run_sql(f"SELECT count(*) FROM read_icechunk({common}, variables := {variables[:9]}, "
                           "min_lead_hours := 512, lead_hours := 513, bbox := [-64, -64, 63, 63]);")
        check("empty time range returns zero rows", empty == ["0"], str(empty))
        check("empty time range sends zero variable GETs",
              not any(log.method == "GET" and log.object_name in data_chunks for log in server.logs))


def verify_cancellation(server, source, snapshot, init, categories):
    import duckdb

    # Establish the first matching chunk from a successful query on a separate connection.
    sql = (
        f"SELECT * FROM read_icechunk('{source}', snapshot_id := '{snapshot}', init_time := {init}, lead_hours := 0, "
        "variables := ['temperature_2m', 'wind_u_10m'], "
        "points := [struct_pack(id := 'a', latitude := 0.0, longitude := 0.0), "
        "struct_pack(id := 'b', latitude := 0.1, longitude := 0.1)]);"
    )
    server.reset_logs()
    run_sql(sql)
    path = next((log.path for log in server.logs if log.method == "GET"
                 and categories.get(log.object_name) == "var:temperature_2m"), None)
    check("wide batch points issue a variable request", path is not None)
    with duckdb.connect(":memory:", config={"allow_unsigned_extensions": "true"}) as conn:
        conn.execute("SET autoinstall_known_extensions=false; SET autoload_known_extensions=false;")
        conn.execute(f"LOAD '{os.path.abspath(EXT)}'")
        server.reset_logs()
        barrier = server.hold_next_request(path)
        outcome = []

        def blocked_read():
            try:
                outcome.append(conn.execute(sql).fetchall())
            except duckdb.Error as error:
                outcome.append(str(error))

        worker = threading.Thread(target=blocked_read, daemon=True)
        worker.start()
        try:
            entered = barrier.wait_until_entered(5)
            check("wide batch points reach the variable-request barrier", entered,
                  f"expected path={path}, observed={[log.path for log in server.logs]}, outcome={outcome}")
            start = time.monotonic()
            conn.interrupt()
            worker.join(timeout=1)
            check("wide batch read cancels within one second", not worker.is_alive(), f"{time.monotonic() - start:.3f}s")
            check("wide batch read returns interruption", bool(outcome) and isinstance(outcome[0], str)
                  and any(word in outcome[0].lower() for word in ("interrupt", "cancel")), str(outcome))
        finally:
            barrier.release()
            if worker.is_alive():
                conn.interrupt()
                worker.join(timeout=5)
        check("same connection is reusable after wide batch cancellation", conn.execute("SELECT 1").fetchone() == (1,))


def verify_statistics(path: Path, init: str) -> None:
    snapshot, data_keys = build_statistic_repository(path)
    objects = {str(p.relative_to(path)): p.read_bytes() for p in path.rglob("*") if p.is_file()}
    with HttpsServer(objects) as server:
        os.environ["ICECHUNK_TLS_CA_FILE"] = str(server.ca_certificate_path)
        base = f"'{server.base_url}/objects', snapshot_id := '{snapshot}', init_time := {init}"
        wind = f"{base}, variable := 'wind_speed_100m', lead_hours := 1"
        point = "latitude := 0, longitude := -110"
        for selector in ("NULL", "' '"):
            err = run_expect_error(f"SELECT * FROM read_icechunk({wind}, {point}, statistic := {selector});")
            check(f"invalid statistic {selector} rejected offline", "statistic" in err.lower() and not server.logs, err)
        err = run_expect_error(f"SELECT * FROM read_icechunk({base}, variables := ['StAtIsTiC'], "
                               f"lead_hours := 1, {point}, statistic := 'mean');")
        check("statistic column collision rejected offline", "statistic" in err.lower() and not server.logs, err)
        for suffix in ("", ", statistic := 'absent'"):
            err = run_expect_error(f"SELECT * FROM read_icechunk({wind}, {point}{suffix});")
            check("requires a matching statistic before variable reads", "statistic" in err.lower()
                  and not any(log.object_name in data_keys for log in server.logs), err)
        rows, _ = run_sql(f"PREPARE w AS SELECT statistic, longitude, lead_time_sec, value, units FROM "
                          f"read_icechunk({wind}, {point}, statistic := 'mean'); EXECUTE w;")
        check("statistic resolved by label and source column", rows == ["mean,-110.0,3600,46.0,m s-1"], str(rows))
        rows, stderr = run_sql(
            "SELECT point_id, statistic, lead_time_sec, coalesce(wind_speed_100m::VARCHAR, 'missing'), "
            "coalesce(temperature_2m::VARCHAR, 'missing') FROM read_icechunk("
            f"{base}, variables := ['wind_speed_100m', 'temperature_2m'], statistic := 'p90', lead_hours := 2, "
            "points := [struct_pack(id := 'a', latitude := 0, longitude := -110.1), "
            "struct_pack(id := 'b', latitude := 0, longitude := -0.5)]) ORDER BY point_id, lead_time_sec;"
        )
        check("wide statistics share layers, apply scale_offset, preserve missing and break ties by source index",
              rows == ["a,p90,3600,10.0,10.0", "a,p90,7200,missing,missing", "b,p90,3600,6.0,6.0", "b,p90,7200,24.0,24.0"]
              and parse_stats(stderr)["decoded_chunks"] == 4
              and re.search(r"fetch_bytes=(\d+) fetch_us=(\d+) decode_us=(\d+)", stderr) is not None,
              f"rows={rows} stderr={stderr[-300:]}")
        for bad_timeout in ("NULL", "0", "86401"):
            err = run_expect_error(
                f"SELECT * FROM read_icechunk({wind}, {point}, statistic := 'mean', "
                f"execution_timeout_sec := {bad_timeout});"
            )
            check(f"invalid execution_timeout_sec {bad_timeout} rejected offline",
                  "execution_timeout_sec" in err.lower(), err)
        server.reset_logs()
        rows, _ = run_sql(
            f"SELECT value FROM read_icechunk({wind}, {point}, statistic := 'mean', "
            "execution_timeout_sec := 600);"
        )
        check("explicit execution_timeout_sec succeeds", rows == ["46.0"], str(rows))
        path = next((log.path for log in server.logs if log.method == "GET" and log.object_name in data_keys), None)
        check("statistical read reached a variable layer", path is not None)
        barrier = server.hold_next_request(path)
        started = time.monotonic()
        try:
            err = run_expect_error(
                f"SELECT value FROM read_icechunk({wind}, {point}, statistic := 'mean', "
                "execution_timeout_sec := 1);"
            )
            check("configured deadline interrupts a blocked statistical layer",
                  barrier.wait_until_entered(0) and time.monotonic() - started < 4
                  and "execution deadline elapsed" in err.lower(), err)
        finally:
            barrier.release()
        ring = polygon_wkb([(-1, -0.5), (1, -0.5), (1, 0.5), (-1, 0.5)])
        for fn, area in (
            ("read_icechunk", "bbox := [-1, 0, 1, 0]"),
            ("read_icechunk_regions", "region_crs := 'grid_lonlat', regions := "
             f"[struct_pack(id := 'greenwich', wkb := from_hex('{ring.hex()}'))]"),
        ):
            rows, _ = run_sql(f"SELECT statistic, longitude, value FROM {fn}({wind}, statistic := 'p10', {area}) "
                              "ORDER BY longitude;")
            check(f"{fn} selects both sides of Greenwich once", rows == [
                "p10,-1.0,83.0", "p10,0.0,78.0", "p10,1.0,79.0"], str(rows))


def verify_statistics_48_lead_streaming(path: Path, init: str) -> None:
    """Verify early-LIMIT and mid-stream interrupt SLAs across 48 statistical leads."""
    snapshot, data_keys = build_statistic_repository(path, case="stream_48")
    objects = {str(p.relative_to(path)): p.read_bytes() for p in path.rglob("*") if p.is_file()}
    with HttpsServer(objects) as server:
        os.environ["ICECHUNK_TLS_CA_FILE"] = str(server.ca_certificate_path)
        import duckdb  # type: ignore

        sql = (
            "SELECT lead_time_sec, value FROM read_icechunk("
            f"'{server.base_url}/objects', snapshot_id := '{snapshot}', "
            f"variable := 'wind_speed_100m', statistic := 'mean', init_time := {init}, "
            "lead_hours := 48, latitude := 0, longitude := -110)"
        )
        conn = duckdb.connect(":memory:", config={"allow_unsigned_extensions": "true"})
        conn.execute("SET autoinstall_known_extensions=false; SET autoload_known_extensions=false;")
        conn.execute(f"LOAD '{os.path.abspath(EXT)}'")

        # 1. Early LIMIT 1 returns first lead cleanly and leaves connection healthy.
        t0 = time.monotonic()
        first = conn.execute(f"{sql} LIMIT 1").fetchall()
        check("48-lead early LIMIT 1 returns lead 3600s promptly",
              len(first) == 1 and first[0][0] == 3600 and time.monotonic() - t0 < 5.0,
              str(first))
        check("connection reusable after 48-lead early LIMIT 1",
              conn.execute("SELECT 1").fetchone() == (1,))

        # 2. Interrupt mid-stream on a held statistical layer GET.
        sample_path = next(
            (log.path for log in server.logs if log.method == "GET" and log.object_name in data_keys),
            None,
        )
        check("48-lead query contacted a variable layer", sample_path is not None)
        server.reset_logs()
        barrier = server.hold_next_request(sample_path)
        outcome = []

        def blocked_read():
            try:
                outcome.append(conn.execute(sql).fetchall())
            except duckdb.Error as error:
                outcome.append(str(error))

        worker = threading.Thread(target=blocked_read, daemon=True)
        worker.start()
        try:
            entered = barrier.wait_until_entered(5)
            check("48-lead stream reached the cancellation barrier", entered,
                  f"expected={sample_path} outcome={outcome}")
            start = time.monotonic()
            conn.interrupt()
            worker.join(timeout=1.0)
            elapsed = time.monotonic() - start
            check("48-lead stream cancels within 1s", not worker.is_alive() and elapsed <= 1.0,
                  f"elapsed={elapsed:.3f}s")
            check("48-lead cancelled stream reports interruption",
                  bool(outcome) and isinstance(outcome[0], str)
                  and any(word in outcome[0].lower() for word in ("interrupt", "cancel")),
                  str(outcome))
            count_at_cancel = len(server.logs)
            time.sleep(0.2)
            check("no queued requests start after 48-lead cancel",
                  len(server.logs) == count_at_cancel,
                  f"before={count_at_cancel} after={len(server.logs)}")
        finally:
            barrier.release()
            if worker.is_alive():
                conn.interrupt()
                worker.join(timeout=5)
        check("connection reusable after 48-lead cancel",
              conn.execute("SELECT 1").fetchone() == (1,))


def verify_statistic_edge_cases(path: Path, init: str) -> None:
    for case in ("missing_statistic", "oversized_layer", "descending"):
        repo = path / case
        snapshot, data_keys = build_statistic_repository(repo, case=case)
        objects = {str(p.relative_to(repo)): p.read_bytes() for p in repo.rglob("*") if p.is_file()}
        with HttpsServer(objects) as server:
            os.environ["ICECHUNK_TLS_CA_FILE"] = str(server.ca_certificate_path)
            base = f"'{server.base_url}/objects', snapshot_id := '{snapshot}', init_time := {init}, statistic := 'mean'"
            point = "latitude := 0, longitude := -110"
            if case == "missing_statistic":
                err = run_expect_error(f"SELECT * FROM read_icechunk({base}, variable := 'wind_speed_100m', lead_hours := 1, {point});")
                check("missing statistic coordinate rejects fill before variable reads",
                      "missing coordinate chunk" in err and not any(log.object_name in data_keys for log in server.logs), err)
            elif case == "oversized_layer":
                variables = "variables := ['wind_speed_100m', 'temperature_2m']"
                err = run_expect_error(f"SELECT * FROM read_icechunk({base}, {variables}, lead_hours := 2, {point});")
                check("oversized later layer prevents all variable requests",
                      "Out of Range" in err and "oversized compressed layer" in err
                      and not any(log.object_name in data_keys for log in server.logs), err)
            else:
                wind = f"{base}, variable := 'wind_speed_100m', lead_hours := 1"
                exact, _ = run_sql(f"SELECT longitude, value FROM read_icechunk({wind}, {point});")
                nearest, _ = run_sql(f"SELECT longitude, value FROM read_icechunk({wind}, latitude := 0, longitude := -0.5, match := 'nearest');")
                bbox, _ = run_sql(f"SELECT longitude, value FROM read_icechunk({wind}, bbox := [-1, 0, 1, 0]) ORDER BY longitude;")
                check("descending x preserves original indexes for exact, nearest and bbox queries",
                      exact == ["-110.0,46.0"] and nearest == ["-1.0,47.0"]
                      and bbox == ["-1.0,47.0", "0.0,42.0", "1.0,43.0"], str((exact, nearest, bbox)))


def main() -> int:
    if not Path(EXT).is_file():
        raise Failure(f"extension missing: {EXT}")
    temp = Path(os.environ.get("TEST_TMPDIR", tempfile.gettempdir())) / "batch-multivar"
    shutil.rmtree(temp, ignore_errors=True)
    temp.mkdir(parents=True)
    manifest = build_multivar_repository(temp / "fixture")
    repo_dir = temp / "fixture" / manifest["repository"]
    snapshot = manifest["snapshot_id"]
    categories = manifest["object_categories"]
    objects = {str(p.relative_to(repo_dir)): p.read_bytes() for p in repo_dir.rglob("*") if p.is_file()}

    with HttpsServer(objects) as server:
        os.environ["ICECHUNK_TLS_CA_FILE"] = str(server.ca_certificate_path)
        source = f"{server.base_url}/objects"
        init = "TIMESTAMPTZ '2025-01-01 00:00:00+00'"

        # 1. Nearest seam wrap + exact tie break (179.9 -> -180.0, 179.75 -> -180.0)
        #    Lat 0.5 is equidistant between 1.0 (idx 1) and 0.0 (idx 2): picks idx 1 (1.0).
        server.reset_logs()
        rows, _ = run_sql(
            f"SELECT point_id, requested_latitude, requested_longitude, latitude, longitude, value "
            f"FROM read_icechunk('{source}', snapshot_id := '{snapshot}', variable := 'temperature_2m', "
            f"init_time := {init}, lead_hours := 0, "
            f"points := ["
            f"struct_pack(id := 'seam', latitude := 0.5, longitude := 179.9), "
            f"struct_pack(id := 'tie', latitude := 0.5, longitude := 179.75)"
            f"]) ORDER BY point_id;"
        )
        check("nearest seam and tie return 2 rows", len(rows) == 2, str(rows))
        seam, tie = [r.split(",") for r in rows]
        check("seam wraps 179.9 to -180.0 and lat 0.5 ties to 1.0",
              seam[0] == "seam" and float(seam[2]) == 179.9 and float(seam[3]) == 1.0 and float(seam[4]) == -180.0,
              str(seam))
        check("tie at 179.75 picks smaller index -180.0",
              tie[0] == "tie" and float(tie[3]) == 1.0 and float(tie[4]) == -180.0,
              str(tie))

        # 2. Exact match rejects off-grid station
        err = run_expect_error(
            f"SELECT * FROM read_icechunk('{source}', snapshot_id := '{snapshot}', variable := 'temperature_2m', "
            f"init_time := {init}, lead_hours := 0, match := 'exact', "
            f"points := [struct_pack(id := 'off', latitude := 0.1, longitude := 0.0)]);"
        )
        check("match='exact' rejects off-grid point", "not present" in err.lower(), err[-300:])

        # 3. Single-point match='nearest' works explicitly
        rows, _ = run_sql(
            f"SELECT latitude, longitude FROM read_icechunk('{source}', snapshot_id := '{snapshot}', "
            f"variable := 'temperature_2m', init_time := {init}, lead_hours := 0, "
            f"latitude := 0.1, longitude := 179.9, match := 'nearest');"
        )
        check("single-point match='nearest' resolves to (0.0, -180.0)", rows == ["0.0,-180.0"], str(rows))

        # 4. Chunk & byte reuse for batch stations vs single station (project value so L5a fetches chunks).
        server.reset_logs()
        rows_1, stderr_1 = run_sql(
            f"SELECT count(value) FROM read_icechunk('{source}', snapshot_id := '{snapshot}', variable := 'temperature_2m', "
            f"init_time := {init}, lead_hours := 1, "
            f"points := [struct_pack(id := 'a', latitude := 0.1, longitude := -179.9)]);"
        )
        stats_1 = parse_stats(stderr_1)
        _, bytes_1 = category_stats(server.logs, categories)

        server.reset_logs()
        rows_2, stderr_2 = run_sql(
            f"SELECT count(value) FROM read_icechunk('{source}', snapshot_id := '{snapshot}', variable := 'temperature_2m', "
            f"init_time := {init}, lead_hours := 1, "
            f"points := ["
            f"struct_pack(id := 'a', latitude := 0.1, longitude := -179.9), "
            f"struct_pack(id := 'b', latitude := 0.2, longitude := -179.8)"
            f"]);"
        )
        stats_2 = parse_stats(stderr_2)
        _, bytes_2 = category_stats(server.logs, categories)
        check("two stations on same grid cell double rows",
              int(rows_2[0]) == 2 * int(rows_1[0]), f"{rows_1} vs {rows_2}")
        check("two stations on same grid cell reuse exact same decoded chunks and variable bytes",
              stats_2["decoded_chunks"] == stats_1["decoded_chunks"]
              and bytes_2.get("var:temperature_2m", 0) == bytes_1.get("var:temperature_2m", 0) > 0,
              f"1={stats_1},{bytes_1} vs 2={stats_2},{bytes_2}")

        # Same chunk, different grid cell: (-180.0, 0.0) and (-179.0, 1.0) are both in chunk [0,0,0,0]
        server.reset_logs()
        rows_same_chunk, stderr_sc = run_sql(
            f"SELECT count(value) FROM read_icechunk('{source}', snapshot_id := '{snapshot}', variable := 'temperature_2m', "
            f"init_time := {init}, lead_hours := 1, "
            f"points := ["
            f"struct_pack(id := 'a', latitude := 0.0, longitude := -180.0), "
            f"struct_pack(id := 'b', latitude := 1.0, longitude := -179.0)"
            f"]);"
        )
        stats_sc = parse_stats(stderr_sc)
        _, bytes_sc = category_stats(server.logs, categories)
        check("two stations in same chunk decode once with same variable bytes",
              int(rows_same_chunk[0]) == 2 * int(rows_1[0])
              and stats_sc["decoded_chunks"] == stats_1["decoded_chunks"]
              and bytes_sc.get("var:temperature_2m", 0) == bytes_1.get("var:temperature_2m", 0),
              f"sc={stats_sc},{bytes_sc} vs 1={stats_1},{bytes_1}")

        # Distant stations in different chunks decode twice and transfer more bytes
        server.reset_logs()
        rows_far, stderr_far = run_sql(
            f"SELECT count(value) FROM read_icechunk('{source}', snapshot_id := '{snapshot}', variable := 'temperature_2m', "
            f"init_time := {init}, lead_hours := 1, "
            f"points := ["
            f"struct_pack(id := 'west', latitude := 2.0, longitude := -180.0), "
            f"struct_pack(id := 'east', latitude := -2.0, longitude := 179.5)"
            f"]);"
        )
        stats_far = parse_stats(stderr_far)
        _, bytes_far = category_stats(server.logs, categories)
        check("distant stations decode separate chunks and transfer more variable bytes",
              stats_far["decoded_chunks"] > stats_1["decoded_chunks"]
              and bytes_far.get("var:temperature_2m", 0) > bytes_1.get("var:temperature_2m", 0),
              f"far={stats_far},{bytes_far} vs 1={stats_1},{bytes_1}")

        # Heterogeneous chunk shape (pressure_msl) matches single-variable JOIN.
        diff, _ = run_sql(
            f"WITH wide AS ("
            f"  SELECT lead_time_sec, latitude, longitude, temperature_2m, pressure_msl "
            f"  FROM read_icechunk('{source}', snapshot_id := '{snapshot}', "
            f"  variables := ['temperature_2m', 'pressure_msl'], "
            f"  init_time := {init}, lead_hours := 3, bbox := [-180.0, -2.0, 179.5, 2.0])"
            f"), joined AS ("
            f"  SELECT a.lead_time_sec, a.latitude, a.longitude, a.value AS temperature_2m, b.value AS pressure_msl "
            f"  FROM read_icechunk('{source}', snapshot_id := '{snapshot}', variable := 'temperature_2m', "
            f"       init_time := {init}, lead_hours := 3, bbox := [-180.0, -2.0, 179.5, 2.0]) a "
            f"  JOIN read_icechunk('{source}', snapshot_id := '{snapshot}', variable := 'pressure_msl', "
            f"       init_time := {init}, lead_hours := 3, bbox := [-180.0, -2.0, 179.5, 2.0]) b "
            f"  USING (lead_time_sec, latitude, longitude)"
            f") "
            f"SELECT (SELECT count(*) FROM (SELECT * FROM wide EXCEPT ALL SELECT * FROM joined)) + "
            f"       (SELECT count(*) FROM (SELECT * FROM joined EXCEPT ALL SELECT * FROM wide));"
        )
        check("heterogeneous chunk shape wide scan matches single-variable join", diff == ["0"], str(diff))

        # Invalid 5-D variable in list fails with layout error before any variable chunk request.
        server.reset_logs()
        err = run_expect_error(
            f"SELECT * FROM read_icechunk('{source}', snapshot_id := '{snapshot}', "
            f"variables := ['temperature_2m', 'bad_5d'], init_time := {init}, lead_hours := 1, "
            f"latitude := 0.0, longitude := 0.0);"
        )
        _, bytes_bad = category_stats(server.logs, categories)
        check("5-D variable fails with layout error", "bad_5d" in err, err[-300:])
        check("5-D variable triggers zero variable chunk reads",
              all(not k.startswith("var:") for k in bytes_bad), str(bytes_bad))

        # Empty lead window still validates every variable, with zero variable chunk reads.
        server.reset_logs()
        empty_rows, _ = run_sql(
            f"SELECT count(*) FROM read_icechunk('{source}', snapshot_id := '{snapshot}', "
            f"variables := ['temperature_2m', 'wind_u_10m'], init_time := {init}, "
            f"min_lead_hours := 10, lead_hours := 12, latitude := 0.0, longitude := 0.0);"
        )
        _, bytes_empty = category_stats(server.logs, categories)
        check("empty lead window returns zero rows", empty_rows == ["0"], str(empty_rows))
        check("empty lead window sends zero variable chunk requests",
              all(not k.startswith("var:") for k in bytes_empty), str(bytes_empty))

        server.reset_logs()
        run_expect_error(
            f"SELECT * FROM read_icechunk('{source}', snapshot_id := '{snapshot}', "
            f"variables := ['temperature_2m', 'bad_5d'], init_time := {init}, "
            f"min_lead_hours := 10, lead_hours := 12, latitude := 0.0, longitude := 0.0);"
        )
        _, bytes_empty_bad = category_stats(server.logs, categories)
        check("empty lead window still rejects bad_5d with zero variable chunk requests",
              all(not k.startswith("var:") for k in bytes_empty_bad), str(bytes_empty_bad))

        # A spatial miss must not hide a missing variable in either wide layout.
        missed_box = polygon_wkb([(10.0, 10.0), (11.0, 10.0), (11.0, 11.0), (10.0, 11.0)])
        for function, spatial in (
            ("read_icechunk", "bbox := [10, 10, 11, 11]"),
            ("read_icechunk_regions", "region_crs := 'grid_lonlat', regions := "
             f"[struct_pack(id := 'empty', wkb := from_hex('{missed_box.hex()}'))]"),
        ):
            args = f"'{source}', snapshot_id := '{snapshot}', init_time := {init}, lead_hours := 0, {spatial}"
            server.reset_logs()
            empty, _ = run_sql(f"SELECT count(*) FROM {function}({args}, variables := ['temperature_2m', 'wind_u_10m']);")
            err = run_expect_error(f"SELECT * FROM {function}({args}, variables := ['temperature_2m', 'absent_var']);")
            check(f"{function} spatial miss yields no rows but validates every variable",
                  empty == ["0"] and "absent_var" in err, err)
            check(f"{function} spatial miss sends zero variable GETs",
                  not any(log.method == "GET" and categories.get(log.object_name, "").startswith("var:") for log in server.logs))

        stats, _ = run_sql(f"SELECT statistic FROM read_icechunk('{source}', snapshot_id := '{snapshot}', "
                           f"init_time := {init}, lead_hours := 0, latitude := 0, longitude := 0, "
                           "variables := ['statistic']);")
        check("four-dimensional wide scans allow a data variable named statistic", stats == ["42.0"], str(stats))

        verify_wide_modes(server, repo_dir, snapshot, init, categories)
        verify_cancellation(server, source, snapshot, init, categories)

    verify_budget(temp / "budget", init)
    verify_statistics(temp / "statistics", init)
    verify_statistics_48_lead_streaming(temp / "statistics-48", init)
    verify_statistic_edge_cases(temp / "statistic-edge-cases", init)
    print("[RESULT] batch_multivar PASSED")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Failure as exc:
        print(f"[RESULT] batch_multivar FAILED: {exc}")
        sys.exit(1)
