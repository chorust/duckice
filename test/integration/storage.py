#!/usr/bin/env python3
"""T018: loopback storage failure propagation and real-read cancellation.

Covers invalid snapshots, absent physical variable objects, HTTP 503/200,
mismatched Content-Range, request timeout, truncated Range bodies, and
cancellation while a real Icechunk variable request is held. The script
records main-branch movement, layout variants and first-row/resource metrics.
"""

from __future__ import annotations

import json
import os
import resource
import shutil
import sys
import tempfile
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "test" / "fixtures"))
sys.path.insert(0, str(ROOT / "test" / "integration"))
from forecast import build_repository  # noqa: E402
from https_server import HttpsServer  # noqa: E402
from region_bytes import account_response_bytes, polygon_wkb  # noqa: E402

EXT = os.environ.get("DUCKICE_TEST_EXTENSION") or str(ROOT / "build/test/duckice.duckdb_extension")


class Failure(RuntimeError):
    pass


def check(name: str, ok: bool, detail: str = "") -> None:
    print(f"[{'PASS' if ok else 'FAIL'}] {name}" + (f" — {detail}" if detail and not ok else ""), flush=True)
    if not ok:
        raise Failure(name)


def query_rows_sql(source: str, snapshot: str) -> str:
    return (
        "SELECT value FROM read_icechunk("
        f"'{source}', snapshot_id := '{snapshot}', variable := 'temperature_2m', "
        "init_time := TIMESTAMPTZ '2025-01-01 00:00:00+00', lead_hours := 4, "
        "latitude := 0.0, longitude := 0.0)"
    )


def query_sql(source: str, snapshot: str | None) -> str:
    snapshot_arg = f"snapshot_id := '{snapshot}', " if snapshot is not None else ""
    return (
        "SELECT count(value) FROM read_icechunk("
        f"'{source}', {snapshot_arg}variable := 'temperature_2m', "
        "init_time := TIMESTAMPTZ '2025-01-01 00:00:00+00', lead_hours := 4, "
        "latitude := 0.0, longitude := 0.0)"
    )


def connect(extension: str):
    import duckdb  # type: ignore

    conn = duckdb.connect(":memory:", config={"allow_unsigned_extensions": "true"})
    conn.execute("SET autoinstall_known_extensions=false; SET autoload_known_extensions=false;")
    conn.execute(f"LOAD '{os.path.abspath(extension)}'")
    return conn


def main() -> int:
    if not Path(EXT).is_file():
        raise Failure(f"test extension missing: {EXT}")
    work = Path(os.environ.get("TEST_TMPDIR", tempfile.gettempdir())) / "storage-faults"
    shutil.rmtree(work, ignore_errors=True)
    work.mkdir(parents=True)
    generated = work / "forecast"
    manifest = build_repository(generated)
    repo_dir = generated / manifest["repository"]
    objects = {str(p.relative_to(repo_dir)): p.read_bytes() for p in repo_dir.rglob("*") if p.is_file()}
    intervals = json.loads((generated / manifest["physical_intervals"]).read_text())
    variable_objects = {
        item["object"]
        for item in intervals["repositories"]["repository"]
        if any(entry["category"] == "variable_chunk" for entry in item["intervals"])
    }
    if not variable_objects:
        raise Failure("fixture has no physical variable chunk objects")
    snapshot = manifest["snapshot_ids"]["first"]

    with HttpsServer(objects) as server:
        os.environ["ICECHUNK_TLS_CA_FILE"] = str(server.ca_certificate_path)
        conn = connect(EXT)
        source = server.base_url + "/objects"
        first_batch_started = time.monotonic()
        point_cursor = conn.execute(query_rows_sql(source, snapshot))
        first_row = point_cursor.fetchone()
        first_batch_seconds = time.monotonic() - first_batch_started
        point_rows = ([] if first_row is None else [first_row]) + point_cursor.fetchall()
        count = len(point_rows)
        process_peak_rss_kib = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        check("baseline point query reads expected rows", count == 8, f"rows={count}")
        read_variable = {log.object_name for log in server.logs if log.object_name in variable_objects}
        interval_doc = json.loads((generated / manifest["physical_intervals"]).read_text())
        interval_records = {item["object"]: item["intervals"] for item in interval_doc["repositories"]["repository"]}
        object_sizes = {item["object"]: item["size_bytes"] for item in interval_doc["repositories"]["repository"]}
        baseline_categories, baseline_body_bytes, _, baseline_category_requests = account_response_bytes(server.logs, interval_records, object_sizes)
        bodyless_requests = sum(log.object_bytes_written == 0 for log in server.logs)
        print(f"[INFO] baseline M1 requests={len(server.logs)} bodyless_requests={bodyless_requests} response_body_bytes={baseline_body_bytes} category_requests={baseline_category_requests} category_bytes={baseline_categories} first_row_seconds={first_batch_seconds:.6f} python_process_peak_rss_kib={process_peak_rss_kib}", flush=True)
        check("baseline contacted variable chunk objects", bool(read_variable), str(read_variable))

        # Small geometry input, but staging 40 x 20 KiB IDs across two
        # buffered 4096-row batches exceeds the 128 MiB budget before decode.
        box = polygon_wkb([(-3.5, -2.5), (2.5, -2.5), (2.5, 2.5), (-3.5, 2.5)])
        oversized_result = (
            "SELECT count(*) FROM read_icechunk_regions("
            f"'{source}', snapshot_id := '{snapshot}', variable := 'temperature_2m', "
            "init_time := TIMESTAMPTZ '2025-01-01 00:00:00+00', lead_hours := 4, region_crs := 'grid_lonlat', "
            f"regions := list_transform(range(40), lambda i: struct_pack(id := i::VARCHAR || repeat('x', 20000), wkb := from_hex('{box.hex()}'))))"
        )
        server.reset_logs()
        try:
            conn.execute(oversized_result).fetchall()
        except Exception as exc:
            check("oversized results fail before buffering", "resource budget exceeded" in str(exc).lower(), str(exc))
        else:
            raise Failure("over-budget result unexpectedly succeeded")
        check("over-budget query skips variable payload requests", not any(log.object_name in variable_objects for log in server.logs))

        server.reset_logs()
        try:
            conn.execute(query_sql(source, "snapshot-does-not-exist")).fetchall()
        except Exception as exc:
            check("invalid snapshot fails instead of falling back", True, type(exc).__name__)
        else:
            raise Failure("invalid snapshot unexpectedly succeeded")

        # Turn one physical variable object into an HTTP 503 response.
        object_name = sorted(read_variable)[0]
        object_path = "/objects/" + object_name
        server.configure(object_path, status=503)
        server.reset_logs()
        try:
            conn.execute(query_sql(source, snapshot)).fetchall()
        except Exception as exc:
            check("HTTP 503 on a variable Range fails the read", True, type(exc).__name__)
        else:
            raise Failure(f"HTTP 503 variable read unexpectedly succeeded for {object_path}; logs={[(log.path, log.status, log.range_header) for log in server.logs]}")
        check("HTTP 503 was observed on the selected variable object", any(log.path == object_path and log.status == 503 for log in server.logs), str([(log.path, log.status) for log in server.logs]))
        server.clear_configuration(object_path)

        server.configure(object_path, ignore_range=True)
        server.reset_logs()
        try:
            conn.execute(query_sql(source, snapshot)).fetchall()
        except Exception as exc:
            check("HTTP 200 full-object fallback fails a Range read", True, type(exc).__name__)
        else:
            raise Failure("HTTP 200 full-object fallback unexpectedly succeeded")
        check("HTTP 200 fallback was sent for a ranged object request", any(log.path == object_path and log.status == 200 and log.range_header for log in server.logs), str([(log.path, log.status, log.range_header) for log in server.logs]))
        server.clear_configuration(object_path)

        server.configure(object_path, content_range_override="bytes 0-0/1")
        server.reset_logs()
        try:
            conn.execute(query_sql(source, snapshot)).fetchall()
        except Exception as exc:
            check("mismatched Content-Range fails the storage read", True, type(exc).__name__)
        else:
            raise Failure("mismatched Content-Range unexpectedly succeeded")
        check("server sent the deliberately mismatched Content-Range", any(log.path == object_path and log.content_range == "bytes 0-0/1" for log in server.logs), str([(log.path, log.content_range) for log in server.logs]))
        server.clear_configuration(object_path)

        previous_timeout = os.environ.get("DUCKICE_TEST_REQUEST_TIMEOUT_MS")
        os.environ["DUCKICE_TEST_REQUEST_TIMEOUT_MS"] = "400"
        server.configure(object_path, delay=1.5)
        server.reset_logs()
        timeout_started = time.monotonic()
        try:
            conn.execute(query_sql(source, snapshot)).fetchall()
        except Exception as exc:
            elapsed = time.monotonic() - timeout_started
            check("delayed variable Range exits before the fixture response timeout", elapsed < 1.4, f"elapsed={elapsed:.3f}s error_type={type(exc).__name__}")
        else:
            raise Failure("delayed variable Range unexpectedly succeeded")
        check("timed out request reached the delayed variable object", any(log.path == object_path for log in server.logs), str([log.path for log in server.logs]))
        server.clear_configuration(object_path)
        if previous_timeout is None:
            os.environ.pop("DUCKICE_TEST_REQUEST_TIMEOUT_MS", None)
        else:
            os.environ["DUCKICE_TEST_REQUEST_TIMEOUT_MS"] = previous_timeout

        deadline_barrier = server.hold_next_request(object_path)
        deadline_result: dict[str, object] = {}
        def deadline_query() -> None:
            try:
                conn.execute(query_sql(source, snapshot)).fetchall()
            except Exception as exc:
                deadline_result["error"] = str(exc)

        previous_deadline = os.environ.get("DUCKICE_TEST_EXECUTION_TIMEOUT_MS")
        os.environ["DUCKICE_TEST_EXECUTION_TIMEOUT_MS"] = "2500"
        deadline_worker = threading.Thread(target=deadline_query, daemon=True)
        try:
            deadline_worker.start()
            check("execution deadline test reached a blocked variable request", deadline_barrier.wait_until_entered(2.4))
            deadline_worker.join(timeout=4.0)
            check("execution deadline reaches DuckDB as a terminal error", not deadline_worker.is_alive() and "execution deadline elapsed" in str(deadline_result.get("error", "")), str(deadline_result))
        finally:
            deadline_barrier.release()
            if deadline_worker.is_alive():
                conn.interrupt()
                deadline_worker.join(timeout=2.0)
            if previous_deadline is None:
                os.environ.pop("DUCKICE_TEST_EXECUTION_TIMEOUT_MS", None)
            else:
                os.environ["DUCKICE_TEST_EXECUTION_TIMEOUT_MS"] = previous_deadline
        check("connection works after deadline expiry", conn.execute("SELECT 1").fetchone() == (1,))

        first_repo_object = (generated / manifest["repo_object_main_first"]).read_bytes()
        second_repo_object = objects["repo"]
        server.add_object("repo", first_repo_object)
        main_snapshot_sql = (
            "SELECT snapshot_id, value FROM read_icechunk("
            f"'{source}', variable := 'temperature_2m', init_time := TIMESTAMPTZ '2025-01-01 01:00:00+00', "
            "lead_hours := 0, latitude := 0.0, longitude := 0.0)"
        )
        conn.execute(f"PREPARE main_snapshot AS {main_snapshot_sql}")
        server.reset_logs()
        repo_path = "/objects/repo"
        # Repository open fetches repo metadata exactly once (no V1 404 probes
        # and no duplicate repo GET). Hold the reply after the server captured
        # the old body, then advance `main` to verify snapshot pinning.
        branch_barrier = server.hold_next_request(repo_path)
        branch_result: dict[str, object] = {}
        def branch_query() -> None:
            try:
                branch_result["rows"] = conn.execute("EXECUTE main_snapshot").fetchall()
            except Exception as exc:  # noqa: BLE001
                branch_result["error"] = repr(exc)
        branch_worker = threading.Thread(target=branch_query, daemon=True)
        branch_worker.start()
        branch_entered = branch_barrier.wait_until_entered(15.0)
        if branch_entered:
            server.add_object("repo", second_repo_object)
        branch_barrier.release()
        branch_worker.join(timeout=10.0)
        check("branch resolution read repo metadata before main moved", branch_entered, str([(log.path, log.range_header) for log in server.logs]))
        check("v2 repository open issues exactly one repo GET and zero 404 probes",
              sum(1 for log in server.logs if log.path == repo_path) == 1
              and not any(log.status == 404 for log in server.logs),
              str([(log.path, log.status) for log in server.logs]))
        check("branch movement preserves the ID and value of the resolved snapshot", not branch_worker.is_alive() and branch_result.get("rows") == [(manifest["snapshot_ids"]["first"], 255.0)], str(branch_result))
        moved_main = conn.execute("EXECUTE main_snapshot").fetchall()
        check("a later read observes the snapshot now referenced by main", moved_main == [(manifest["snapshot_ids"]["second"], 1255.0)], str(moved_main))

        # A short body with a declared longer Content-Length exercises actual
        # response truncation through the Icechunk HTTP store.
        server.configure(object_path, truncate_after=1)
        server.reset_logs()
        try:
            conn.execute(query_sql(source, snapshot)).fetchall()
        except Exception as exc:
            check("truncated variable Range fails the read", True, type(exc).__name__)
        else:
            raise Failure("truncated variable Range unexpectedly succeeded")
        check("server recorded a truncated variable response", any(log.path == object_path and log.truncated for log in server.logs), str([(log.path, log.truncated) for log in server.logs]))
        server.clear_configuration(object_path)

        # Hold a real variable object request at the server, interrupt the
        # DuckDB execution, and verify connection reuse and no queued requests.
        server.reset_logs()
        barrier = server.hold_next_request(object_path)
        result: dict[str, str] = {}
        def blocked_query() -> None:
            try:
                conn.execute(query_sql(source, snapshot)).fetchall()
                result["result"] = "completed"
            except Exception as exc:  # noqa: BLE001
                result["error"] = repr(exc)
        worker = threading.Thread(target=blocked_query, daemon=True)
        worker.start()
        entered = barrier.wait_until_entered(15.0)
        check("real variable Range reached the cancellation barrier", entered, str([(log.path, log.range_header) for log in server.logs]))
        t0 = time.monotonic()
        conn.interrupt()
        worker.join(timeout=5.0)
        elapsed = time.monotonic() - t0
        barrier.release()
        check("real storage read cancellation exits within one second", not worker.is_alive() and elapsed <= 1.0, f"elapsed={elapsed:.3f}s")
        check("real storage read reports interruption or cancellation", "error" in result and ("interrupt" in result["error"].lower() or "cancel" in result["error"].lower()), str(result))
        request_count = len(server.logs)
        time.sleep(0.2)
        check("no queued variable requests start after cancellation", len(server.logs) == request_count, f"before={request_count} after={len(server.logs)}")
        check("same connection can run SELECT 1 after real read cancellation", conn.execute("SELECT 1").fetchone() == (1,))
        conn.close()

    # Remove one physical object entirely. A missing shard must be a read error,
    # not a fabricated fill-value result.
    missing_objects = dict(objects)
    missing_objects.pop(object_name)
    with HttpsServer(missing_objects) as missing_server:
        os.environ["ICECHUNK_TLS_CA_FILE"] = str(missing_server.ca_certificate_path)
        conn = connect(EXT)
        try:
            conn.execute(query_sql(missing_server.base_url + "/objects", snapshot)).fetchall()
        except Exception as exc:
            check("missing physical variable object fails the read", True, type(exc).__name__)
        else:
            raise Failure("missing physical variable object unexpectedly became a successful read")
        conn.close()

    for variant_name, variant in manifest["variants"].items():
        variant_repo = generated / variant["repository"]
        variant_objects = {
            str(path.relative_to(variant_repo)): path.read_bytes()
            for path in variant_repo.rglob("*") if path.is_file()
        }
        with HttpsServer(variant_objects) as variant_server:
            os.environ["ICECHUNK_TLS_CA_FILE"] = str(variant_server.ca_certificate_path)
            variant_conn = connect(EXT)
            if variant_name == "legal_missing_chunk":
                sparse_sql = query_sql(variant_server.base_url + "/objects", variant["snapshot_id"]).replace("SELECT count(value)", "SELECT count(*), count(value)")
                sparse_counts = variant_conn.execute(sparse_sql).fetchone()
                check("legal missing shard reads as declared fill-value NULLs", sparse_counts == (8, 4), f"rows_and_values={sparse_counts}")
            elif variant_name in {"plain_b4", "sharded_b4_index_start", "multi_chunk_shard"}:
                variant_rows = variant_conn.execute(query_sql(variant_server.base_url + "/objects", variant["snapshot_id"])).fetchone()[0]
                check(f"{variant_name} layout succeeds through real HTTP storage", variant_rows == 8, f"rows={variant_rows}")
            else:
                try:
                    variant_conn.execute(query_sql(variant_server.base_url + "/objects", variant["snapshot_id"])).fetchall()
                except Exception as exc:
                    check(f"{variant_name} layout fails through real HTTP storage", True, type(exc).__name__)
                else:
                    raise Failure(f"{variant_name} layout unexpectedly produced rows")
            check(f"{variant_name} scenario followed actual storage requests", bool(variant_server.logs), str([log.path for log in variant_server.logs]))
            variant_conn.close()

    print("[RESULT] storage PASSED")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Failure as exc:
        print(f"[RESULT] storage FAILED: {exc}")
        sys.exit(1)
