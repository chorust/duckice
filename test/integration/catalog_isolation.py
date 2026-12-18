#!/usr/bin/env python3
"""T044: loopback catalog isolation and direct-vs-ID read equivalence.

Uses two independently served copies of the synthetic forecast repository.
Catalog A and B contain the same collection ID but resolve to different HTTPS
repository roots. Runs point, bbox and region scans in A -> B -> A order and
compares every output column with direct reads. All network traffic is loopback.
"""

from __future__ import annotations

import json
import os
import re
import shutil
import struct
import sys
import tempfile
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
FIXTURES = ROOT / "test" / "fixtures"
sys.path.insert(0, str(FIXTURES))

from catalogs import DualCatalogFixture  # noqa: E402
from forecast import build_repository  # noqa: E402
from https_server import HttpsServer  # noqa: E402

EXT = os.environ.get("DUCKICE_TEST_EXTENSION") or str(ROOT / "build/test/duckice.duckdb_extension")


class Failure(RuntimeError):
    pass


def check(name: str, ok: bool, detail: str = "") -> None:
    print(f"[{'PASS' if ok else 'FAIL'}] {name}" + (f" — {detail}" if detail and not ok else ""), flush=True)
    if not ok:
        raise Failure(name)


def quote(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def polygon_wkb(coords: list[tuple[float, float]]) -> bytes:
    ring = coords + [coords[0]]
    return struct.pack("<BII", 1, 3, 1) + struct.pack("<I", len(ring)) + b"".join(
        struct.pack("<dd", x, y) for x, y in ring
    )


def sql_blob(data: bytes) -> str:
    return "from_hex(" + quote(data.hex()) + ")"


def main() -> int:
    if not Path(EXT).is_file():
        raise Failure(f"test extension missing: {EXT}")
    work = Path(os.environ.get("TEST_TMPDIR", tempfile.gettempdir())) / "catalog-isolation"
    shutil.rmtree(work, ignore_errors=True)
    work.mkdir(parents=True)
    generated = work / "forecast"
    manifest = build_repository(generated)
    repo_dir = generated / manifest["repository"]
    objects = {
        str(path.relative_to(repo_dir)): path.read_bytes()
        for path in repo_dir.rglob("*") if path.is_file()
    }
    repo_url_a = ""
    repo_url_b = ""
    with HttpsServer(objects) as store_a, HttpsServer(objects) as store_b, DualCatalogFixture() as catalogs:
        repo_url_a = store_a.base_url + "/objects"
        repo_url_b = store_b.base_url + "/objects"
        # Give the same STAC collection ID independent metadata and repository
        # URLs. Both URLs serve identical snapshot content so differences in
        # source selection are visible in repo_uri while row values stay equal.
        doc_a = catalogs._documents["/catalog-a/meta/shared.json"]
        doc_b = catalogs._documents["/catalog-b/meta/shared.json"]
        doc_a["assets"] = {"arbitrary-a": {"href": repo_url_a, "type": "application/x-icechunk"}}
        doc_b["assets"] = {"arbitrary-b": {"href": repo_url_b, "type": "application/x-icechunk"}}
        doc_a["cube:variables"] = {"temperature_2m": {"dimensions": ["init_time", "lead_time", "latitude", "longitude"], "type": "data", "unit": "fixture-A"}}
        doc_b["cube:variables"] = {"temperature_2m": {"dimensions": ["init_time", "lead_time", "latitude", "longitude"], "type": "data", "unit": "fixture-B"}}

        import duckdb  # type: ignore

        os.environ["ICECHUNK_TLS_CA_FILE"] = str(store_a.ca_certificate_path)
        conn = duckdb.connect(":memory:", config={"allow_unsigned_extensions": "true"})
        conn.execute("SET autoinstall_known_extensions=false; SET autoload_known_extensions=false;")
        conn.execute(f"LOAD {quote(os.path.abspath(EXT))}")

        snapshot = manifest["snapshot_ids"]["first"]
        init = "TIMESTAMPTZ '2025-01-01 00:00:00+00'"
        cat_a = catalogs.catalog_a_url
        cat_b = catalogs.catalog_b_url
        common = f"snapshot_id := {quote(snapshot)}, variable := 'temperature_2m', init_time := {init}, lead_hours := 4"

        def read_point(source: str, catalog: str | None = None):
            extra = f", catalog_url := {quote(catalog)}" if catalog else ""
            return conn.execute(
                f"SELECT repo_uri, snapshot_id, variable, units, CAST(init_time AS VARCHAR), lead_time_sec, CAST(valid_time AS VARCHAR), latitude, longitude, value FROM read_icechunk({quote(source)}, {common}, latitude := 0.0, longitude := 0.0{extra}) ORDER BY lead_time_sec"
            ).fetchall()

        # Catalog lookups prove metadata is isolated by URL and never cached by ID alone.
        vars_a = conn.execute(f"SELECT variable, units FROM icechunk_variables('same-collection', catalog_url := {quote(cat_a)}) WHERE variable = 'temperature_2m'").fetchall()
        vars_b = conn.execute(f"SELECT variable, units FROM icechunk_variables('same-collection', catalog_url := {quote(cat_b)}) WHERE variable = 'temperature_2m'").fetchall()
        vars_a_again = conn.execute(f"SELECT variable, units FROM icechunk_variables('same-collection', catalog_url := {quote(cat_a)}) WHERE variable = 'temperature_2m'").fetchall()
        check("catalog A → B → A keeps same-ID variable metadata isolated", vars_a == [("temperature_2m", "fixture-A")] and vars_b == [("temperature_2m", "fixture-B")] and vars_a_again == vars_a, str((vars_a, vars_b, vars_a_again)))

        vars_call = f"FROM icechunk_variables('same-collection', catalog_url := {quote(cat_a)})"
        original_variables = doc_a["cube:variables"]
        try:
            doc_a["cube:variables"] = {}
            empty_vars = conn.execute(f"SELECT variable, status, reason {vars_call}").fetchall()
            check("empty cube:variables returns a reason", len(empty_vars) == 1 and empty_vars[0][0] is None and empty_vars[0][1] == "unknown" and "cube:variables" in empty_vars[0][2], str(empty_vars))
            for size in (2047, 2048, 2049, 4096, 4103):
                names = [f"var_{i:04d}" for i in range(size)]
                doc_a["cube:variables"] = dict.fromkeys(names, {"unit": "K"})
                actual = conn.execute(f"SELECT variable, units {vars_call} ORDER BY variable").fetchall()
                check(f"formal scan returns all {size} rows across vector boundaries", actual == [(name, "K") for name in names])
            check("LIMIT may release a partially consumed FFI batch", len(conn.execute(f"SELECT variable {vars_call} LIMIT 1").fetchall()) == 1)
            check("connection can read again after LIMIT", conn.execute(f"SELECT count(*) {vars_call}").fetchone() == (4103,))
        finally:
            doc_a["cube:variables"] = original_variables

        catalog_count_before_direct = catalogs.request_count()
        point_a_direct = read_point(repo_url_a)
        check("direct repository reads send no catalog requests", catalogs.request_count() == catalog_count_before_direct)
        point_b_direct = read_point(repo_url_b)
        point_a = read_point("same-collection", cat_a)
        point_b = read_point("same-collection", cat_b)
        point_a_again = read_point("same-collection", cat_a)
        check("point source A → B → A matches each direct repository across all columns", point_a == point_a_direct and point_b == point_b_direct and point_a_again == point_a_direct, f"rows={len(point_a)}")
        check("point rows carry the selected repository URL", all(r[0] == repo_url_a for r in point_a) and all(r[0] == repo_url_b for r in point_b), "")

        bbox_sql = (
            "SELECT repo_uri, snapshot_id, variable, units, CAST(init_time AS VARCHAR), lead_time_sec, CAST(valid_time AS VARCHAR), latitude, longitude, value FROM read_icechunk({source}, " + common +
            ", bbox := [-0.25, -0.25, 0.25, 0.25]{catalog}) ORDER BY lead_time_sec, latitude, longitude"
        )
        def read_bbox(source: str, catalog: str | None = None):
            extra = f", catalog_url := {quote(catalog)}" if catalog else ""
            return conn.execute(bbox_sql.format(source=quote(source), catalog=extra)).fetchall()
        bbox_direct = read_bbox(repo_url_a)
        bbox_a = read_bbox("same-collection", cat_a)
        bbox_b = read_bbox("same-collection", cat_b)
        bbox_a_again = read_bbox("same-collection", cat_a)
        check("bbox A → B → A matches direct reads across all columns", bbox_a == bbox_direct and bbox_b == read_bbox(repo_url_b) and bbox_a_again == bbox_direct, f"rows={len(bbox_a)}")

        wkb = polygon_wkb([(-0.25, -0.25), (0.25, -0.25), (0.25, 0.25), (-0.25, 0.25)])
        regions = f"regions := [struct_pack(id := 'box', wkb := {sql_blob(wkb)})], region_crs := 'grid_lonlat'"
        def read_regions(source: str, catalog: str | None = None):
            extra = f", catalog_url := {quote(catalog)}" if catalog else ""
            return conn.execute(
                f"SELECT repo_uri, snapshot_id, variable, units, CAST(init_time AS VARCHAR), lead_time_sec, CAST(valid_time AS VARCHAR), latitude, longitude, value, region_id FROM read_icechunk_regions({quote(source)}, {common}, {regions}{extra}) ORDER BY lead_time_sec, latitude, longitude, region_id"
            ).fetchall()
        region_direct = read_regions(repo_url_a)
        region_a = read_regions("same-collection", cat_a)
        region_b = read_regions("same-collection", cat_b)
        region_a_again = read_regions("same-collection", cat_a)
        check("region A → B → A matches direct reads across all columns", region_a == region_direct and region_b == read_regions(repo_url_b) and region_a_again == region_direct, f"rows={len(region_a)}")

        data_requests_before = (len(store_a.logs), len(store_b.logs))
        try:
            read_point("same-collection")
        except Exception as exc:
            check("collection ID without catalog URL fails locally", True, type(exc).__name__)
        else:
            raise Failure("collection ID without catalog URL unexpectedly succeeded")
        try:
            read_point("ambiguous-collection", cat_a)
        except Exception as exc:
            check("ambiguous ID fails without leaking into a storage read", True, type(exc).__name__)
        else:
            raise Failure("ambiguous collection ID unexpectedly succeeded")
        check("missing and ambiguous IDs issue zero repository requests", (len(store_a.logs), len(store_b.logs)) == data_requests_before)

        slow_before_cancel = catalogs.request_count("/catalog-a/meta/slow/")
        catalogs.pause_slow_children()
        activity_path = work / "catalog-activity.log"
        activity_path.unlink(missing_ok=True)
        previous_activity_log = os.environ.get("DUCKICE_ACTIVITY_LOG")
        os.environ["DUCKICE_ACTIVITY_LOG"] = str(activity_path)
        cancel_result: dict[str, str] = {}
        def catalog_query() -> None:
            try:
                conn.execute(f"SELECT * FROM icechunk_catalog({quote(cat_a)})").fetchall()
                cancel_result["result"] = "completed"
            except Exception as exc:  # noqa: BLE001
                cancel_result["error"] = repr(exc)
        worker = threading.Thread(target=catalog_query, daemon=True)
        worker.start()
        reached = False
        try:
            deadline = time.monotonic() + 20.0
            while time.monotonic() < deadline:
                if catalogs.wait_for_slow_children(4, timeout=0.1):
                    reached = True
                    break
                if not worker.is_alive():
                    break
            check("catalog cancellation reached four blocked child requests", reached, str(cancel_result))
            t0 = time.monotonic()
            conn.interrupt()
            worker.join(timeout=5.0)
            elapsed = time.monotonic() - t0
        finally:
            catalogs.release_slow_children()
            if previous_activity_log is None:
                os.environ.pop("DUCKICE_ACTIVITY_LOG", None)
            else:
                os.environ["DUCKICE_ACTIVITY_LOG"] = previous_activity_log
        check("catalog cancellation exits promptly", not worker.is_alive() and elapsed <= 1.0, f"elapsed={elapsed:.3f}s result={cancel_result}")
        activity_text = activity_path.read_text() if activity_path.exists() else ""
        activity_events = {
            event: (int(executions), int(tasks), int(permits), scan_id)
            for event, scan_id, executions, tasks, permits in re.findall(
                r"event=(t[0-3]) op=1 scan=([0-9a-f]+) executions=(\d+) tasks=(\d+) decode_permits=(\d+)",
                activity_text,
            )
        }
        expected_events = {"t0", "t1", "t2", "t3"}
        check("catalog cancellation records t0–t3 runtime gauges", expected_events <= activity_events.keys(), activity_text)
        if expected_events <= activity_events.keys():
            check("catalog cancellation keeps one execution and at most one producer task through t2", all(activity_events[event][:3][0] == 1 and activity_events[event][:3][1] <= 1 and activity_events[event][:3][2] == 0 for event in ("t0", "t1", "t2")), str(activity_events))
            check("catalog cancellation returns executions, tasks and decode permits to zero at t3", activity_events["t3"][:3] == (0, 0, 0), str(activity_events["t3"]))
            check("catalog lifecycle gauge events belong to one scan", len({activity_events[event][3] for event in expected_events}) == 1, str(activity_events))
        # The scan destructor can repeat cancel. Preserve the first t0/t1
        # samples that surround the transition from open to closed admission.
        admission = {}
        for event, requests, closed, sequence, ms in re.findall(
            r"event=(t[0-3]) op=1 [^\n]*requests=(\d+) admission_closed=(true|false) dispatch_sequence=(\d+) elapsed_ms=(\d+)",
            activity_text,
        ):
            admission.setdefault(event, (int(requests), closed == "true", int(sequence), int(ms)))
        check("catalog cancellation records request admission and monotonic time", expected_events <= admission.keys(), activity_text)
        t0, t1, t2, t3 = (admission[event] for event in ("t0", "t1", "t2", "t3"))
        check("t1 closes transport admission before the query exits", not t0[1] and t1[1] and t2[1] and t1[2] == t2[2], str(admission))
        check("request permits return to zero after exit", t0[0] == 4 and t3[0] == 0 and t0[3] <= t1[3] <= t2[3] <= t3[3], str(admission))
        check("catalog cancellation reports interrupt or cancellation", "error" in cancel_result and ("interrupt" in cancel_result["error"].lower() or "cancel" in cancel_result["error"].lower()), str(cancel_result))
        slow_count = catalogs.request_count("/catalog-a/meta/slow/")
        time.sleep(0.2)
        final_slow_count = catalogs.request_count("/catalog-a/meta/slow/")
        check("cancelled catalog scan starts no later slow child requests", slow_count == slow_before_cancel + 4 and final_slow_count == slow_count, f"before={slow_before_cancel} after={slow_count} final={final_slow_count}")
        check("catalog fixture requests stayed on loopback", all(r.client_ip == "127.0.0.1" for r in catalogs.request_log))
        check("connection remains usable after catalog cancellation", conn.execute("SELECT 1").fetchone() == (1,))

        # Prepare all four SQL entry points while access is enabled, then deny
        # external access before execution. Every execution must fail without
        # sending a catalog or repository request on this same connection.
        region_call = f"SELECT * FROM read_icechunk_regions({quote(repo_url_a)}, {common}, {regions})"
        prepared = {
            "catalog": f"SELECT * FROM icechunk_catalog({quote(cat_a)})",
            "variables": f"SELECT * FROM icechunk_variables('same-collection', catalog_url := {quote(cat_a)})",
            "point": f"SELECT * FROM read_icechunk({quote(repo_url_a)}, {common}, latitude := 0.0, longitude := 0.0)",
            "regions": region_call,
        }
        request_counts_before_describe = (catalogs.request_count(), len(store_a.logs), len(store_b.logs))
        for name, statement in prepared.items():
            conn.execute(f"DESCRIBE {statement}").fetchall()
            conn.execute(f"PREPARE auth_{name} AS {statement}")
        request_counts_after_describe = (catalogs.request_count(), len(store_a.logs), len(store_b.logs))
        check("DESCRIBE and PREPARE for all four functions send zero requests", request_counts_after_describe == request_counts_before_describe)
        request_counts_before_denial = request_counts_after_describe
        conn.execute("SET enable_external_access=false")
        for name, statement in prepared.items():
            try:
                conn.execute(f"EXECUTE auth_{name}").fetchall()
            except Exception:
                pass
            else:
                raise Failure(f"prepared {name} query unexpectedly ran with access disabled")
            try:
                conn.execute(f"PREPARE denied_{name} AS {statement}")
            except Exception:
                pass
            else:
                raise Failure(f"{name} query unexpectedly prepared with access disabled")
        request_counts_after_denial = (catalogs.request_count(), len(store_a.logs), len(store_b.logs))
        check("all four prepared table functions deny execution without external access", request_counts_after_denial == request_counts_before_denial, f"before={request_counts_before_denial} after={request_counts_after_denial}")
        check("connection remains usable after access denial", conn.execute("SELECT 1").fetchone() == (1,))
        conn.close()
    print("[RESULT] catalog_isolation PASSED")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Failure as exc:
        print(f"[RESULT] catalog_isolation FAILED: {exc}")
        sys.exit(1)
