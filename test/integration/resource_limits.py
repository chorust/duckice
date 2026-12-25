#!/usr/bin/env python3
"""T045: offline concurrency, preflight budget and cancellation checks.

Uses only the test extension and loopback HTTPS fixture. The complete storage
and region byte-budget matrices are tracked separately in T018/T028.
"""

from __future__ import annotations

import os
import sys
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "test" / "fixtures"))
from https_server import HttpsServer  # noqa: E402

EXT = os.environ.get("DUCKICE_TEST_EXTENSION") or str(ROOT / "build/test/duckice.duckdb_extension")


class Failure(RuntimeError):
    pass


def check(name: str, ok: bool, detail: str = "") -> None:
    print(f"[{'PASS' if ok else 'FAIL'}] {name}" + (f" — {detail}" if detail and not ok else ""), flush=True)
    if not ok:
        raise Failure(name)


def maximum_in_flight(logs) -> int:
    events = []
    for record in logs:
        phases = record.phases_ns
        start = phases.get("accepted")
        end = phases.get("finished") or phases.get("request_finished") or phases.get("request_finish")
        if start is not None and end is not None:
            events.extend(((start, 1), (end, -1)))
    active = peak = 0
    for _, delta in sorted(events, key=lambda event: (event[0], event[1])):
        active += delta
        peak = max(peak, active)
    return peak


def main() -> int:
    if not Path(EXT).is_file():
        raise Failure(f"test extension missing: {EXT}")
    import duckdb  # type: ignore

    with HttpsServer(delay=0.25) as server:
        os.environ["ICECHUNK_TLS_CA_FILE"] = str(server.ca_certificate_path)
        conn = duckdb.connect(":memory:", config={"allow_unsigned_extensions": "true"})
        conn.execute("SET autoinstall_known_extensions=false; SET autoload_known_extensions=false;")
        conn.execute(f"LOAD '{os.path.abspath(EXT)}'")

        # Multiple cursors share the same in-memory database/runtime while
        # issuing independent requests. The server-side interval sweep checks
        # actual overlap rather than task submission count.
        server.configure("/marker", delay=0.25)
        barrier = threading.Barrier(12)
        errors: list[str] = []
        def concurrent_read() -> None:
            cursor = conn.cursor()
            try:
                barrier.wait(timeout=10)
                cursor.execute(f"SELECT marker FROM duckice_test_https('{server.marker_url}')").fetchall()
            except Exception as exc:  # noqa: BLE001
                errors.append(repr(exc))
            finally:
                cursor.close()
        workers = [threading.Thread(target=concurrent_read, daemon=True) for _ in range(12)]
        server.reset_logs()
        for worker in workers:
            worker.start()
        for worker in workers:
            worker.join(timeout=20)
        check("twelve concurrent scans terminate", all(not worker.is_alive() for worker in workers), "")
        check("twelve concurrent scans all succeed", not errors, str(errors[:3]))
        peak = maximum_in_flight(server.logs)
        check("shared transport admits concurrent requests and caps them at eight", 1 < peak <= 8, f"max_in_flight={peak}; requests={len(server.logs)}")
        check("every concurrent request returns one successful response", len(server.logs) == 12 and all(item.status == 200 for item in server.logs), f"statuses={[item.status for item in server.logs]}")

        # Dynamic duckice_max_in_flight_requests caps concurrent requests live.
        conn.execute("SET duckice_max_in_flight_requests = 2")
        workers_low = [threading.Thread(target=concurrent_read, daemon=True) for _ in range(6)]
        barrier = threading.Barrier(6)
        errors.clear()
        server.reset_logs()
        for worker in workers_low:
            worker.start()
        for worker in workers_low:
            worker.join(timeout=20)
        check("six concurrent scans with limit 2 terminate and succeed", all(not worker.is_alive() for worker in workers_low) and not errors, str(errors[:3]))
        peak_low = maximum_in_flight(server.logs)
        check("duckice_max_in_flight_requests=2 caps peak concurrency at two", 1 <= peak_low <= 2, f"max_in_flight={peak_low}; requests={len(server.logs)}")

        stats_rows = conn.execute(
            "SELECT scope, peak_in_flight_requests, request_timeout_count, request_retry_count, max_request_duration_ms, decode_wait_ms, network_read_ms FROM duckice_runtime_stats()"
        ).fetchall()
        stats_map = {row[0]: row[1:] for row in stats_rows}
        check("duckice_runtime_stats exposes runtime and last_query rows", set(stats_map.keys()) == {"runtime", "last_query"}, str(stats_rows))
        check("runtime stats record bounded peak concurrency and non-negative timings", stats_map["runtime"][0] >= 1 and stats_map["last_query"][0] <= 2 and all(v >= 0 for v in stats_map["runtime"]) and all(v >= 0 for v in stats_map["last_query"]), str(stats_rows))

        for bad_sql in [
            "SET duckice_max_in_flight_requests = 0",
            "SET duckice_max_in_flight_requests = 65",
            "SET duckice_request_timeout_sec = 0",
            "SET duckice_request_timeout_sec = 86401",
            "SET duckice_request_max_retries = 11",
        ]:
            conn.execute(bad_sql)
            try:
                conn.execute(f"SELECT marker FROM duckice_test_https('{server.marker_url}')").fetchall()
            except Exception as exc:
                check(f"rejects out-of-range option ({bad_sql})", "between" in str(exc).lower() or "out of range" in str(exc).lower(), str(exc))
            else:
                raise Failure(f"out-of-range option unexpectedly succeeded: {bad_sql}")
            conn.execute("SET duckice_max_in_flight_requests = 8")
            conn.execute("SET duckice_request_timeout_sec = 120")
            conn.execute("SET duckice_request_max_retries = 2")

        # The C++ preflight rejects an oversized WKB before any repository or
        # coordinate request can be sent.
        server.reset_logs()
        too_big_sql = (
            "SELECT * FROM read_icechunk_regions("
            f"'{server.base_url}/objects', variable := 'temperature_2m', "
            "init_time := TIMESTAMPTZ '2025-01-01 00:00:00+00', lead_hours := 4, "
            "region_crs := 'grid_lonlat', regions := [struct_pack("
            "id := 'over', wkb := repeat('x', 1048577)::BLOB)])"
        )
        try:
            conn.execute(too_big_sql).fetchall()
        except Exception as exc:  # expected resource preflight failure
            check("over-budget WKB fails during preflight", "resource" in str(exc).lower() or "exceed" in str(exc).lower(), type(exc).__name__)
        else:
            raise Failure("over-budget WKB unexpectedly succeeded")
        check("over-budget geometry sends zero HTTP requests", len(server.logs) == 0, str([item.path for item in server.logs]))

        malformed_sql = (
            "SELECT * FROM read_icechunk_regions("
            f"'{server.base_url}/objects', variable := 'temperature_2m', "
            "init_time := TIMESTAMPTZ '2025-01-01 00:00:00+00', lead_hours := 4, "
            "region_crs := 'grid_lonlat', regions := [struct_pack("
            "id := 'bad', wkb := from_hex('010300000000000000'))])"
        )
        try:
            conn.execute(malformed_sql).fetchall()
        except Exception as exc:
            check("truncated WKB fails during geometry preflight", True, type(exc).__name__)
        else:
            raise Failure("truncated WKB unexpectedly succeeded")
        check("invalid geometry sends zero HTTP requests", len(server.logs) == 0, str([item.path for item in server.logs]))

        # Interrupt a blocked read, then reuse the original connection.
        server.clear_configuration("/marker")
        held = server.hold_next_request("/marker")
        result: dict[str, str] = {}
        def blocked_read() -> None:
            try:
                conn.execute(f"SELECT marker FROM duckice_test_https('{server.marker_url}')").fetchall()
                result["result"] = "completed"
            except Exception as exc:  # noqa: BLE001
                result["error"] = repr(exc)
        worker = threading.Thread(target=blocked_read, daemon=True)
        server.reset_logs()
        worker.start()
        check("blocked request reaches fixture barrier", held.wait_until_entered(10.0), str([item.path for item in server.logs]))
        t0 = time.monotonic()
        conn.interrupt()
        worker.join(timeout=5.0)
        elapsed = time.monotonic() - t0
        held.release()
        check("blocked query exits within one second", not worker.is_alive() and elapsed <= 1.0, f"elapsed={elapsed:.3f}s")
        check("blocked query reports cancellation", "error" in result and ("interrupt" in result["error"].lower() or "cancel" in result["error"].lower()), str(result))
        check("same connection is reusable after cancellation", conn.execute("SELECT 1").fetchone() == (1,))
        conn.close()

    print("[RESULT] resource_limits PASSED (partial T045 coverage)")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Failure as exc:
        print(f"[RESULT] resource_limits FAILED: {exc}")
        sys.exit(1)
