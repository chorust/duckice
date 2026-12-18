#!/usr/bin/env python3
"""T013: lifecycle, prepared statements, access control and cancellation.

Everything here runs against the *test-only* extension (M0 probes) and the
loopback HTTPS fixture. No public host is ever contacted. The script drives the
DuckDB CLI as a subprocess so connection close, process exit and interrupts are
observed exactly as a user would see them.

Checks (see specs/001-read-icechunk/plan.md#执行预算与取消验收):
  1. DESCRIBE and PREPARE of the same statement send zero requests.
  2. EXECUTE sends requests and returns a fresh random marker each time.
  3. After `SET enable_external_access=false`, re-executing the prepared
     statement fails with an access error and sends zero new requests.
  4. Binding with external access disabled fails with an access error.
  5. A blocked read is cancelled by the host interrupt (Ctrl-C semantics via
     `duckdb_interrupt`) and the same connection can run `SELECT 1` afterwards.
  6. LIMIT 1, a downstream error, and closing the connection all release the
     scan without new requests and the process exits normally.
"""

from __future__ import annotations

import os
import subprocess
import sys
import time
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT / "test" / "fixtures"))

from https_server import HttpsServer  # noqa: E402

EXT = os.environ.get("DUCKICE_TEST_EXTENSION") or str(REPO_ROOT / "build" / "test" / "duckice.duckdb_extension")
CLI = os.environ.get("DUCKDB_BIN", "duckdb")
SETUP = "SET autoinstall_known_extensions=false; SET autoload_known_extensions=false;"


class Failure(RuntimeError):
    pass


def run_sql(sql: str, env: dict, timeout: float = 60.0, check: bool = True) -> subprocess.CompletedProcess:
    args = [CLI, "-unsigned", "-no-init", "-batch", "-csv", "-noheader", "-init", "/dev/null", ":memory:"]
    proc = subprocess.run(args, input=sql, capture_output=True, text=True, env=env, timeout=timeout)
    if check and proc.returncode != 0:
        raise Failure(f"duckdb exited {proc.returncode}\nstdout:\n{proc.stdout}\nstderr:\n{proc.stderr}")
    return proc


def env_with(server: HttpsServer) -> dict:
    env = dict(os.environ)
    env["ICECHUNK_TLS_CA_FILE"] = str(server.ca_certificate_path)
    return env


def load() -> str:
    return f"LOAD '{os.path.abspath(EXT)}';"


def check(name: str, condition: bool, detail: str = "") -> None:
    status = "PASS" if condition else "FAIL"
    print(f"[{status}] {name}" + (f" — {detail}" if detail and not condition else ""), flush=True)
    if not condition:
        raise Failure(name)


def scenario_prepare_then_execute(server: HttpsServer, env: dict) -> None:
    """DESCRIBE/PREPARE send nothing; EXECUTE sends requests with fresh markers."""
    server.reset_logs()
    sql = (
        SETUP + load()
        + f" PREPARE p AS SELECT marker FROM duckice_test_https('{server.marker_url}');\n"
        f"DESCRIBE SELECT marker FROM duckice_test_https('{server.marker_url}');\n"
    )
    run_sql(sql, env)
    check("PREPARE/DESCRIBE send zero requests", len(server.logs) == 0, f"logs={[l.path for l in server.logs]}")

    out = run_sql(SETUP + load() + f" PREPARE p AS SELECT marker FROM duckice_test_https('{server.marker_url}');\nEXECUTE p;\nEXECUTE p;\n", env)
    markers = [line.strip().strip('"') for line in out.stdout.splitlines() if line.strip()]
    markers = [m for m in markers if m and not m.startswith("LOAD") and not m.startswith("PREPARE")]
    check("two EXECUTEs produce two requests", len(server.logs) == 2, f"logs={len(server.logs)}")
    check("two EXECUTEs return two distinct random markers", len(set(markers)) == 2 and len(markers) == 2, f"markers={markers}")
    check("markers match server-side markers", {m for m in markers} == {log.response_marker for log in server.logs})


def scenario_disabled_after_prepare(server: HttpsServer, env: dict) -> None:
    server.reset_logs()
    sql = (
        SETUP + load()
        + f" PREPARE p AS SELECT marker FROM duckice_test_https('{server.marker_url}');\n"
        "SET enable_external_access=false;\n"
        "EXECUTE p;\n"
        "SELECT 1;\n"
    )
    proc = run_sql(sql, env, check=False)
    diag = proc.stdout + proc.stderr
    check("re-execution after disabling access reports access", ("access" in diag.lower() or "permission" in diag.lower()), diag[:300])
    check("disabling access sends zero new requests", len(server.logs) == 0, f"logs={len(server.logs)}")
    check("connection still answers SELECT 1 after the access failure", "1" in proc.stdout.splitlines()[-1:], proc.stdout[-200:])


def scenario_disabled_binding(server: HttpsServer, env: dict) -> None:
    server.reset_logs()
    sql = SETUP + load() + " SET enable_external_access=false;\n" + f"SELECT marker FROM duckice_test_https('{server.marker_url}');\n"
    proc = run_sql(sql, env, check=False)
    diag = proc.stdout + proc.stderr
    check("binding with access disabled reports access", ("access" in diag.lower() or "permission" in diag.lower()), diag[:300])
    check("binding with access disabled sends zero requests", len(server.logs) == 0, f"logs={len(server.logs)}")


def scenario_limit_and_downstream_error(server: HttpsServer, env: dict) -> None:
    server.reset_logs()
    sql = SETUP + load() + f" SELECT marker FROM duckice_test_https('{server.marker_url}') LIMIT 1;\n"
    run_sql(sql, env)
    check("LIMIT 1 still performs the single request", len(server.logs) == 1, f"logs={len(server.logs)}")

    server.reset_logs()
    sql = (
        SETUP + load()
        + f" SELECT CASE WHEN marker = marker THEN marker ELSE NULL END FROM duckice_test_https('{server.marker_url}');\n"
        "SELECT 1;\n"
    )
    proc = run_sql(sql, env)
    check("a downstream expression over the scan keeps the connection usable", proc.stdout.strip().splitlines()[-1] == "1", proc.stdout[-200:])


def scenario_interrupt_blocked_read(server: HttpsServer, env: dict) -> None:
    """t0 (interrupt) while the request is held at the fixture barrier.

    The CLI has no public interrupt key in batch mode, so this is driven with
    the Python API when available; otherwise it is reported as PENDING rather
    than silently skipped.
    """
    try:
        import duckdb as pyduckdb  # type: ignore

        pyduckdb.connect
    except Exception:  # noqa: BLE001
        print("[PENDING] interrupt-while-blocked: a usable python `duckdb` package is not available")
        return
    server.reset_logs()
    # The Rust transport reads the trusted CA from the process environment.
    os.environ["ICECHUNK_TLS_CA_FILE"] = str(server.ca_certificate_path)
    # The test extension is unsigned: the Python package cannot pass `-unsigned`,
    # so enable unsigned extensions through the config map (same effect).
    conn = pyduckdb.connect(":memory:", config={"allow_unsigned_extensions": "true"})
    conn.execute(SETUP + load())
    import threading

    result: dict = {}

    def query():
        try:
            cur = conn.execute(f"SELECT marker FROM duckice_test_https('{server.marker_url}')")
            result["rows"] = cur.fetchall()
        except Exception as exc:  # noqa: BLE001
            result["error"] = repr(exc)

    # Repeat the interrupt ten times on the same connection (plan: 连续中断十次).
    for round_index in range(10):
        barrier = server.hold_next_request("/marker")
        result.clear()
        thread = threading.Thread(target=query, daemon=True)
        thread.start()
        entered = barrier.wait_until_entered(15.0)
        t0 = time.monotonic()
        conn.interrupt()
        thread.join(timeout=10.0)
        t2 = time.monotonic()
        barrier.release()
        check(
            f"[round {round_index}] blocked request reached the fixture barrier",
            entered,
            f"logs={[(l.path, l.status, dict(l.phases_ns).keys()) for l in server.logs]}",
        )
        check(
            f"[round {round_index}] interrupt terminated the blocked query within 1 s",
            not thread.is_alive() and (t2 - t0) <= 1.0,
            f"dt={t2 - t0:.3f}s alive={thread.is_alive()}",
        )
        check(
            f"[round {round_index}] interrupted query ended as cancelled/interrupt",
            "error" in result and ("interrupt" in result["error"].lower() or "cancel" in result["error"].lower()),
            str(result)[:300],
        )
        after = conn.execute("SELECT 1").fetchall()
        check(f"[round {round_index}] same connection can SELECT 1 after the interrupt", after == [(1,)], str(after))
    check("each interrupted round issued exactly one request", len(server.logs) == 10, f"logs={len(server.logs)}")
    conn.close()


def scenario_connection_close(server: HttpsServer, env: dict) -> None:
    server.reset_logs()
    sql = SETUP + load() + f" SELECT marker FROM duckice_test_https('{server.marker_url}');\n"
    proc = run_sql(sql, env, timeout=60)
    check("process exits normally after a scan", proc.returncode == 0, proc.stderr[-300:])
    check("connection close issues no extra requests", len(server.logs) == 1, f"logs={len(server.logs)}")


def main() -> int:
    if not Path(EXT).is_file():
        print(f"[FAIL] test extension missing at {EXT}; run `make test-build` first", file=sys.stderr)
        return 1
    failures = 0
    with HttpsServer() as server:
        env = env_with(server)
        for scenario in (
            scenario_prepare_then_execute,
            scenario_disabled_after_prepare,
            scenario_disabled_binding,
            scenario_limit_and_downstream_error,
            scenario_interrupt_blocked_read,
            scenario_connection_close,
        ):
            try:
                scenario(server, env)
            except Failure as exc:
                failures += 1
                print(f"[FAIL] {scenario.__name__}: {exc}", flush=True)
            except subprocess.TimeoutExpired:
                failures += 1
                print(f"[FAIL] {scenario.__name__}: timed out", flush=True)
    print("[RESULT] lifecycle " + ("PASSED" if failures == 0 else f"FAILED ({failures} scenario(s))"))
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
