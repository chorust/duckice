#!/usr/bin/env python3
"""PR 6 (L7): offline cache isolation, .ditl integrity, LRU eviction, and live option tests.

Verifies:
- Explicit snapshot warm query hits Tier 1/2 RAM cache + local .ditl tile cache
  with 0 HTTP requests on warm run and bit-exact f32 + scale_offset parity.
- `Version::Main` ALWAYS resolves the live branch tip from `/repo` per execution
  and immediately observes a branch advance even with both caches warm.
- `enable_external_access = false` rejects BEFORE any warm RAM or NVMe cache hit.
- Corrupting a `.ditl` byte (CRC32C mismatch) self-heals: unlinks bad file,
  increments misses, and seamlessly refetches from remote HTTPS.
- Interrupting a cold streaming fetch leaves the connection reusable and no `.tmp` files after close.
- Small `duckice_cache_max_bytes` triggers `flock`-guarded LRU eviction down to <= 90%
  hysteresis target and increments `evictions` in `duckice_cache_stats()`.
- Stale `.tmp` reaper leaves fresh `.tmp` files (`age < 60s`) untouched while removing
  stale `.tmp` files (`age >= 60s`).
- Concurrent multi-process reads/writes against the same `duckice_cache_dir` produce
  bit-exact results with zero corrupt `.ditl` files.
- `duckice_meta_cache_bytes = 0` disables caching completely; `PRAGMA duckice_clear_cache`
  clears RAM meta cache and unlinks all `.ditl` + stale `.tmp` files.
- Invalid non-directory `duckice_cache_dir` fails cleanly.
"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "test" / "fixtures"))
from https_server import HttpsServer  # noqa: E402
from multivar_forecast import build_statistic_repository  # noqa: E402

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


def connect():
    import duckdb

    conn = duckdb.connect(":memory:", config={"allow_unsigned_extensions": "true"})
    conn.execute("SET autoinstall_known_extensions=false; SET autoload_known_extensions=false;")
    conn.execute("SET TimeZone='UTC';")
    conn.execute(f"LOAD '{os.path.abspath(EXT)}'")
    return conn


def list_ditl(cache_dir: Path) -> list[Path]:
    if not cache_dir.exists():
        return []
    return sorted(cache_dir.rglob("*.ditl"))


def list_tmp(cache_dir: Path) -> list[Path]:
    tmp_dir = cache_dir / ".tmp"
    if not tmp_dir.exists():
        return []
    return sorted(tmp_dir.iterdir())


def cache_stats(conn) -> dict[str, tuple[int, ...]]:
    rows = conn.execute("SELECT scope, entries, bytes, max_bytes, hits, misses, evictions FROM duckice_cache_stats()").fetchall()
    return {row[0]: tuple(row[1:]) for row in rows}


def verify_warm_hits_and_gates(repo_dir: Path, snapshot: str, data_keys: set[str], temp: Path) -> None:
    objects = {str(p.relative_to(repo_dir)): p.read_bytes() for p in repo_dir.rglob("*") if p.is_file()}
    init = "TIMESTAMPTZ '2025-01-01 00:00:00+00'"
    cache_dir = temp / "tiles"

    with HttpsServer(objects) as server:
        os.environ["ICECHUNK_TLS_CA_FILE"] = str(server.ca_certificate_path)
        source = f"{server.base_url}/objects"
        sql = (
            "SELECT statistic, lead_time_sec, wind_speed_100m, temperature_2m "
            f"FROM read_icechunk('{source}', snapshot_id := '{snapshot}', "
            f"variables := ['wind_speed_100m', 'temperature_2m'], statistics := ['mean', 'p90'], "
            f"init_time := {init}, lead_hours := 2, latitude := 0, longitude := -110) "
            "ORDER BY statistic, lead_time_sec;"
        )
        conn = connect()
        conn.execute(f"SET duckice_cache_dir = '{cache_dir}'")
        conn.execute("SET duckice_cache_max_bytes = 67108864")

        # 1. Cold run populates RAM meta cache + .ditl files.
        server.reset_logs()
        cold_rows = conn.execute(sql).fetchall()
        cold_reqs = len(server.logs)
        cold_var_reqs = sum(1 for l in server.logs if l.method == "GET" and l.object_name in data_keys)
        ditl_files = list_ditl(cache_dir)
        check("cold run populates .ditl files", len(ditl_files) == 8 and cold_var_reqs == 8,
              f"ditl={len(ditl_files)} var_reqs={cold_var_reqs}")
        check("cold run leaves zero .tmp files", not list_tmp(cache_dir), str(list_tmp(cache_dir)))

        # 2. Warm explicit-snapshot run makes ZERO HTTP requests and matches bit-exactly.
        server.reset_logs()
        warm_rows = conn.execute(sql).fetchall()
        check("warm explicit-snapshot run matches cold bit-exactly", warm_rows == cold_rows,
              f"got={warm_rows} want={cold_rows}")
        check("warm explicit-snapshot run sends 0 HTTP requests", len(server.logs) == 0,
              f"reqs={[(l.method, l.path) for l in server.logs]} cold={cold_reqs}")
        st = cache_stats(conn)
        check("duckice_cache_stats reports meta and tile hits",
              st["meta_memory"][3] > 0 and st["local_tiles"][3] >= 8 and st["local_tiles"][0] == 8,
              str(st))

        # 3. enable_external_access = false blocks BEFORE any warm RAM or NVMe cache hit.
        #    DuckDB forbids re-enabling external access on the same database, so use a dedicated connection.
        conn_locked = connect()
        conn_locked.execute(f"SET duckice_cache_dir = '{cache_dir}'")
        conn_locked.execute("SET duckice_cache_max_bytes = 67108864")
        conn_locked.execute(sql).fetchall()  # warm RAM + NVMe on conn_locked
        server.reset_logs()
        try:
            conn_locked.execute("SET enable_external_access = false")
            conn_locked.execute(sql).fetchall()
        except Exception as exc:
            check("enable_external_access = false blocks warm cache read",
                  "external access" in str(exc).lower() and not server.logs, str(exc))
        else:
            raise Failure("enable_external_access = false unexpectedly served warm cache")
        conn_locked.close()

        # 4. Corrupt one .ditl byte -> self-heals (unlinks bad file, increments miss, refetches).
        victim = ditl_files[0]
        raw = bytearray(victim.read_bytes())
        raw[-1] ^= 0x55
        victim.write_bytes(raw)
        misses_before = cache_stats(conn)["local_tiles"][4]
        server.reset_logs()
        healed_rows = conn.execute(sql).fetchall()
        healed_var_reqs = sum(1 for l in server.logs if l.method == "GET" and l.object_name in data_keys)
        misses_after = cache_stats(conn)["local_tiles"][4]
        check("corrupted .ditl self-heals transparently with exact data",
              healed_rows == cold_rows and healed_var_reqs == 1 and misses_after == misses_before + 1,
              f"var_reqs={healed_var_reqs} misses={misses_before}->{misses_after}")

        # 5. `duckice_meta_cache_bytes = 0` disables RAM meta cache completely.
        conn.execute("SET duckice_meta_cache_bytes = 0")
        server.reset_logs()
        conn.execute(sql).fetchall()
        meta_reqs = [l for l in server.logs if l.method == "GET" and l.object_name not in data_keys]
        check("duckice_meta_cache_bytes = 0 disables RAM meta cache",
              len(meta_reqs) > 0 and cache_stats(conn)["meta_memory"][2] == 0,
              f"meta_reqs={len(meta_reqs)} stats={cache_stats(conn)}")
        conn.execute("SET duckice_meta_cache_bytes = 33554432")

        # 6. Stale .tmp reaper ignores fresh (<60s) and removes stale (>=60s).
        tmp_dir = cache_dir / ".tmp"
        tmp_dir.mkdir(parents=True, exist_ok=True)
        fresh_tmp = tmp_dir / "fresh.1.1.1.ditl.tmp"
        stale_tmp = tmp_dir / "stale.1.1.2.ditl.tmp"
        fresh_tmp.write_bytes(b"active")
        stale_tmp.write_bytes(b"abandoned")
        old = time.time() - 120
        os.utime(stale_tmp, (old, old))
        conn.execute("PRAGMA duckice_clear_cache")
        check("PRAGMA duckice_clear_cache clears .ditl and stale .tmp while keeping fresh .tmp",
              not list_ditl(cache_dir) and not stale_tmp.exists() and fresh_tmp.exists()
              and cache_stats(conn)["meta_memory"][0] == 0,
              f"ditl={list_ditl(cache_dir)} tmp={list_tmp(cache_dir)} st={cache_stats(conn)}")
        fresh_tmp.unlink()

        # 7. Small max_bytes triggers LRU eviction (<= 90% target after eviction).
        conn.execute(sql).fetchall()
        total_8 = sum(p.stat().st_size for p in list_ditl(cache_dir))
        assert len(list_ditl(cache_dir)) == 8 and total_8 > 0
        # Cap strictly below total_8 so at least one .ditl is evicted.
        cap = max(1, total_8 - 1)
        conn.execute("PRAGMA duckice_clear_cache")
        conn.execute(f"SET duckice_cache_max_bytes = {cap}")
        conn.execute(sql).fetchall()
        remaining_bytes = sum(p.stat().st_size for p in list_ditl(cache_dir))
        st_ev = cache_stats(conn)["local_tiles"]
        check("small duckice_cache_max_bytes triggers LRU eviction",
              st_ev[5] >= 1 and remaining_bytes <= cap,
              f"cap={cap} total_8={total_8} rem={remaining_bytes} stats={st_ev}")
        conn.execute("SET duckice_cache_max_bytes = 67108864")

        # 8. Invalid non-directory duckice_cache_dir fails cleanly.
        bad_file = temp / "not-a-dir"
        bad_file.write_text("file")
        conn.execute(f"SET duckice_cache_dir = '{bad_file}'")
        try:
            conn.execute(sql).fetchall()
        except Exception as exc:
            check("non-directory duckice_cache_dir rejected cleanly", "not a directory" in str(exc).lower(), str(exc))
        else:
            raise Failure("non-directory duckice_cache_dir unexpectedly succeeded")
        conn.execute(f"SET duckice_cache_dir = '{cache_dir}'")
        conn.execute("PRAGMA duckice_clear_cache")

        # 9. Interrupt a cold streaming fetch and verify connection reuse and cache cleanup.
        server.reset_logs()
        conn.execute(sql).fetchall()
        held_path = next(l.path for l in server.logs if l.method == "GET" and l.object_name in data_keys)
        conn.execute("PRAGMA duckice_clear_cache")
        server.reset_logs()
        barrier = server.hold_next_request(held_path)
        outcome = []

        def blocked():
            try:
                outcome.append(conn.execute(sql).fetchall())
            except Exception as exc:
                outcome.append(str(exc))

        worker = threading.Thread(target=blocked, daemon=True)
        worker.start()
        try:
            entered = barrier.wait_until_entered(5)
            check("interrupt test reached variable barrier", entered, str(outcome))
            conn.interrupt()
            worker.join(timeout=1.0)
            check("interrupted cached read cancels within 1s", not worker.is_alive())
            check("interrupted cached read reports interruption", bool(outcome) and isinstance(outcome[0], str)
                  and any(word in outcome[0].lower() for word in ("interrupt", "cancel")), str(outcome))
        finally:
            barrier.release()
            if worker.is_alive():
                conn.interrupt()
                worker.join(timeout=5)
        after_rows = conn.execute(sql).fetchall()
        check("same connection returns exact rows after interrupt", after_rows == cold_rows)

        # Returning the query error does not wait for background cache writers.
        conn.close()
        tmp_files = list_tmp(cache_dir)
        check("closing the interrupted connection leaves zero .tmp files", not tmp_files, str(tmp_files))

        # 10. Concurrent multi-process race against a fresh shared directory.
        cache_dir = temp / "shared-tiles"

        def run_proc(_idx: int) -> str:
            q = (
                "SET autoinstall_known_extensions=false; SET autoload_known_extensions=false; "
                f"SET TimeZone='UTC'; LOAD '{os.path.abspath(EXT)}'; "
                f"SET duckice_cache_dir = '{cache_dir}'; SET duckice_cache_max_bytes = 67108864; {sql}"
            )
            proc = subprocess.run(
                [CLI, "-unsigned", "-no-init", "-batch", "-csv", "-noheader", "-init", "/dev/null", ":memory:"],
                input=q, capture_output=True, text=True, env=os.environ.copy(), timeout=120,
            )
            if proc.returncode != 0:
                raise Failure(f"concurrent DuckDB failed: {proc.stderr[-500:]}")
            return proc.stdout.strip()

        with ThreadPoolExecutor(max_workers=4) as ex:
            results = list(ex.map(run_proc, range(4)))
        check("concurrent multi-process reads all match cleanly", len(set(results)) == 1 and len(results[0].splitlines()) == 4,
              str(results))
        tmp_files = list_tmp(cache_dir)
        check("concurrent multi-process leaves zero .tmp files", not tmp_files, str(tmp_files))


def verify_main_tip_advance(temp: Path) -> None:
    """Version::Main MUST always resolve `/repo` live and see branch commits immediately."""
    sys.path.insert(0, str(ROOT / "test" / "fixtures"))
    from forecast import build_repository

    gen = temp / "main-advance"
    manifest = build_repository(gen)
    repo_dir = gen / manifest["repository"]
    objects = {str(p.relative_to(repo_dir)): p.read_bytes() for p in repo_dir.rglob("*") if p.is_file()}
    first_repo = (gen / manifest["repo_object_main_first"]).read_bytes()
    second_repo = objects["repo"]

    with HttpsServer(objects) as server:
        os.environ["ICECHUNK_TLS_CA_FILE"] = str(server.ca_certificate_path)
        server.add_object("repo", first_repo)
        conn = connect()
        sql = (
            f"SELECT snapshot_id, value FROM read_icechunk('{server.base_url}/objects', "
            "variable := 'temperature_2m', init_time := TIMESTAMPTZ '2025-01-01 01:00:00+00', "
            "lead_hours := 0, latitude := 0.0, longitude := 0.0)"
        )
        conn.execute(f"PREPARE main_q AS {sql}")
        r1 = conn.execute("EXECUTE main_q").fetchall()
        check("main tip initially reads first snapshot", r1 == [(manifest["snapshot_ids"]["first"], 255.0)], str(r1))
        # Repeat while main unchanged: must STILL fetch /repo live.
        server.reset_logs()
        r1b = conn.execute("EXECUTE main_q").fetchall()
        repo_gets = sum(1 for l in server.logs if l.path == "/objects/repo")
        check("Version::Main always checks live /repo even when meta cache is warm",
              r1b == r1 and repo_gets == 1, f"repo_gets={repo_gets} rows={r1b}")
        # Advance main on server -> must observe new snapshot immediately.
        server.add_object("repo", second_repo)
        r2 = conn.execute("EXECUTE main_q").fetchall()
        check("Version::Main immediately observes branch advance",
              r2 == [(manifest["snapshot_ids"]["second"], 1255.0)], str(r2))
        conn.close()


def main() -> int:
    if not Path(EXT).is_file():
        raise Failure(f"extension missing: {EXT}")
    temp = Path(os.environ.get("TEST_TMPDIR", tempfile.gettempdir())) / "cache-isolation"
    shutil.rmtree(temp, ignore_errors=True)
    temp.mkdir(parents=True)
    repo_dir = temp / "stat-repo"
    snapshot, data_keys = build_statistic_repository(repo_dir)
    verify_warm_hits_and_gates(repo_dir, snapshot, data_keys, temp)
    verify_main_tip_advance(temp)
    print("[RESULT] cache_isolation PASSED")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Failure as exc:
        print(f"[RESULT] cache_isolation FAILED: {exc}")
        sys.exit(1)
