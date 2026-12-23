#!/usr/bin/env python3
"""T028: measure classified object bytes and decoder work for region reads.

The server logs bytes actually written for every HTTP response. A fixture
manifest partitions each object into disjoint categories so range boundaries,
full-object responses and repeated requests are charged to the bytes sent.
Test-build decoder counters are collected separately from transport ranges.
"""

from __future__ import annotations

import json
import os
import re
import shutil
import struct
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "test" / "fixtures"))
from forecast import build_repository  # noqa: E402
from https_server import HttpsServer  # noqa: E402

EXT = os.environ.get("DUCKICE_TEST_EXTENSION") or os.environ.get("DUCKICE_EXTENSION") or str(ROOT / "build/test/duckice.duckdb_extension")
CLI = os.environ.get("DUCKDB_BIN", "duckdb")


class Failure(RuntimeError):
    pass


def check(name: str, ok: bool, detail: str = "") -> None:
    print(f"[{'PASS' if ok else 'FAIL'}] {name}" + (f" — {detail}" if detail and not ok else ""), flush=True)
    if not ok:
        raise Failure(name)


def polygon_wkb(ring: list[tuple[float, float]]) -> bytes:
    points = ring + [ring[0]]
    return struct.pack("<BII", 1, 3, 1) + struct.pack("<I", len(points)) + b"".join(
        struct.pack("<dd", x, y) for x, y in points
    )


def blob(data: bytes) -> str:
    return "from_hex('" + data.hex() + "')"


def account_response_bytes(logs, intervals: dict[str, list[dict]], object_sizes: dict[str, int]):
    category_bytes: dict[str, int] = {}
    total_body_bytes = 0
    variable_ranges: set[tuple[str, tuple[int, int] | None]] = set()
    category_request_counts: dict[str, int] = {}
    for record in logs:
        sent = record.object_bytes_written
        if sent == 0:
            continue
        if record.object_name not in intervals:
            raise Failure(f"unclassified object response: {record.object_name}")
        total_body_bytes += sent
        if record.status == 206:
            if record.byte_range is None:
                raise Failure(f"206 response has no parsed range: {record.object_name}")
            start, end = record.byte_range[0], record.byte_range[1] + 1
            if end - start != sent:
                raise Failure(f"response length does not match Content-Range: {record.object_name}")
        elif record.status == 200:
            start, end = 0, sent
            if sent != object_sizes[record.object_name]:
                raise Failure(f"200 object response is not a complete object: {record.object_name}")
        else:
            raise Failure(f"unexpected successful object status {record.status}: {record.object_name}")

        classified = 0
        variable_contribution = 0
        response_categories: set[str] = set()
        for interval in intervals[record.object_name]:
            contribution = max(0, min(end, interval["end"]) - max(start, interval["start"]))
            if not contribution:
                continue
            category = interval["category"]
            category_bytes[category] = category_bytes.get(category, 0) + contribution
            response_categories.add(category)
            classified += contribution
            if category == "variable_chunk":
                variable_contribution += contribution
        if classified != sent:
            raise Failure(f"classified {classified} bytes but server wrote {sent} for {record.object_name} range {record.byte_range}")
        for category in response_categories:
            category_request_counts[category] = category_request_counts.get(category, 0) + 1
        if variable_contribution:
            variable_ranges.add((record.object_name, record.byte_range))
    if sum(category_bytes.values()) != total_body_bytes:
        raise Failure(f"category total {sum(category_bytes.values())} does not equal body bytes {total_body_bytes}")
    return category_bytes, total_body_bytes, variable_ranges, category_request_counts


def main() -> int:
    if not Path(EXT).is_file():
        raise Failure(f"extension missing: {EXT}")
    temp = Path(os.environ.get("TEST_TMPDIR", tempfile.gettempdir())) / "region-bytes"
    shutil.rmtree(temp, ignore_errors=True)
    temp.mkdir(parents=True)
    generated = temp / "forecast"
    manifest = build_repository(generated)
    variant = manifest["variants"]["multi_chunk_shard"]
    repo_dir = generated / variant["repository"]
    objects = {str(p.relative_to(repo_dir)): p.read_bytes() for p in repo_dir.rglob("*") if p.is_file()}
    interval_doc = json.loads((generated / manifest["physical_intervals"]).read_text())
    records = interval_doc["repositories"][variant["repository"]]
    interval_records = {item["object"]: item["intervals"] for item in records}
    object_sizes = {item["object"]: item["size_bytes"] for item in records}
    for object_name, object_intervals in interval_records.items():
        ordered = sorted(object_intervals, key=lambda interval: interval["start"])
        cursor = 0
        for interval in ordered:
            if interval["start"] != cursor or interval["end"] <= interval["start"]:
                raise Failure(f"physical interval manifest has a gap or overlap for {object_name}")
            cursor = interval["end"]
        if cursor != object_sizes[object_name] or len(objects[object_name]) != cursor:
            raise Failure(f"physical interval manifest does not cover object {object_name}")

    box = polygon_wkb([(-0.25, -0.25), (0.25, -0.25), (0.25, 0.25), (-0.25, 0.25)])
    # Same physical shards as box, but the other inner longitude chunk.
    far = polygon_wkb([(-3.25, -0.25), (-2.75, -0.25), (-2.75, 0.25), (-3.25, 0.25)])
    empty = polygon_wkb([(20.0, 20.0), (21.0, 20.0), (21.0, 21.0), (20.0, 21.0)])
    with HttpsServer(objects) as server:
        os.environ["ICECHUNK_TLS_CA_FILE"] = str(server.ca_certificate_path)
        def run(regions: list[tuple[str, bytes]], *, repeat_reads: bool = False) -> tuple[int, int, set, dict[str, int], dict[str, int], int]:
            server.reset_logs()
            region_sql = ", ".join(
                f"struct_pack(id := '{name}', wkb := {blob(wkb)})" for name, wkb in regions
            )
            selection = (
                "SELECT * FROM read_icechunk_regions("
                f"'{server.base_url}/objects', snapshot_id := '{variant['snapshot_id']}', "
                "variable := 'temperature_2m', init_time := TIMESTAMPTZ '2025-01-01 00:00:00+00', "
                "lead_hours := 4, region_crs := 'grid_lonlat', regions := [" + region_sql + "])"
            )
            body_query = f"SELECT count(value) FROM (({selection}) UNION ALL ({selection}))" if repeat_reads else f"SELECT count(value) FROM ({selection})"
            sql = (
                "SET autoinstall_known_extensions=false; SET autoload_known_extensions=false; "
                f"LOAD '{os.path.abspath(EXT)}'; " + body_query
            )
            args = [CLI, "-unsigned", "-no-init", "-batch", "-csv", "-noheader", "-init", "/dev/null", ":memory:"]
            proc = subprocess.run(args, input=sql, capture_output=True, text=True, env=os.environ.copy(), timeout=120)
            if proc.returncode != 0:
                raise Failure(f"DuckDB failed: {proc.stderr[-800:]}")
            output_rows = [line.strip() for line in proc.stdout.splitlines() if line.strip()]
            if not output_rows:
                raise Failure("DuckDB returned no row count")
            matches = re.findall(r"DUCKICE_TEST_STATS decoded_chunks=(\d+) decoded_elements=(\d+) peak_buffer_bytes=(\d+) dispatched_requests=(\d+)", proc.stderr)
            expected_stats = 2 if repeat_reads else 1
            if len(matches) != expected_stats:
                raise Failure(f"expected {expected_stats} decoder stats lines; found {len(matches)}: {proc.stderr[-800:]}")
            stat_rows = [dict(zip(("decoded_chunks", "decoded_elements", "peak_buffer_bytes", "dispatched_requests"), map(int, row))) for row in matches]
            stat = {
                "decoded_chunks": sum(row["decoded_chunks"] for row in stat_rows),
                "decoded_elements": sum(row["decoded_elements"] for row in stat_rows),
                "peak_buffer_bytes": max(row["peak_buffer_bytes"] for row in stat_rows),
                "dispatched_requests": sum(row["dispatched_requests"] for row in stat_rows),
            }
            categories, body_bytes, ranges, _category_requests = account_response_bytes(server.logs, interval_records, object_sizes)
            nbytes = categories.get("variable_chunk", 0)
            return int(output_rows[-1]), nbytes, ranges, stat, categories, body_bytes

        single_rows, single_bytes, single_ranges, single_stats, single_categories, single_body = run([("one", box)])
        overlap_rows, overlap_bytes, overlap_ranges, overlap_stats, overlap_categories, overlap_body = run([("one", box), ("two", box)])
        empty_rows, empty_bytes, empty_ranges, empty_stats, empty_categories, empty_body = run([("empty", empty)])
        distant_rows, distant_bytes, distant_ranges, distant_stats, distant_categories, distant_body = run([("left", box), ("right", far)])
        repeated_rows, repeated_bytes, repeated_ranges, repeated_stats, repeated_categories, repeated_body = run([("one", box)], repeat_reads=True)

    check("single-region selection has rows and non-zero variable payload", single_rows > 0 and single_bytes > 0, f"rows={single_rows} bytes={single_bytes}")
    check("identical overlapping region doubles rows", overlap_rows == 2 * single_rows, f"single={single_rows} overlap={overlap_rows}")
    check("identical overlapping region does not increase variable bytes", overlap_bytes == single_bytes, f"single={single_bytes} overlap={overlap_bytes}")
    check("empty region returns no rows and reads zero variable payload", empty_rows == 0 and empty_bytes == 0, f"rows={empty_rows} bytes={empty_bytes}")
    check("distant regions return both selections and fetch their separate variable payload", distant_rows == 2 * single_rows and distant_bytes > single_bytes, f"single_rows={single_rows} distant_rows={distant_rows} single_bytes={single_bytes} distant_bytes={distant_bytes}")
    check("decoder counts refer to inner chunks, including two in the same shard", [stats["decoded_chunks"] for stats in (single_stats, overlap_stats, empty_stats, distant_stats)] == [2, 2, 0, 4], f"single={single_stats['decoded_chunks']} overlap={overlap_stats['decoded_chunks']} empty={empty_stats['decoded_chunks']} distant={distant_stats['decoded_chunks']}")

    def payload_blocks(ranges):
        return {
            (name, part["inner_chunk"])
            for name, extent in ranges
            for part in interval_records[name]
            if part["category"] == "variable_chunk"
            and (extent is None or (extent[0] < part["end"] and extent[1] >= part["start"]))
        }

    single_blocks = payload_blocks(single_ranges)
    distant_blocks = payload_blocks(distant_ranges)
    check("one region fetches only its own inner payload", len(single_blocks) == 2 and {i for _, i in single_blocks} == {1}, str(single_blocks))
    check("distinct inner blocks come from the same two shards", distant_blocks == {(name, i) for name, _ in single_blocks for i in (0, 1)}, str(distant_blocks))
    check("peak decoder buffer stays within the 128 MiB budget", all(stats["peak_buffer_bytes"] <= 128 * 1024 * 1024 for stats in (single_stats, overlap_stats, empty_stats, distant_stats, repeated_stats)), str([stats["peak_buffer_bytes"] for stats in (single_stats, overlap_stats, empty_stats, distant_stats, repeated_stats)]))
    check("all object bytes reconcile to disjoint categories", all(sum(categories.values()) == body for categories, body in ((single_categories, single_body), (overlap_categories, overlap_body), (empty_categories, empty_body), (distant_categories, distant_body), (repeated_categories, repeated_body))), str([(single_categories, single_body), (overlap_categories, overlap_body), (empty_categories, empty_body), (distant_categories, distant_body), (repeated_categories, repeated_body)]))
    check("repeated identical reads count duplicate transport bytes and decoder work", repeated_rows == 2 * single_rows and repeated_bytes == 2 * single_bytes and repeated_stats["decoded_chunks"] == 2 * single_stats["decoded_chunks"], f"single=({single_rows} rows,{single_bytes} bytes,{single_stats['decoded_chunks']} chunks) repeated=({repeated_rows},{repeated_bytes},{repeated_stats['decoded_chunks']})")
    print(f"[INFO] rows single={single_rows}, overlap={overlap_rows}, empty={empty_rows}, distant={distant_rows}")
    print(f"[INFO] bytes single={single_bytes}, overlap={overlap_bytes}, empty={empty_bytes}, distant={distant_bytes}")
    print(f"[INFO] unique variable HTTP ranges single={len(single_ranges)}, overlap={len(overlap_ranges)}, empty={len(empty_ranges)}, distant={len(distant_ranges)}")
    print(f"[INFO] decoder stats single={single_stats}, overlap={overlap_stats}, empty={empty_stats}, distant={distant_stats}")
    print(f"[INFO] classified bytes single={single_categories}, overlap={overlap_categories}, empty={empty_categories}, distant={distant_categories}, repeated={repeated_categories}")
    print(f"[INFO] repeated transport request ranges={len(repeated_ranges)} unique variable ranges; bytes={repeated_bytes} (single={single_bytes})")
    print("[RESULT] region_bytes PASSED")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Failure as exc:
        print(f"[RESULT] region_bytes FAILED: {exc}")
        sys.exit(1)
