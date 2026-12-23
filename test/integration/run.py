#!/usr/bin/env python3
"""DuckIce Test Runner.

Speckit Task T004:
- Discovers and executes DuckDB SQLLogicTests (test/sql/*.test) and Python
  integration tests explicitly listed in the planned task paths.
- Separates offline and online tests explicitly.
- Reports clearly and fails non-zero if zero runnable tests exist.
- Supports independent BUILD_DIR, CARGO_TARGET_DIR, and test temporary directory.
- Preserves useful test output and exits non-zero on any test failure.
"""

from __future__ import annotations

import argparse
import csv
from dataclasses import dataclass
import io
import os
from collections import deque
from pathlib import Path
import re
import selectors
import shutil
import subprocess
import sys
import time
import uuid
from typing import Dict, List, Optional, Sequence, Tuple

# Planned tests from specs/001-read-icechunk/tasks.md
PLANNED_OFFLINE_TESTS: List[Tuple[str, str, str]] = [
    ("test/sql/host.test", "T006", "Host table function acceptance (types, batches, nulls)"),
    ("test/integration/packaging_check.py", "T007", "Packaging, exports, GEOS probe, spatial loading order"),
    ("test/integration/lifecycle.py", "T013", "Lifecycle, prepared statements, access control, cancellation"),
    ("test/sql/point.test", "T016", "read_icechunk point queries, constants, describe, copy"),
    ("test/integration/storage.py", "T018", "Local HTTPS fixture tests, layout variations, cancellations"),
    ("test/sql/regions.test", "T027", "read_icechunk_regions spatial correctness vs Spatial ST_Covers"),
    ("test/integration/region_bytes.py", "T028", "Range accounting, byte verification, deduplication"),
    ("test/sql/region_errors.test", "T036", "Region errors, limits, bad geometry, error categories"),
    ("test/sql/catalog.test", "T038", "icechunk_catalog and icechunk_variables contracts and failures"),
    ("test/integration/catalog_isolation.py", "T044", "Catalog isolation, A->B->A switching, zero-request checks"),
    ("test/integration/resource_limits.py", "T045", "Concurrency, timeout, memory budget, queue cancellation"),
    ("test/sql/batch_multivar.test", "002-T010", "002 offline DESCRIBE, PREPARE, and bind-time validation"),
    ("test/integration/batch_multivar.py", "002-T010", "002 batch points, wide multivariable, reuse, and cancellation"),
    ("test/integration/l5_pushdown_and_batch.py", "L5", "Projection pushdown, multi-statistic, and read_icechunk_points"),
    ("test/integration/cache_isolation.py", "L7", "RAM meta cache, .ditl tile LRU cache, main invalidation, and tamper self-heal"),
]

PLANNED_ONLINE_TESTS: List[Tuple[str, str, str]] = [
    ("test/integration/gfs_point.py", "T017", "Public GFS forecast snapshot point benchmark"),
    ("test/integration/gfs_regions.py", "T029", "Public GFS forecast snapshot region benchmark"),
    ("test/integration/gfs_batch_multivar.py", "002-T011", "Public GFS batch points + multivariable wide benchmark"),
]

PLANNED_INTEGRATION_TESTS = {
    path
    for path, _, _ in PLANNED_OFFLINE_TESTS + PLANNED_ONLINE_TESTS
    if path.startswith("test/integration/")
}

KNOWN_ONLINE_FILENAMES = {
    "gfs_point.py",
    "gfs_regions.py",
    "gfs_batch_multivar.py",
}

ONLINE_CONTENT_PATTERNS = [
    r"#\s*@online",
    r"#\s*\[online\]",
    r"tag\s*:\s*online",
    r"pytest\.mark\.online",
    r"online\s*=\s*true",
    r"is_online\s*=\s*true",
]

CATALOG_SQL_FIXTURE_URLS = {
    "{{catalog_a_url}}": "DUCKICE_CATALOG_A_URL",
    "{{catalog_b_url}}": "DUCKICE_CATALOG_B_URL",
    "{{catalog_root_failure_url}}": "DUCKICE_CATALOG_ROOT_FAILURE_URL",
    "{{catalog_partial_failure_url}}": "DUCKICE_CATALOG_PARTIAL_FAILURE_URL",
}
# SQL tests that need a served forecast repository get these placeholders.
FORECAST_SQL_PLACEHOLDERS = ("{{repo_url}}", "{{snapshot_first}}", "{{snapshot_second}}", "{{tmp_dir}}")


@dataclass
class TestCase:
    """Represents a discovered test file."""
    path: Path
    name: str
    kind: str  # 'sql' or 'python'
    is_online: bool


@dataclass
class TestResult:
    """Represents the execution result of a single test."""
    test: TestCase
    passed: bool
    duration_sec: float
    stdout: str
    stderr: str
    error_message: Optional[str] = None


def classify_test(path: Path) -> bool:
    """Classify whether a test file is ONLINE (True) or OFFLINE (False)."""
    name_lower = path.name.lower()
    if name_lower in KNOWN_ONLINE_FILENAMES:
        return True
    if "online" in name_lower or name_lower.startswith("gfs_"):
        return True

    # Inspect file content for online markers
    try:
        content = path.read_text(encoding="utf-8", errors="ignore")
        for pat in ONLINE_CONTENT_PATTERNS:
            if re.search(pat, content, re.IGNORECASE):
                return True
    except Exception:
        pass

    return False


def discover_tests(
    repo_root: Path,
    sql_dir: Path,
    integration_dir: Path,
    pending: Optional[List[Tuple[Path, str]]] = None,
) -> List[TestCase]:
    """Discover SQL tests and explicitly planned Python integration tests.

    `pending` collects contract tests whose implementing task has not landed yet.
    """
    tests: List[TestCase] = []
    if pending is None:
        pending = []

    # 1. Discover SQL tests (*.test) in sql_dir
    if sql_dir.exists() and sql_dir.is_dir():
        for p in sorted(sql_dir.glob("*.test")):
            if p.name.startswith(("_", ".")):
                continue
            try:
                rel_name = str(p.relative_to(repo_root))
            except ValueError:
                rel_name = str(p)
            online = classify_test(p)
            tests.append(TestCase(path=p, name=rel_name, kind="sql", is_online=online))

    # 1b. Contract tests whose producer lands in a later milestone are reported
    # as PENDING (not failed and not passed) until that milestone is reached, so
    # the suite never reports green for unimplemented scenarios. The mapping is
    # by test path -> the task that implements its producer.
    PENDING_PRODUCERS: Dict[str, str] = {}
    for path, owner in PENDING_PRODUCERS.items():
        candidate = repo_root / path
        if candidate.is_file():
            pending.append((candidate, owner))

    # 2. Discover only Python integration tests planned in tasks.md.
    if integration_dir.exists() and integration_dir.is_dir():
        for p in sorted(integration_dir.rglob("*.py")):
            try:
                rel_name = p.resolve().relative_to(repo_root.resolve()).as_posix()
            except ValueError:
                continue
            if rel_name not in PLANNED_INTEGRATION_TESTS:
                continue
            online = classify_test(p)
            tests.append(TestCase(path=p, name=rel_name, kind="python", is_online=online))

    return tests


def report_zero_tests(
    mode: str,
    discovered_tests: Sequence[TestCase],
    sql_dir: Path,
    integration_dir: Path,
) -> None:
    """Report detailed diagnostic information when zero runnable tests exist."""
    offline_count = sum(1 for t in discovered_tests if not t.is_online)
    online_count = sum(1 for t in discovered_tests if t.is_online)

    print("=" * 72, file=sys.stderr)
    print("DuckIce Test Runner: ZERO RUNNABLE TESTS FOUND", file=sys.stderr)
    print("=" * 72, file=sys.stderr)
    print(f"Requested Execution Mode: {mode.upper()}", file=sys.stderr)
    print("Search Locations:", file=sys.stderr)
    print(f"  - SQL Logic Tests:         {sql_dir} (exists: {sql_dir.exists()})", file=sys.stderr)
    print(f"  - Integration Tests:       {integration_dir} (exists: {integration_dir.exists()})", file=sys.stderr)
    print("Discovered Test Files in Repository:", file=sys.stderr)
    print(f"  - Total discovered:        {len(discovered_tests)}", file=sys.stderr)
    print(f"  - Offline tests:           {offline_count}", file=sys.stderr)
    print(f"  - Online tests:            {online_count}", file=sys.stderr)
    print(f"Runnable for mode '{mode}':   0", file=sys.stderr)
    print("", file=sys.stderr)
    print("Reason:", file=sys.stderr)
    print(f"  No runnable test files matching '{mode}' mode were found.", file=sys.stderr)
    print("  DuckIce policy enforces that test targets must not report success", file=sys.stderr)
    print("  when zero runnable test scenarios exist.", file=sys.stderr)
    print("", file=sys.stderr)
    print("Planned Tests defined in specs/001-read-icechunk/tasks.md:", file=sys.stderr)
    print("  Offline Tests:", file=sys.stderr)
    for path, task_id, desc in PLANNED_OFFLINE_TESTS:
        exists_mark = "[EXISTS]" if (Path(path).exists()) else "[MISSING]"
        print(f"    - {path:<34} ({task_id}) {exists_mark} {desc}", file=sys.stderr)
    print("  Online Tests:", file=sys.stderr)
    for path, task_id, desc in PLANNED_ONLINE_TESTS:
        exists_mark = "[EXISTS]" if (Path(path).exists()) else "[MISSING]"
        print(f"    - {path:<34} ({task_id}) {exists_mark} {desc}", file=sys.stderr)
    print("=" * 72, file=sys.stderr)
    print(f"[ERROR] Cannot report success when zero runnable tests exist for '{mode}'.", file=sys.stderr)
    print("=" * 72, file=sys.stderr)


def run_python_test(
    test: TestCase,
    python_bin: str,
    env: Dict[str, str],
    timeout: float = 300.0,
) -> TestResult:
    """Execute a Python integration test in a subprocess."""
    start = time.monotonic()
    try:
        proc = subprocess.run(
            [python_bin, str(test.path.resolve())],
            env=env,
            capture_output=True,
            text=True,
            timeout=timeout,
        )
        duration = time.monotonic() - start
        passed = proc.returncode == 0
        err_msg = None if passed else f"Process exited with status {proc.returncode}"
        return TestResult(
            test=test,
            passed=passed,
            duration_sec=duration,
            stdout=proc.stdout,
            stderr=proc.stderr,
            error_message=err_msg,
        )
    except subprocess.TimeoutExpired as exc:
        duration = time.monotonic() - start
        stdout = exc.stdout if isinstance(exc.stdout, str) else (exc.stdout or b"").decode("utf-8", "replace")
        stderr = exc.stderr if isinstance(exc.stderr, str) else (exc.stderr or b"").decode("utf-8", "replace")
        return TestResult(
            test=test,
            passed=False,
            duration_sec=duration,
            stdout=stdout,
            stderr=stderr,
            error_message=f"Test timed out after {timeout:.1f}s",
        )
    except Exception as exc:
        duration = time.monotonic() - start
        return TestResult(
            test=test,
            passed=False,
            duration_sec=duration,
            stdout="",
            stderr=str(exc),
            error_message=f"Subprocess launch error: {exc}",
        )


@dataclass(frozen=True)
class SQLLogicRecord:
    """One parsed SQLLogicTest directive and its expected result."""
    line_number: int
    kind: str
    sql: str = ""
    error_regex: Optional[str] = None
    query_types: str = ""
    sort_mode: str = "nosort"
    expected_rows: Tuple[Tuple[str, ...], ...] = ()


def parse_sqllogictest(lines: Sequence[str]) -> List[SQLLogicRecord]:
    """Parse the SQLLogicTest directives supported by the CLI fallback."""
    records: List[SQLLogicRecord] = []
    index = 0

    def read_sql(start_index: int) -> Tuple[str, int]:
        sql_lines: List[str] = []
        while start_index < len(lines) and lines[start_index].strip():
            sql_lines.append(lines[start_index])
            start_index += 1
        return "\n".join(sql_lines).strip(), start_index

    while index < len(lines):
        line_number = index + 1
        directive = lines[index].strip()
        index += 1
        if not directive or directive.startswith("#"):
            continue

        if directive.startswith("require"):
            parts = directive.split()
            if len(parts) != 2 or parts[0] != "require":
                raise ValueError(f"line {line_number}: malformed require directive")
            requirement = parts[1]
            if requirement not in {"duckice", "spatial"}:
                raise ValueError(
                    f"line {line_number}: unsupported requirement '{requirement}'"
                )
            records.append(SQLLogicRecord(line_number, "require", sql=requirement))
            continue

        if directive == "statement ok":
            sql, index = read_sql(index)
            sql = sql.rstrip().removesuffix(";").rstrip()
            if not sql:
                raise ValueError(f"line {line_number}: statement ok has no SQL")
            records.append(SQLLogicRecord(line_number, "statement_ok", sql=sql))
            continue

        error_match = re.fullmatch(r"statement error(?: \[(.*)\])?", directive)
        if error_match:
            error_regex = error_match.group(1)
            if error_regex is not None:
                try:
                    re.compile(error_regex)
                except re.error as exc:
                    raise ValueError(
                        f"line {line_number}: invalid statement error regex: {exc}"
                    ) from exc
            sql, index = read_sql(index)
            sql = sql.rstrip().removesuffix(";").rstrip()
            if not sql:
                raise ValueError(f"line {line_number}: statement error has no SQL")
            records.append(SQLLogicRecord(
                line_number,
                "statement_error",
                sql=sql,
                error_regex=error_regex,
            ))
            continue

        query_match = re.fullmatch(
            r"query\s+([IRT]+)(?:\s+(nosort|rowsort|valuesort|sort))?"
            r"(?:\s+([A-Za-z0-9_.-]+))?",
            directive,
        )
        if query_match:
            query_types = query_match.group(1)
            sort_mode = query_match.group(2) or "nosort"
            if sort_mode == "sort":
                sort_mode = "rowsort"
            sql_lines: List[str] = []
            # Standard SQLLogicTest separates SQL and results with a line of
            # `----`. Accept the alternative layout where the statement ends with
            # `;` and the expected rows follow immediately, so hand-written
            # contract files do not need the separator.
            terminated_by_semicolon = False
            while index < len(lines) and lines[index].strip() != "----":
                sql_lines.append(lines[index])
                if lines[index].rstrip().endswith(";"):
                    terminated_by_semicolon = True
                    index += 1
                    break
                index += 1
            if not terminated_by_semicolon:
                if index == len(lines):
                    raise ValueError(f"line {line_number}: query is missing its ---- separator")
                index += 1
            sql = "\n".join(sql_lines).strip()
            if not sql:
                raise ValueError(f"line {line_number}: query has no SQL")
            if terminated_by_semicolon:
                sql = sql.rstrip().removesuffix(";").rstrip()

            expected_rows: List[Tuple[str, ...]] = []
            while index < len(lines) and lines[index].strip():
                expected_line = lines[index]
                if "\t" in expected_line:
                    values = expected_line.split("\t")
                elif len(query_types) == 1:
                    values = [expected_line]
                else:
                    values = expected_line.split()
                row = tuple("" if value == "(empty)" else value for value in values)
                if len(row) != len(query_types):
                    raise ValueError(
                        f"line {index + 1}: expected {len(query_types)} value(s) "
                        f"for query signature {query_types}, got {len(row)}"
                    )
                expected_rows.append(row)
                index += 1
            records.append(SQLLogicRecord(
                line_number,
                "query",
                sql=sql,
                query_types=query_types,
                sort_mode=sort_mode,
                expected_rows=tuple(expected_rows),
            ))
            continue

        raise ValueError(f"line {line_number}: unsupported SQLLogicTest directive '{directive}'")

    if not any(record.kind != "require" for record in records):
        raise ValueError("SQLLogicTest file contains no statement or query records")
    return records


def _sql_logic_diagnostic(lines: Sequence[str]) -> str:
    """Return DuckDB CLI diagnostic text from one marked record."""
    error_line = re.compile(
        r"^(?:[A-Za-z][A-Za-z0-9_]*(?: [A-Za-z][A-Za-z0-9_]*)* )?Error:",
        re.IGNORECASE,
    )
    starts = [index for index, line in enumerate(lines) if error_line.match(line.strip())]
    if not starts:
        return ""
    diagnostics: List[str] = []
    for position, start in enumerate(starts):
        end = starts[position + 1] if position + 1 < len(starts) else len(lines)
        diagnostics.extend(lines[start:end])
    return "\n".join(diagnostics).strip()


def run_sqllogictest_cli(
    test: TestCase,
    duckdb_bin: str,
    extension_path: Path,
    env: Dict[str, str],
    timeout: float = 300.0,
) -> TestResult:
    """Run SQLLogicTest records in one marked, interactive DuckDB CLI session."""
    start = time.monotonic()
    deadline = start + timeout

    if not shutil.which(duckdb_bin) and not Path(duckdb_bin).exists():
        message = f"DuckDB CLI not found at '{duckdb_bin}'."
        return TestResult(test, False, time.monotonic() - start, "", message, message)

    try:
        test_text = test.path.read_text(encoding="utf-8", errors="replace")
    except Exception as exc:
        message = f"Failed to read test file: {exc}"
        return TestResult(test, False, time.monotonic() - start, "", str(exc), message)

    if "{{repo_url}}" in test_text:
        forecast_env = {k: v for k, v in env.items() if k.startswith("DUCKICE_FORECAST_")}
        for placeholder, env_name in zip(
            FORECAST_SQL_PLACEHOLDERS,
            ("DUCKICE_FORECAST_REPO_URL", "DUCKICE_FORECAST_SNAPSHOT_FIRST", "DUCKICE_FORECAST_SNAPSHOT_SECOND", "DUCKICE_FORECAST_TMP_DIR"),
        ):
            value = forecast_env.get(env_name, env.get(env_name, "")).strip()
            if not value:
                message = f"Forecast SQL placeholder {placeholder} requires {env_name}; run through the offline runner."
                return TestResult(test, False, time.monotonic() - start, "", message, message)
            test_text = test_text.replace(placeholder, value)
    if "{{catalog_" in test_text:
        for placeholder, env_name in CATALOG_SQL_FIXTURE_URLS.items():
            if placeholder not in test_text:
                continue
            fixture_url = env.get(env_name, "").strip()
            if not fixture_url.startswith("https://127.0.0.1:"):
                message = (
                    f"Catalog SQL placeholder {placeholder} requires an injected loopback HTTPS URL; "
                    f"{env_name} is missing or invalid."
                )
                return TestResult(test, False, time.monotonic() - start, "", message, message)
            test_text = test_text.replace(placeholder, fixture_url)
        unresolved = re.search(r"\{\{catalog_[^{}]+\}\}", test_text)
        if unresolved:
            message = f"Unresolved catalog SQL fixture placeholder: {unresolved.group(0)}"
            return TestResult(test, False, time.monotonic() - start, "", message, message)

    try:
        records = parse_sqllogictest(test_text.splitlines())
    except ValueError as exc:
        message = f"Invalid SQLLogicTest: {exc}"
        return TestResult(test, False, time.monotonic() - start, "", message, message)

    for record in records:
        if record.kind == "require" and record.sql == "duckice" and not extension_path.exists():
            message = f"Required extension artifact missing: {extension_path}"
            return TestResult(test, False, time.monotonic() - start, "", message, message)

    command = [
        duckdb_bin,
        "-unsigned",
        "-batch",
        "-csv",
        "-noheader",
        "-init",
        "/dev/null",
        ":memory:",
    ]
    try:
        process = subprocess.Popen(
            command,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            bufsize=0,
            env=env,
        )
    except Exception as exc:
        message = f"DuckDB CLI launch error: {exc}"
        return TestResult(test, False, time.monotonic() - start, "", str(exc), message)

    assert process.stdin is not None
    assert process.stdout is not None
    assert process.stderr is not None
    selector = selectors.DefaultSelector()
    stream_buffers = {"stdout": bytearray(), "stderr": bytearray()}
    pending_stdout = deque()
    output_lines: List[str] = []
    error_lines: List[str] = []
    closed_streams = set()

    for stream_name, stream in (("stdout", process.stdout), ("stderr", process.stderr)):
        os.set_blocking(stream.fileno(), False)
        selector.register(stream, selectors.EVENT_READ, stream_name)

    active_record = "DuckDB CLI startup"
    expected_error_count = 0

    def captured_output() -> str:
        return "\n".join(output_lines + error_lines)

    def add_stream_line(stream_name: str, raw_line: bytes) -> None:
        line = raw_line.decode("utf-8", "replace").rstrip("\r")
        if stream_name == "stdout":
            output_lines.append(line)
            pending_stdout.append(line)
        else:
            error_lines.append(line)

    def read_ready_streams(wait: float) -> bool:
        events = selector.select(wait)
        for key, _ in events:
            stream_name = key.data
            stream = key.fileobj
            buffer = stream_buffers[stream_name]
            while True:
                try:
                    chunk = os.read(stream.fileno(), 65536)
                except BlockingIOError:
                    break
                if not chunk:
                    if buffer:
                        add_stream_line(stream_name, bytes(buffer))
                        buffer.clear()
                    selector.unregister(stream)
                    closed_streams.add(stream_name)
                    break
                buffer.extend(chunk)
                while True:
                    newline = buffer.find(b"\n")
                    if newline < 0:
                        break
                    add_stream_line(stream_name, bytes(buffer[:newline]))
                    del buffer[: newline + 1]
        return bool(events)

    def stop_process() -> None:
        try:
            if not process.stdin.closed:
                process.stdin.close()
        except (BrokenPipeError, OSError):
            pass
        if process.poll() is None:
            try:
                process.terminate()
                process.wait(timeout=0.5)
            except subprocess.TimeoutExpired:
                process.kill()
                try:
                    process.wait(timeout=1.0)
                except subprocess.TimeoutExpired:
                    pass
        while selector.get_map() and read_ready_streams(0):
            pass
        selector.close()
        process.stdout.close()
        process.stderr.close()

    def failed(message: str, stderr: str = "") -> TestResult:
        stop_process()
        return TestResult(
            test=test,
            passed=False,
            duration_sec=time.monotonic() - start,
            stdout=captured_output(),
            stderr=stderr,
            error_message=message,
        )

    def next_output_line() -> str:
        while not pending_stdout:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError
            if "stdout" in closed_streams:
                raise RuntimeError("DuckDB CLI exited before the record end marker")
            if not read_ready_streams(remaining):
                raise TimeoutError
        return pending_stdout.popleft()

    def execute_action(sql: str) -> Tuple[List[str], List[str]]:
        if time.monotonic() >= deadline:
            raise TimeoutError
        marker_id = uuid.uuid4().hex
        begin_marker = f"__DUCKICE_{marker_id}_BEGIN__"
        end_marker = f"__DUCKICE_{marker_id}_END__"
        payload_lines = [f"SELECT '{begin_marker}';"]
        if sql.strip():
            payload_lines.extend((sql.rstrip(), ";"))
        payload_lines.append(f"SELECT '{end_marker}';")
        stderr_start = len(error_lines)
        process.stdin.write(("\n".join(payload_lines) + "\n").encode("utf-8"))
        process.stdin.flush()

        seen_begin = False
        record_output: List[str] = []
        while True:
            line = next_output_line()
            if not seen_begin:
                if line == begin_marker:
                    seen_begin = True
                continue
            if line == end_marker:
                while read_ready_streams(0):
                    pass
                return record_output, error_lines[stderr_start:]
            record_output.append(line)

    try:
        if extension_path.exists():
            active_record = "loading DuckIce extension"
            escaped_path = str(extension_path.resolve()).replace("'", "''")
            _, init_errors = execute_action(f"LOAD '{escaped_path}';")
            diagnostic = _sql_logic_diagnostic(init_errors)
            if diagnostic:
                return failed(f"DuckDB CLI could not load extension: {diagnostic}")

        for record in records:
            active_record = f"line {record.line_number} ({record.kind})"
            if record.kind == "require":
                sql = "LOAD spatial;" if record.sql == "spatial" else ""
                _, record_errors = execute_action(sql)
                diagnostic = _sql_logic_diagnostic(record_errors)
                if diagnostic:
                    return failed(
                        f"require {record.sql} failed at line {record.line_number}: {diagnostic}"
                    )
                continue

            record_output, record_errors = execute_action(record.sql)
            diagnostic = _sql_logic_diagnostic(record_errors)

            if record.kind == "statement_ok":
                if diagnostic:
                    return failed(
                        f"'statement ok' failed at line {record.line_number}: {diagnostic}\n"
                        f"SQL: {record.sql}"
                    )
                continue

            if record.kind == "statement_error":
                if not diagnostic:
                    return failed(
                        f"'statement error' succeeded unexpectedly at line {record.line_number}:\n"
                        f"SQL: {record.sql}"
                    )
                if record.error_regex is not None and not re.search(record.error_regex, diagnostic):
                    return failed(
                        f"'statement error' diagnostic did not match /{record.error_regex}/ "
                        f"at line {record.line_number}:\n{diagnostic}"
                    )
                expected_error_count += 1
                continue

            if diagnostic:
                return failed(
                    f"'query' execution failed at line {record.line_number}: {diagnostic}\n"
                    f"SQL: {record.sql}"
                )

            try:
                csv_output = "".join(line + "\n" for line in record_output)
                actual_rows = list(csv.reader(io.StringIO(csv_output, newline=""), strict=True))
            except csv.Error as exc:
                return failed(
                    f"Could not decode CSV query output at line {record.line_number}: {exc}"
                )
            if len(record.query_types) == 1:
                actual_rows = [[""] if row == [] else row for row in actual_rows]
            wrong_width = next(
                (row for row in actual_rows if len(row) != len(record.query_types)),
                None,
            )
            if wrong_width is not None:
                return failed(
                    f"'query' returned {len(wrong_width)} column(s), expected "
                    f"{len(record.query_types)} for signature {record.query_types} at "
                    f"line {record.line_number}: {wrong_width!r}"
                )

            if record.sort_mode == "rowsort":
                expected_result = sorted(record.expected_rows)
                actual_result = sorted(tuple(row) for row in actual_rows)
            elif record.sort_mode == "valuesort":
                expected_result = sorted(value for row in record.expected_rows for value in row)
                actual_result = sorted(value for row in actual_rows for value in row)
            else:
                expected_result = list(record.expected_rows)
                actual_result = [tuple(row) for row in actual_rows]

            if actual_result != expected_result:
                return failed(
                    f"'query' result mismatch at line {record.line_number} "
                    f"(signature {record.query_types}, {record.sort_mode}):\n"
                    f"Expected: {expected_result!r}\nActual:   {actual_result!r}"
                )

        if process.stdin is not None and not process.stdin.closed:
            process.stdin.close()
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError
        try:
            return_code = process.wait(timeout=remaining)
        except subprocess.TimeoutExpired as exc:
            raise TimeoutError from exc
        while selector.get_map():
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError
            if not read_ready_streams(remaining):
                raise TimeoutError
        selector.close()
        process.stdout.close()
        process.stderr.close()

        if return_code != 0 and (expected_error_count == 0 or return_code != 1):
            return failed(f"DuckDB CLI exited with status {return_code}")
        return TestResult(
            test=test,
            passed=True,
            duration_sec=time.monotonic() - start,
            stdout=captured_output(),
            stderr="",
        )
    except TimeoutError:
        return failed(
            f"SQLLogicTest timed out after {timeout:.1f}s while running {active_record}"
        )
    except Exception as exc:
        return failed(
            f"DuckDB CLI execution failed while running {active_record}: {exc}",
            stderr=str(exc),
        )


def run_sql_test(
    test: TestCase,
    duckdb_bin: str,
    unittest_bin: Optional[str],
    extension_path: Path,
    env: Dict[str, str],
    timeout: float = 300.0,
) -> TestResult:
    """Execute a SQLLogicTest via unittest binary or fallback CLI interpreter."""
    start = time.monotonic()
    if test.name in ("test/sql/point.test", "test/sql/region_errors.test", "test/sql/regions.test"):
        fixtures_dir = test.path.resolve().parents[1] / "fixtures"
        sys.path.insert(0, str(fixtures_dir))
        temp_dir = Path(env.get("TEST_TMPDIR", "/tmp")) / f"forecast-{uuid.uuid4().hex}"
        temp_dir.mkdir(parents=True, exist_ok=True)
        try:
            import json as _json

            import forecast as forecast_fixture  # type: ignore
            from https_server import HttpsServer  # type: ignore

            generated = fixtures_dir / "generated" / "forecast"
            if not (generated / "manifest.json").is_file():
                forecast_fixture.build_repository(generated)
            manifest = _json.loads((generated / "manifest.json").read_text())
            repo_dir = generated / manifest["repository"]
            objects = {
                str(path.relative_to(repo_dir)): path.read_bytes()
                for path in repo_dir.rglob("*")
                if path.is_file()
            }
            with HttpsServer(objects) as server:
                fixture_env = env.copy()
                fixture_env.update(
                    {
                        "DUCKICE_FORECAST_REPO_URL": server.base_url + "/objects",
                        "DUCKICE_FORECAST_SNAPSHOT_FIRST": manifest["snapshot_ids"]["first"],
                        "DUCKICE_FORECAST_SNAPSHOT_SECOND": manifest["snapshot_ids"]["second"],
                        "DUCKICE_FORECAST_TMP_DIR": str(temp_dir),
                        "ICECHUNK_TLS_CA_FILE": str(server.ca_certificate_path),
                    }
                )
                return run_sqllogictest_cli(
                    test=test,
                    duckdb_bin=duckdb_bin,
                    extension_path=extension_path,
                    env=fixture_env,
                    timeout=timeout,
                )
        except Exception as exc:
            message = f"Could not run forecast fixture: {exc}"
            return TestResult(test, False, time.monotonic() - start, "", str(exc), message)
        finally:
            shutil.rmtree(temp_dir, ignore_errors=True)

    if test.name == "test/sql/catalog.test":
        fixtures_dir = test.path.resolve().parents[1] / "fixtures"
        sys.path.insert(0, str(fixtures_dir))
        try:
            from catalogs import DualCatalogFixture

            with DualCatalogFixture() as fixture:
                fixture_env = env.copy()
                fixture_env.update(
                    {
                        "DUCKICE_CATALOG_A_URL": fixture.catalog_a_url,
                        "DUCKICE_CATALOG_B_URL": fixture.catalog_b_url,
                        "DUCKICE_CATALOG_ROOT_FAILURE_URL": fixture.catalog_root_failure_url,
                        "DUCKICE_CATALOG_PARTIAL_FAILURE_URL": fixture.catalog_partial_failure_url,
                        "ICECHUNK_TLS_CA_FILE": str(fixture.ca_certificate_path),
                    }
                )
                return run_sqllogictest_cli(
                    test=test,
                    duckdb_bin=duckdb_bin,
                    extension_path=extension_path,
                    env=fixture_env,
                    timeout=timeout,
                )
        except Exception as exc:
            message = f"Could not start local HTTPS catalog fixture: {exc}"
            return TestResult(test, False, time.monotonic() - start, "", str(exc), message)

    if unittest_bin and (shutil.which(unittest_bin) or Path(unittest_bin).exists()):
        start = time.monotonic()
        try:
            proc = subprocess.run(
                [unittest_bin, str(test.path.resolve())],
                env=env,
                capture_output=True,
                text=True,
                timeout=timeout,
            )
            duration = time.monotonic() - start
            passed = proc.returncode == 0
            err_msg = None if passed else f"unittest exited with return code {proc.returncode}"
            return TestResult(
                test=test,
                passed=passed,
                duration_sec=duration,
                stdout=proc.stdout,
                stderr=proc.stderr,
                error_message=err_msg,
            )
        except Exception as exc:
            duration = time.monotonic() - start
            return TestResult(
                test=test,
                passed=False,
                duration_sec=duration,
                stdout="",
                stderr=str(exc),
                error_message=f"unittest invocation error: {exc}",
            )

    return run_sqllogictest_cli(
        test=test,
        duckdb_bin=duckdb_bin,
        extension_path=extension_path,
        env=env,
        timeout=timeout,
    )


def parse_args() -> argparse.Namespace:
    """Parse command line arguments."""
    parser = argparse.ArgumentParser(
        description="DuckIce Test Runner (Offline & Online Test Coordinator)",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument(
        "--mode",
        choices=["offline", "online", "all"],
        default="offline",
        help="Test execution mode: offline (local fixtures only), online (public benchmarks), or all",
    )
    parser.add_argument(
        "--build-dir",
        default=os.environ.get("BUILD_DIR", "build/release"),
        help="Path to build output directory (supports independent BUILD_DIR)",
    )
    parser.add_argument(
        "--cargo-target-dir",
        default=os.environ.get("CARGO_TARGET_DIR", "target"),
        help="Path to Cargo target directory (supports independent CARGO_TARGET_DIR)",
    )
    parser.add_argument(
        "--temp-dir",
        default=os.environ.get("TEST_TMPDIR", None),
        help="Temporary directory for test execution (defaults to <build-dir>/test_tmp)",
    )
    parser.add_argument(
        "--extension",
        default=os.environ.get("DUCKICE_EXTENSION", None),
        help="Path to duckice.duckdb_extension artifact (defaults to <build-dir>/duckice.duckdb_extension)",
    )
    parser.add_argument(
        "--sql-dir",
        default="test/sql",
        help="Directory containing SQLLogicTests (*.test)",
    )
    parser.add_argument(
        "--integration-dir",
        default="test/integration",
        help="Directory containing Python integration tests (*.py)",
    )
    parser.add_argument(
        "--fixtures-dir",
        default="test/fixtures",
        help="Directory containing test fixtures and mock services",
    )
    parser.add_argument(
        "--duckdb-bin",
        default=os.environ.get("DUCKDB_BIN", "duckdb"),
        help="Path to DuckDB CLI binary",
    )
    parser.add_argument(
        "--python-bin",
        default=sys.executable,
        help="Path to Python interpreter for running integration tests",
    )
    parser.add_argument(
        "--test-extension",
        default=os.environ.get("DUCKICE_TEST_EXTENSION", None),
        help="Path to the test-only extension (probes enabled) used by offline tests",
    )
    parser.add_argument(
        "--unittest-bin",
        default=os.environ.get("DUCKDB_UNITTEST_BIN", None),
        help="Optional path to DuckDB SQLLogicTest unittest executable",
    )
    parser.add_argument(
        "--filter",
        "-k",
        default=None,
        help="Filter test names matching substring or regex pattern",
    )
    parser.add_argument(
        "--list",
        action="store_true",
        help="List discovered tests without executing them",
    )
    parser.add_argument(
        "--verbose",
        "-v",
        action="store_true",
        help="Print verbose test execution output",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()

    repo_root = Path.cwd().resolve()
    build_dir = Path(args.build_dir).resolve()
    cargo_target_dir = Path(args.cargo_target_dir).resolve()

    temp_dir_path = Path(args.temp_dir) if args.temp_dir else (build_dir / "test_tmp")
    temp_dir = temp_dir_path.resolve()
    temp_dir.mkdir(parents=True, exist_ok=True)

    extension_path = (
        Path(args.extension).resolve()
        if args.extension
        else (build_dir / "duckice.duckdb_extension")
    )
    test_extension_path = (
        Path(args.test_extension).resolve()
        if args.test_extension
        else (repo_root / "build" / "test" / "duckice.duckdb_extension")
    )

    sql_dir = (repo_root / args.sql_dir).resolve()
    integration_dir = (repo_root / args.integration_dir).resolve()
    fixtures_dir = (repo_root / args.fixtures_dir).resolve()

    # Discover tests
    pending_contracts: List[Tuple[Path, str]] = []
    discovered = discover_tests(repo_root, sql_dir, integration_dir, pending_contracts)

    # Filter by mode
    if args.mode == "offline":
        runnable = [t for t in discovered if not t.is_online]
    elif args.mode == "online":
        runnable = [t for t in discovered if t.is_online]
    else:  # all
        runnable = list(discovered)

    # Contract tests without a producer are neither run nor counted as green.
    pending_paths = {path.resolve() for path, _ in pending_contracts}
    runnable = [t for t in runnable if t.path.resolve() not in pending_paths]

    # Apply name filter if requested
    if args.filter:
        pattern = re.compile(args.filter)
        runnable = [t for t in runnable if pattern.search(t.name)]
        pending_contracts = [
            (path, owner) for path, owner in pending_contracts if pattern.search(str(path.relative_to(repo_root)))
        ]

    # Check for zero runnable tests
    if not runnable:
        report_zero_tests(args.mode, discovered, sql_dir, integration_dir)
        return 1

    # List mode
    if args.list:
        print(f"Discovered {len(runnable)} test(s) for mode '{args.mode}':")
        for t in runnable:
            cat = "ONLINE" if t.is_online else "OFFLINE"
            print(f"  [{cat}] [{t.kind.upper()}] {t.name}")
        for path, owner in pending_contracts:
            print(f"  [PENDING] {path.relative_to(repo_root)} (waiting for {owner})")
        return 0

    # Print execution header
    print("=" * 72)
    print("DuckIce Test Suite")
    print("=" * 72)
    print(f"Execution Mode:       {args.mode.upper()}")
    print(f"Build Directory:      {build_dir}")
    print(f"Cargo Target Dir:     {cargo_target_dir}")
    print(f"Test Temp Directory:  {temp_dir}")
    print(f"Extension Artifact:   {extension_path} (exists: {extension_path.exists()})")
    print(f"DuckDB CLI:           {args.duckdb_bin}")
    print(f"Python Interpreter:   {args.python_bin}")
    print(f"Tests Scheduled:      {len(runnable)}")
    print("=" * 72)

    # Prepare environment for test child processes
    env = os.environ.copy()
    env["BUILD_DIR"] = str(build_dir)
    env["CARGO_TARGET_DIR"] = str(cargo_target_dir)
    env["TEST_TMPDIR"] = str(temp_dir)
    env["TMPDIR"] = str(temp_dir)
    env["DUCKICE_EXTENSION"] = str(extension_path)
    env["DUCKICE_TEST_MODE"] = args.mode
    env["DUCKDB_BIN"] = str(args.duckdb_bin)
    # T012: offline runs use the test-only extension (with M0 probes) when it
    # has been built; the release artifact is still what packaging_check.py verifies.
    test_artifact = Path(args.test_extension) if args.test_extension else (repo_root / "build" / "test" / "duckice.duckdb_extension")
    if args.mode != "online" and test_artifact.is_file():
        env["DUCKICE_TEST_EXTENSION"] = str(test_artifact.resolve())

    pythonpath_entries = [
        str(repo_root),
        str(repo_root / "test"),
        str(fixtures_dir),
    ]
    if "PYTHONPATH" in env and env["PYTHONPATH"]:
        pythonpath_entries.append(env["PYTHONPATH"])
    env["PYTHONPATH"] = os.pathsep.join(pythonpath_entries)

    suite_start = time.monotonic()
    results: List[TestResult] = []

    for test in runnable:
        cat_tag = "ONLINE " if test.is_online else "OFFLINE"
        kind_tag = test.kind.upper()
        header = f"[{cat_tag}] [{kind_tag:<6}] {test.name}"

        if args.verbose:
            print(f"Running: {header} ...")

        # SQLLogicTests exercise test-only table functions, so they load the
        # test artifact when one exists; Python tests receive both paths.
        active_extension = test_extension_path if (test.kind == "sql" and test_extension_path.is_file()) else extension_path
        if test.kind == "python":
            res = run_python_test(
                test=test,
                python_bin=args.python_bin,
                env=env,
                timeout=900.0 if test.is_online else 300.0,
            )
        else:  # sql
            res = run_sql_test(
                test=test,
                duckdb_bin=args.duckdb_bin,
                unittest_bin=args.unittest_bin,
                extension_path=active_extension,
                env=env,
            )
        results.append(res)

        status_str = "PASS" if res.passed else "FAIL"
        print(f"[{status_str}] {header} ({res.duration_sec:.2f}s)")

        if not res.passed:
            print("-" * 72, file=sys.stderr)
            print(f"FAILURE DETAILS: {test.name}", file=sys.stderr)
            if res.error_message:
                print(f"Reason: {res.error_message}", file=sys.stderr)
            if res.stdout.strip():
                print("--- Captured STDOUT ---", file=sys.stderr)
                print(res.stdout.strip(), file=sys.stderr)
            if res.stderr.strip():
                print("--- Captured STDERR ---", file=sys.stderr)
                print(res.stderr.strip(), file=sys.stderr)
            print("-" * 72, file=sys.stderr)
        elif args.verbose and res.stdout.strip():
            print("--- Captured STDOUT ---")
            print(res.stdout.strip())

    total_duration = time.monotonic() - suite_start
    passed_count = sum(1 for r in results if r.passed)
    failed_count = sum(1 for r in results if not r.passed)

    print("=" * 72)
    print(f"DuckIce Test Suite Summary (Mode: {args.mode.upper()})")
    print("=" * 72)
    print(f"Total Tests Executed: {len(results)}")
    print(f"Passed:               {passed_count}")
    print(f"Failed:               {failed_count}")
    print(f"Elapsed Time:         {total_duration:.2f}s")

    for path, owner in pending_contracts:
        print(f"[PENDING] {path.relative_to(repo_root)}: contract test not run, producer lands in {owner}")
    if failed_count > 0:
        print("Failed Tests:")
        for r in results:
            if not r.passed:
                print(f"  - {r.test.name} ({r.error_message or 'Failed'})")
        print("=" * 72)
        print("[RESULT] Suite run finished with FAILURES.")
        return 1

    print("=" * 72)
    print("[RESULT] All executed tests PASSED.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
