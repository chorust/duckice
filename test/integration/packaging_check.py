#!/usr/bin/env python3
"""Verify DuckIce release packaging and optional test-only FFI probes.

T007/T012 probe contract:

* ``duckice_test_https(url VARCHAR)`` is a table function returning exactly
  one ``marker VARCHAR`` column and one row containing the HTTPS response's
  random marker.
* ``duckice_test_geos(wkb BLOB)`` is a table function returning exactly one
  ``result VARCHAR`` column and one row. ``result`` is JSON with this shape::

      {"geos_version":"3.14.1","covers":{"inside":true,
      "boundary":true,"outside":false}}

  The version is the version reported by the loaded GEOS library, not a
  hard-coded test value. The three booleans are prepared ``covers`` results
  for points inside, on the boundary, and outside the supplied polygon.

The release artifact is always checked. Test-build checks are skipped with a
clear reason when their local prerequisites are absent. This script never
installs extensions and only calls the HTTPS probe for a supplied loopback
HTTPS URL.
"""

from __future__ import annotations

import csv
import ipaddress
import io
import json
import os
from pathlib import Path
import re
import shutil
import struct
import subprocess
import sys
from typing import Optional
from urllib.parse import urlsplit


REPO_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_RELEASE_ARTIFACT = REPO_ROOT / "build" / "release" / "extension" / "duckice" / "duckice.duckdb_extension"
EXPECTED_DUCKDB_VERSION = os.environ.get("DUCKICE_EXPECTED_DUCKDB_VERSION", "v1.5.5")
EXPECTED_DUCKDB_PLATFORM = os.environ.get("DUCKICE_EXPECTED_DUCKDB_PLATFORM", "linux_arm64")
EXPECTED_EXTENSION_VERSION = {"0.4.5", "v0.4.5"}
DUCKICE_INIT_SYMBOL = "duckice_duckdb_cpp_init"
PROBE_NAMES = ("duckice_test_https", "duckice_test_geos")
COMMAND_TIMEOUT_SECONDS = 60


class PackagingFailure(RuntimeError):
    """A required packaging assertion failed."""


def say(message: str) -> None:
    print(message, flush=True)


def sql_string(value: str) -> str:
    """Return a SQL string literal, escaping embedded single quotes."""
    return "'" + value.replace("'", "''") + "'"


def command_description(args: list[str]) -> str:
    """Describe a subprocess command without exposing SQL arguments or URLs."""
    safe_args = list(args)
    if "-c" in safe_args:
        query_index = safe_args.index("-c") + 1
        if query_index < len(safe_args):
            safe_args[query_index] = "<SQL>"
    return " ".join(safe_args)


def text_output(value: object) -> str:
    if value is None:
        return ""
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")
    return str(value)


def run_process(args: list[str], purpose: str, timeout: int = COMMAND_TIMEOUT_SECONDS) -> subprocess.CompletedProcess[str]:
    try:
        completed = subprocess.run(
            args,
            check=False,
            capture_output=True,
            text=True,
            timeout=timeout,
        )
    except subprocess.TimeoutExpired as exc:
        raise PackagingFailure(
            f"{purpose} timed out after {timeout}s.\n"
            f"Command: {command_description(args)}\n"
            f"stdout:\n{text_output(exc.stdout)}\n"
            f"stderr:\n{text_output(exc.stderr)}"
        ) from exc
    except OSError as exc:
        raise PackagingFailure(
            f"Could not run {purpose}.\n"
            f"Command: {command_description(args)}\n"
            f"Reason: {exc}"
        ) from exc
    return completed


def require_success(completed: subprocess.CompletedProcess[str], purpose: str, args: list[str]) -> None:
    if completed.returncode == 0:
        return
    raise PackagingFailure(
        f"{purpose} failed with exit code {completed.returncode}.\n"
        f"Command: {command_description(args)}\n"
        f"stdout:\n{completed.stdout.strip() or '(empty)'}\n"
        f"stderr:\n{completed.stderr.strip() or '(empty)'}"
    )


def resolve_cli() -> str:
    configured = os.environ.get("DUCKDB_BIN", "duckdb").strip()
    if not configured:
        raise PackagingFailure("DUCKDB_BIN is set to an empty value; provide the matching DuckDB CLI.")
    cli = shutil.which(configured)
    if cli is None:
        candidate = Path(configured).expanduser()
        if candidate.is_file() and os.access(candidate, os.X_OK):
            cli = str(candidate.resolve())
    if cli is None:
        raise PackagingFailure(
            f"DuckDB CLI not found: DUCKDB_BIN={configured!r}. "
            "Set DUCKDB_BIN to the executable matching the extension build."
        )
    return str(Path(cli).resolve())


def resolve_project_path(value: str) -> Path:
    path = Path(value).expanduser()
    if not path.is_absolute():
        path = REPO_ROOT / path
    return path.resolve()


def get_rows(stdout: str) -> list[list[str]]:
    try:
        return list(csv.reader(io.StringIO(stdout, newline="")))
    except csv.Error as exc:
        raise PackagingFailure(f"Could not parse DuckDB CSV output: {exc}\nOutput:\n{stdout}") from exc


def run_sql(cli: str, sql: str, purpose: str) -> list[list[str]]:
    args = [
        cli,
        "-unsigned",
        "-no-init",
        "-bail",
        "-csv",
        "-noheader",
        "-c",
        sql,
        ":memory:",
    ]
    completed = run_process(args, purpose)
    require_success(completed, purpose, args)
    return get_rows(completed.stdout)


def inspect_cli(cli: str) -> tuple[str, str]:
    rows = run_sql(
        cli,
        "SET autoinstall_known_extensions = false; "
        "SET autoload_known_extensions = false; "
        "SELECT version(); PRAGMA platform;",
        "reading DuckDB CLI version and platform",
    )
    if len(rows) != 2 or any(len(row) != 1 for row in rows):
        raise PackagingFailure(f"Unexpected DuckDB version/platform output: {rows!r}")
    version, platform = rows[0][0], rows[1][0]
    if version != EXPECTED_DUCKDB_VERSION:
        raise PackagingFailure(
            f"DUCKDB_BIN reports {version!r}; packaging requires {EXPECTED_DUCKDB_VERSION}."
        )
    if platform != EXPECTED_DUCKDB_PLATFORM:
        raise PackagingFailure(
            f"DUCKDB_BIN reports platform {platform!r}; packaging requires {EXPECTED_DUCKDB_PLATFORM}."
        )
    return version, platform


def get_public_symbols(artifact: Path) -> list[str]:
    nm = shutil.which("nm") or shutil.which("llvm-nm")
    if nm is None:
        raise PackagingFailure("Cannot inspect the release dynamic symbol table: neither nm nor llvm-nm is installed.")
    is_macos = sys.platform == "darwin"
    flags = ["-g", "-U"] if is_macos else ["-D", "-g", "--defined-only"]
    args = [nm, *flags, str(artifact)]
    completed = run_process(args, "reading release dynamic symbols", timeout=30)
    require_success(completed, "reading release dynamic symbols", args)
    symbols = set()
    for line in completed.stdout.splitlines():
        fields = line.split()
        if len(fields) >= 2:
            symbol = fields[-1].removeprefix("_") if is_macos else fields[-1].split("@@", 1)[0]
            if symbol:
                symbols.add(symbol)
    return sorted(symbols)


def validate_release_symbols(artifact: Path) -> list[str]:
    symbols = get_public_symbols(artifact)
    actual = set(symbols)
    expected = {DUCKICE_INIT_SYMBOL}
    forbidden_probes = sorted(name for name in PROBE_NAMES if name in actual)
    missing = sorted(expected - actual)
    unexpected = sorted(actual - expected)
    if missing or unexpected or forbidden_probes:
        raise PackagingFailure(
            "Release dynamic symbol table does not match the public extension ABI.\n"
            f"Required entry point: {DUCKICE_INIT_SYMBOL}\n"
            f"Missing symbols: {missing or 'none'}\n"
            f"Unexpected public symbols ({len(unexpected)}): {unexpected or 'none'}\n"
            f"Test probe symbols exported: {forbidden_probes or 'none'}\n"
            f"All defined dynamic symbols ({len(symbols)}): {symbols}"
        )
    say(f"[PASS] release dynamic symbol table exports only {DUCKICE_INIT_SYMBOL}")
    return symbols


def validate_release_metadata(cli: str, artifact: Path) -> str:
    sql = (
        "SET autoinstall_known_extensions = false; "
        "SET autoload_known_extensions = false; "
        f"LOAD {sql_string(str(artifact))}; "
        "SELECT extension_name, loaded, extension_version, install_path "
        "FROM duckdb_extensions() WHERE extension_name = 'duckice';"
    )
    rows = run_sql(cli, sql, "loading release artifact and reading its metadata")
    if len(rows) != 1 or len(rows[0]) != 4:
        raise PackagingFailure(
            "DuckDB did not report exactly one duckice metadata row after loading the release artifact.\n"
            f"Rows: {rows!r}"
        )
    name, loaded, extension_version, install_path = rows[0]
    if name != "duckice" or loaded.lower() != "true":
        raise PackagingFailure(f"Unexpected release extension metadata row: {rows[0]!r}")
    if extension_version not in EXPECTED_EXTENSION_VERSION:
        raise PackagingFailure(
            f"Release extension_version is {extension_version!r}; expected one of "
            f"{', '.join(sorted(EXPECTED_EXTENSION_VERSION))} from extension_config.cmake."
        )
    # For an explicit LOAD of a custom extension file, DuckDB 1.5.5 reports
    # an empty install_path in duckdb_extensions(); the successful LOAD above
    # establishes which artifact was inspected. If DuckDB provides a path,
    # require it to match the requested file.
    if install_path and Path(install_path).resolve() != artifact:
        raise PackagingFailure(
            "DuckDB metadata identifies a different release artifact.\n"
            f"Requested: {artifact}\nReported: {install_path!r}"
        )
    say(
        "[PASS] release metadata accepted by matching DuckDB CLI: "
        f"extension_version={extension_version}, path={install_path}"
    )
    return extension_version


def validate_release_probe_absence(cli: str, artifact: Path) -> None:
    names = ", ".join(sql_string(name) for name in PROBE_NAMES)
    release_setup = (
        "SET autoinstall_known_extensions = false; "
        "SET autoload_known_extensions = false; "
        f"LOAD {sql_string(str(artifact))}; "
    )
    rows = run_sql(
        cli,
        release_setup
        + "SELECT count(*) FROM duckdb_functions() "
        + f"WHERE function_name IN ({names});",
        "checking release function catalog for test probes",
    )
    if rows != [["0"]]:
        raise PackagingFailure(f"Release function catalog contains test probe registrations: {rows!r}")

    missing_error = re.compile(r"(?:does not exist|not found|not registered|could not)", re.IGNORECASE)
    calls = (
        ("duckice_test_https", "SELECT marker FROM duckice_test_https(NULL::VARCHAR);"),
        ("duckice_test_geos", "SELECT result FROM duckice_test_geos(NULL::BLOB);"),
    )
    for name, query in calls:
        args = [
            cli,
            "-unsigned",
            "-no-init",
            "-bail",
            "-csv",
            "-noheader",
            "-c",
            release_setup + query,
            ":memory:",
        ]
        completed = run_process(args, f"calling missing release function {name}")
        diagnostic = f"{completed.stdout}\n{completed.stderr}"
        if completed.returncode == 0:
            raise PackagingFailure(f"Release unexpectedly registered {name}; call returned successfully.")
        if name.lower() not in diagnostic.lower() or not missing_error.search(diagnostic):
            raise PackagingFailure(
                f"Release call to {name} failed for a reason other than an unregistered function.\n"
                f"stdout:\n{completed.stdout.strip() or '(empty)'}\n"
                f"stderr:\n{completed.stderr.strip() or '(empty)'}"
            )
        say(f"[PASS] release call to {name} reports that the function is not registered")


def configured_release_artifact() -> Path:
    configured = os.environ.get("DUCKICE_EXTENSION", "").strip()
    artifact = resolve_project_path(configured) if configured else DEFAULT_RELEASE_ARTIFACT.resolve()
    if not artifact.is_file():
        source = "DUCKICE_EXTENSION" if configured else "the default build path"
        raise PackagingFailure(
            f"Required release artifact is missing at {artifact} ({source}). "
            "Build it with make release or set DUCKICE_EXTENSION."
        )
    return artifact


def configured_test_artifact() -> Optional[Path]:
    configured = os.environ.get("DUCKICE_TEST_EXTENSION", "").strip()
    if not configured:
        return None
    artifact = resolve_project_path(configured)
    if not artifact.is_file():
        raise PackagingFailure(
            f"DUCKICE_TEST_EXTENSION was supplied but the artifact does not exist: {artifact}"
        )
    return artifact


def installed_spatial_path(cli: str) -> tuple[Optional[Path], str]:
    rows = run_sql(
        cli,
        "SET autoinstall_known_extensions = false; "
        "SET autoload_known_extensions = false; "
        "SELECT installed, install_path FROM duckdb_extensions() "
        "WHERE extension_name = 'spatial';",
        "checking for an already-installed spatial extension",
    )
    if len(rows) != 1 or len(rows[0]) != 2:
        return None, "DuckDB reports no installed spatial extension for this CLI."
    installed, install_path = rows[0]
    if installed.lower() != "true" or not install_path:
        return None, "spatial is not already installed for this DuckDB CLI."
    path = Path(install_path).expanduser().resolve()
    if not path.is_file():
        return None, f"DuckDB reports spatial at {path}, but that local file is missing."
    return path, str(path)


def loopback_https_url(value: str) -> tuple[bool, str]:
    try:
        parsed = urlsplit(value)
        host = parsed.hostname
        # Accessing .port also validates malformed numeric ports.
        _ = parsed.port
    except ValueError as exc:
        return False, f"malformed URL ({exc})"
    if parsed.scheme.lower() != "https":
        return False, "URL scheme must be https"
    if not host:
        return False, "URL has no hostname"
    if parsed.username is not None or parsed.password is not None:
        return False, "URL credentials are not allowed"
    if host.lower() == "localhost":
        return True, ""
    try:
        if ipaddress.ip_address(host).is_loopback:
            return True, ""
    except ValueError:
        pass
    return False, "host must be localhost or a loopback IP address; public hosts are never contacted"


def polygon_wkb_hex() -> str:
    # One square Polygon WKB is shared by Spatial and the Rust GEOS probe.
    # Spatial covers: (1,1) is inside, (0,1) is boundary, and (3,1) is outside.
    ring = ((0.0, 0.0), (2.0, 0.0), (2.0, 2.0), (0.0, 2.0), (0.0, 0.0))
    data = bytearray(struct.pack("<BIII", 1, 3, 1, len(ring)))
    for x_coord, y_coord in ring:
        data.extend(struct.pack("<dd", x_coord, y_coord))
    return bytes(data).hex()


def validate_table_schema(row: list[str], function_name: str, column_name: str, context: str) -> None:
    if len(row) != 6 or row[0] != column_name or row[1].upper() != "VARCHAR":
        raise PackagingFailure(
            f"{context}: {function_name} must expose exactly one {column_name} VARCHAR column; "
            f"DESCRIBE returned {row!r}"
        )


def validate_geos_json(value: str, load_order: str) -> str:
    try:
        result = json.loads(value)
    except json.JSONDecodeError as exc:
        raise PackagingFailure(
            f"{load_order}: duckice_test_geos result is not valid JSON: {value!r} ({exc})"
        ) from exc
    if not isinstance(result, dict):
        raise PackagingFailure(f"{load_order}: GEOS probe JSON must be an object, got {type(result).__name__}.")
    version = result.get("geos_version")
    covers = result.get("covers")
    if not isinstance(version, str) or not version.strip():
        raise PackagingFailure(f"{load_order}: GEOS probe did not report a non-empty geos_version: {value!r}")
    if not isinstance(covers, dict):
        raise PackagingFailure(f"{load_order}: GEOS probe JSON has no covers object: {value!r}")
    expected = {"inside": True, "boundary": True, "outside": False}
    actual = {key: covers.get(key) for key in expected}
    if actual != expected or any(type(covers.get(key)) is not bool for key in expected):
        raise PackagingFailure(
            f"{load_order}: Rust prepared covers expected {expected}, got {actual}."
        )
    return version


def validate_test_load_order(
    cli: str,
    test_artifact: Path,
    load_order: str,
    spatial_first: bool,
    wkb_hex: str,
    https_url: Optional[str],
) -> Optional[str]:
    test_load = f"LOAD {sql_string(str(test_artifact))};"
    spatial_load = "LOAD spatial;"
    load_statements = [spatial_load, test_load] if spatial_first else [test_load, spatial_load]
    geom = f"ST_GeomFromWKB(from_hex('{wkb_hex}'))"
    spatial_query = (
        "SELECT "
        f"CAST(ST_Covers({geom}, ST_Point(1, 1)) AS VARCHAR), "
        f"CAST(ST_Covers({geom}, ST_Point(0, 1)) AS VARCHAR), "
        f"CAST(ST_Covers({geom}, ST_Point(3, 1)) AS VARCHAR);"
    )
    geos_describe = f"DESCRIBE SELECT * FROM duckice_test_geos(from_hex('{wkb_hex}'));"
    geos_query = f"SELECT * FROM duckice_test_geos(from_hex('{wkb_hex}'));"
    statements = [
        "SET autoinstall_known_extensions = false;",
        "SET autoload_known_extensions = false;",
        *load_statements,
        geos_describe,
    ]
    if https_url is not None:
        statements.append(f"DESCRIBE SELECT * FROM duckice_test_https({sql_string(https_url)});")
    statements.extend((spatial_query, geos_query))
    if https_url is not None:
        statements.append(f"SELECT * FROM duckice_test_https({sql_string(https_url)});")
    rows = run_sql(cli, " ".join(statements), f"test build in {load_order} load order")
    expected_rows = 5 if https_url is not None else 3
    if len(rows) != expected_rows:
        raise PackagingFailure(
            f"{load_order}: expected {expected_rows} result rows from probe schemas and values, got {rows!r}"
        )
    validate_table_schema(rows[0], "duckice_test_geos", "result", load_order)
    if https_url is not None:
        validate_table_schema(rows[1], "duckice_test_https", "marker", load_order)
    spatial_index = 2 if https_url is not None else 1
    spatial_covers = [cell.lower() for cell in rows[spatial_index]]
    if spatial_covers != ["true", "true", "false"]:
        raise PackagingFailure(
            f"{load_order}: Spatial ST_Covers expected true,true,false, got {spatial_covers!r}"
        )
    geos_index = spatial_index + 1
    if len(rows[geos_index]) != 1:
        raise PackagingFailure(f"{load_order}: GEOS probe returned more than one VARCHAR column: {rows[geos_index]!r}")
    geos_version = validate_geos_json(rows[geos_index][0], load_order)
    say(
        f"[PASS] {load_order}: Spatial and Rust GEOS covers are true,true,false; "
        f"Rust reported GEOS {geos_version}"
    )
    if https_url is None:
        return None
    https_row = rows[geos_index + 1]
    if len(https_row) != 1 or not https_row[0].strip():
        raise PackagingFailure(f"{load_order}: HTTPS probe must return one non-empty marker VARCHAR, got {https_row!r}")
    marker = https_row[0]
    say(f"[PASS] {load_order}: HTTPS probe returned marker {marker!r}")
    return marker


def validate_https_without_spatial(
    cli: str, test_artifact: Path, https_url: str
) -> str:
    sql = (
        "SET autoinstall_known_extensions = false; "
        "SET autoload_known_extensions = false; "
        f"LOAD {sql_string(str(test_artifact))}; "
        f"DESCRIBE SELECT * FROM duckice_test_https({sql_string(https_url)}); "
        f"SELECT * FROM duckice_test_https({sql_string(https_url)});"
    )
    rows = run_sql(cli, sql, "calling the test HTTPS probe with local test artifact")
    if len(rows) != 2:
        raise PackagingFailure(f"HTTPS probe schema/value query returned unexpected rows: {rows!r}")
    validate_table_schema(rows[0], "duckice_test_https", "marker", "HTTPS-only test")
    if len(rows[1]) != 1 or not rows[1][0].strip():
        raise PackagingFailure(f"HTTPS probe must return one non-empty marker VARCHAR, got {rows[1]!r}")
    marker = rows[1][0]
    say(f"[PASS] test artifact HTTPS probe returned marker {marker!r}")
    return marker


class LoopbackHttpsFixture:
    """Runs the shared HTTPS fixture (test/fixtures/https_server.py) so the
    probe check is always exercised against a loopback endpoint. The fixture CA
    is injected through ICECHUNK_TLS_CA_FILE; nothing else changes."""

    def __init__(self) -> None:
        self.server = None

    def __enter__(self):
        fixtures_dir = REPO_ROOT / "test" / "fixtures"
        sys.path.insert(0, str(fixtures_dir))
        from https_server import HttpsServer  # type: ignore

        self.server = HttpsServer().start()
        os.environ["ICECHUNK_TLS_CA_FILE"] = str(self.server.ca_certificate_path)
        return self

    def __exit__(self, exc_type: object, exc: object, traceback: object) -> None:
        if self.server is not None:
            self.server.close()


def validate_test_build(cli: str, artifact: Optional[Path]) -> None:
    configured_url = os.environ.get("DUCKICE_TEST_HTTPS_URL", "").strip()
    if artifact is None:
        say("[SKIP] test-build load-order/GEOS checks: DUCKICE_TEST_EXTENSION was not supplied.")
        if configured_url:
            say("[SKIP] HTTPS probe: a URL was supplied, but DUCKICE_TEST_EXTENSION is unavailable.")
        else:
            say("[SKIP] HTTPS probe: DUCKICE_TEST_EXTENSION and DUCKICE_TEST_HTTPS_URL are not supplied.")
        return

    local_url: Optional[str] = None
    if not configured_url:
        say("[SKIP] HTTPS probe: DUCKICE_TEST_HTTPS_URL was not supplied.")
    else:
        allowed, reason = loopback_https_url(configured_url)
        if allowed:
            local_url = configured_url
        else:
            say(f"[SKIP] HTTPS probe: DUCKICE_TEST_HTTPS_URL is not an allowed loopback HTTPS URL ({reason}).")

    spatial_path, spatial_reason = installed_spatial_path(cli)
    if spatial_path is None:
        say(f"[SKIP] spatial load-order/geometry/GEOS checks: {spatial_reason}")
        if local_url is not None:
            validate_https_without_spatial(cli, artifact, local_url)
        return

    say(f"[INFO] using already-installed local spatial extension at {spatial_path}")
    wkb_hex = polygon_wkb_hex()
    validate_test_load_order(
        cli,
        artifact,
        "spatial-before-duckice",
        spatial_first=True,
        wkb_hex=wkb_hex,
        https_url=None,
    )
    marker = validate_test_load_order(
        cli,
        artifact,
        "duckice-before-spatial",
        spatial_first=False,
        wkb_hex=wkb_hex,
        https_url=local_url,
    )
    if local_url is None and configured_url:
        # The invalid/non-loopback URL was explicitly skipped above; it was never queried.
        return
    if local_url is not None and marker is not None:
        say(f"[INFO] random HTTPS response marker: {marker}")


def main() -> int:
    try:
        cli = resolve_cli()
        version, platform = inspect_cli(cli)
        say(f"[INFO] matching DuckDB CLI: {cli} ({version}, {platform})")

        release_artifact = configured_release_artifact()
        say(f"[INFO] release artifact: {release_artifact}")
        validate_release_symbols(release_artifact)
        extension_version = validate_release_metadata(cli, release_artifact)
        say(
            f"[PASS] release compatibility metadata: DuckDB {version}/{platform}, "
            f"DuckIce extension_version={extension_version}"
        )
        validate_release_probe_absence(cli, release_artifact)
        say("[PASS] release artifact has no registered test probes")

        test_artifact = configured_test_artifact()
        if test_artifact is not None:
            say(f"[INFO] test artifact: {test_artifact}")
            # Always exercise the HTTPS probe against the loopback fixture unless
            # the caller supplied their own loopback URL.
            if not os.environ.get("DUCKICE_TEST_HTTPS_URL", "").strip():
                with LoopbackHttpsFixture() as fixture:
                    os.environ["DUCKICE_TEST_HTTPS_URL"] = fixture.server.marker_url
                    try:
                        validate_test_build(cli, test_artifact)
                    finally:
                        os.environ.pop("DUCKICE_TEST_HTTPS_URL", None)
                        os.environ.pop("ICECHUNK_TLS_CA_FILE", None)
            else:
                validate_test_build(cli, test_artifact)
        else:
            validate_test_build(cli, test_artifact)
        say("[PASS] packaging checks completed")
        return 0
    except PackagingFailure as exc:
        say(f"[FAIL] {exc}")
        return 1


if __name__ == "__main__":
    sys.exit(main())
