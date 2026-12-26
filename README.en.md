<h1 align="center">
  duckice
</h1>

[中文](README.md) | English

duckice is a read-only DuckDB extension (Rust core + thin C++ layer) for querying versioned Icechunk forecast arrays (4D GFS, 5D WeatherNext 3, and similar grids) directly as SQL tables—supporting single-point, batch-point, bounding-box, and multi-region reads in either single-variable or wide multi-variable schemas.

[Features](#features) · [Install](#install) · [Usage](#usage) · [Performance](#performance) · [Reference](#reference) · [Dev](#dev) · [Docs](#docs) · [Acknowledgements](#acknowledgements)

## Features

- **Immutable snapshots and live `main` tips**: opens Icechunk v2 repositories read-only over anonymous HTTPS. Pin a `snapshot_id` for reproducible runs, or resolve the live `main` branch tip once per execution. Missing values stay in the output as SQL `NULL`.
- **4D GFS and 5D WeatherNext 3**: queries 4D regular lat/lon forecasts (e.g., NOAA GFS) and 5D statistical forecasts (e.g., Dynamical WeatherNext 3, normalized to `[-180, 180)` longitude). Select ensemble statistics by exact label via `statistic` or `statistics := [...]`.
- **Batch points and table inputs**: pass 1–4096 stations inline with `points := [...]` on `read_icechunk`, or stream a table/subquery with `read_icechunk_points(source, TABLE, ...)`. Default `match := 'nearest'` uses 360° periodic longitude distance with smaller-index tie breaking and shares decoding across stations hitting the same cell or chunk.
- **Wide multi-variable reads and projection pushdown**: `variables := [...]` scans 1–64 same-grid float32 variables in one wide table. `read_icechunk` and `read_icechunk_regions` enable `projection_pushdown`: unprojected columns skip buffer allocation and chunk GETs while still validating every declared variable's layout (`SELECT count(*)` issues 0 variable chunk GETs).
- **Planar multi-region reads**: `read_icechunk_regions` accepts 1–4096 unique 2D Polygon or MultiPolygon WKB regions in `grid_lonlat` using planar `covers` semantics (outer and hole boundaries included, hole interiors excluded). Overlapping regions emit separate `region_id` rows while sharing decoded chunks. GEOS 3.14.1 is statically linked; no external spatial extension is required for reading.
- **Opt-in STAC discovery**: `icechunk_catalog` and `icechunk_variables` read only the supplied STAC catalog without opening an Icechunk repository. Resolved collection IDs can then be passed as `source` with the same `catalog_url`.
- **Bounded streaming execution**: `execution_timeout_sec` (1–86,400 s, default 300 s) bounds query execution time. Starting in `v0.4.0`, split HTTP pools, 1-GET Icechunk v2 opens, a continuous streaming ring buffer, and direct streaming Zstd decode eliminate OOMs on 0.05° WN3 multi-region reads.
- **Two-level RAM metadata cache and opt-in local tile cache**: a bounded 32 MiB per-database immutable RAM metadata cache (`duckice_meta_cache_bytes`) is enabled by default, plus an opt-in local `.ditl` v1 spatial-tile LRU cache (`shuf_zstd1`, CRC32C self-healing, lock-free `pread` without `mmap`, `flock` eviction).
- **Security and freshness guarantees**: `enable_external_access = false` always rejects before any memory or local tile cache lookup. `Version::Main` always resolves the live branch tip remotely. External virtual chunk reads are restricted to the WN3 origin `https://google-weathernext3.r2.dynamical.org` and HTTPS prefix `https://wn.dynamical.org/chunks/`.

> **Release status note**: [GitHub Release `v0.4.0`](https://github.com/chorust/duckice/releases/tag/v0.4.0) (`linux_arm64`) ships WeatherNext 3 reads, `execution_timeout_sec`, single/multi-variable reads, inline `points`, `read_icechunk_points`, `statistics[]`, projection pushdown, split HTTP pools/streaming Zstd, inverted binary GEOS region matching, and the 32 MiB RAM / `.ditl` v1 tile caches.

## Install

### GitHub Release

The release workflow builds separate binaries for Linux ARM64 (`linux_arm64`), Linux AMD64 (`linux_amd64`), and macOS ARM64 (`osx_arm64`) for DuckDB **v1.5.4 / v1.5.5 / v1.5.6 / v2.0.0 / v2.0.1**. Each binary is verified against its matching official DuckDB CLI and signed Spatial extension on both offline regression and public GFS benchmarks before publishing ZIP and gzip packages, `manifest.json`, and `SHA256SUMS`.

Check your DuckDB version and platform first:

```sql
SELECT version();
PRAGMA platform;
```

From [GitHub Releases](https://github.com/chorust/duckice/releases), download `SHA256SUMS` and the ZIP matching your DuckDB version and platform (example for DuckIce v0.4.5 / DuckDB v2.0.1 / macOS ARM64):

```sh
package=duckice-v0.4.5-duckdb-v2.0.1-osx_arm64.zip
grep -F "  $package" SHA256SUMS | shasum -a 256 -c
unzip "$package"
duckdb -unsigned -c "LOAD './duckice.duckdb_extension';"
```

GitHub binaries are unsigned; load only trusted artifacts and start DuckDB with `-unsigned`. Binaries are not interchangeable across DuckDB versions or platforms. To test unreleased changes or debug locally, build from source under [Dev](#dev).

## Usage

### Quickstart: query a pinned NOAA GFS snapshot

Source builds output `build/release/extension/duckice/duckice.duckdb_extension` (Release ZIPs extract `./duckice.duckdb_extension`). Open Dynamical's anonymous HTTPS GFS repository and pin a snapshot:

```sql
LOAD 'build/release/extension/duckice/duckice.duckdb_extension';
SET TimeZone = 'UTC';

SELECT lead_time_sec, valid_time, latitude, longitude, value, units, snapshot_id
FROM read_icechunk(
    'https://dynamical-noaa-gfs.s3.us-west-2.amazonaws.com/noaa-gfs-forecast/v0.2.7.icechunk',
    snapshot_id := '74SR2FAATS3DC9PB21Q0',
    variable := 'temperature_2m',
    init_time := TIMESTAMPTZ '2025-01-01 00:00:00+00',
    lead_hours := 384,
    latitude := 0.0,
    longitude := 0.0
)
ORDER BY lead_time_sec;
```

Confirmed missing values remain in the output as `NULL`. Use DuckDB's `COPY` to export query results. `read_icechunk`, `read_icechunk_regions`, and `read_icechunk_points` all accept `execution_timeout_sec` from 1 to 86,400 seconds (default 300 s); individual HTTP requests retain their own timeout.

### WeatherNext 3 5D statistical forecasts

For Dynamical WeatherNext 3 (WN3) collections, pass `statistic` with an exact label (`mean`, `p10`, `p25`, `p50`, `p75`, or `p90`), or `statistics := [...]` to scan multiple statistics in one call. Both append a `statistic VARCHAR` column. Omit them for 4D forecasts such as GFS. An absent or unknown statistic on WN3 fails before reading variable chunks.

```sql
SELECT valid_time, latitude, longitude, statistic, value, units
FROM read_icechunk(
    'https://google-weathernext3.r2.dynamical.org/google-weathernext3-forecast-15-day-0-1-degree-virtual/v0.2.0.icechunk',
    snapshot_id := 'D3ERK9HN9P2DR69XSN00',
    variable := 'wind_speed_100m',
    statistic := 'mean',
    init_time := TIMESTAMPTZ '2026-12-20 00:00:00+00',
    lead_hours := 1,
    latitude := 34.3,
    longitude := 108.9,
    match := 'nearest'
);
```

- The 15-day and 48-hour 0.1° products include `wind_speed_10m` and `wind_speed_100m` (m/s). The 0.05° products contain `temperature_2m` and `dew_point_temperature_2m`.
- The first lead is 1 hour. Use `min_lead_hours` and `lead_hours` to bound the scan.
- Queries and results use longitudes in `[-180, 180)` (for example, pass `-110` for WN3 source longitude `250`). Use `match := 'nearest'` for decimal coordinates that differ from stored floats.
- Each selected `(variable, statistic, lead)` downloads a compressed global layer even for a single point. Batch stations with `points` or `read_icechunk_points` to share that transfer and decode.

### Batch points and table input

`points` accepts 1–4096 station structs with default `match := 'nearest'` (single-point queries default to `'exact'`). Nearest matching picks latitude and longitude indices independently using absolute latitude distance and 360° periodic longitude distance, breaking ties toward the smaller source index. Stations sharing a cell or chunk decode once while emitting separate rows with `point_id`, `requested_latitude`, `requested_longitude`, and actual source `latitude`/`longitude`.

```sql
SET VARIABLE stations = [
    struct_pack(id := 'xian',     latitude := 34.265, longitude := 108.954),
    struct_pack(id := 'baoji',    latitude := 34.361, longitude := 107.237),
    struct_pack(id := 'dateline', latitude := 0.05,   longitude := 179.90)
];

SELECT point_id, valid_time,
       requested_latitude, requested_longitude,
       latitude AS grid_lat, longitude AS grid_lon,
       temperature_2m,
       sqrt(wind_u_10m * wind_u_10m + wind_v_10m * wind_v_10m) AS wind_speed_10m
FROM read_icechunk(
    'https://dynamical-noaa-gfs.s3.us-west-2.amazonaws.com/noaa-gfs-forecast/v0.2.7.icechunk',
    snapshot_id := '74SR2FAATS3DC9PB21Q0',
    variables := ['temperature_2m', 'wind_u_10m', 'wind_v_10m'],
    init_time := TIMESTAMPTZ '2025-01-01 00:00:00+00',
    lead_hours := 24,
    points := getvariable('stations')
)
ORDER BY point_id, valid_time;
```

For table- or subquery-driven station batches, use the standalone single-overload `read_icechunk_points` (input table must have exactly 3 columns positioned as `(VARCHAR, DOUBLE, DOUBLE)`, with any column names):

```sql
SELECT point_id, valid_time, statistic, value
FROM read_icechunk_points(
    'https://google-weathernext3.r2.dynamical.org/google-weathernext3-forecast-15-day-0-1-degree-virtual/v0.2.0.icechunk',
    (SELECT id, latitude::DOUBLE, longitude::DOUBLE FROM stations),
    snapshot_id := 'D3ERK9HN9P2DR69XSN00',
    variable := 'wind_speed_100m',
    statistic := 'mean',
    init_time := TIMESTAMPTZ '2026-12-20 00:00:00+00',
    lead_hours := 1,
    match := 'nearest'
);
```

### Wide multi-variable reads and projection pushdown

`variables` reads 1–64 same-grid variables (mutually exclusive with `variable`). On `read_icechunk` and `read_icechunk_regions`, projection pushdown skips buffer allocation, statistical manifest resolution, and chunk GETs for unprojected columns while still validating every declared variable's layout before fetching data (`SELECT count(*)` issues zero variable GETs). Missing values set only that variable column to `NULL` without dropping the row. See [specs/002-batch-points-multivariable/contracts/sql-interface.md](specs/002-batch-points-multivariable/contracts/sql-interface.md) for the reserved column list and output matrix.

### Multi-region reads

`read_icechunk_regions` accepts 1–4096 unique `region_id` values and 2D Polygon or MultiPolygon WKB with `region_crs := 'grid_lonlat'` (currently `method := 'points'` only). Containment uses planar `covers` semantics on grid cell centers: outer and hole boundaries are included, hole interiors are excluded, and geometries are neither reprojected nor wrapped across the longitude seam. Overlapping regions emit separate `region_id` rows while sharing chunk reads. See [quickstart](specs/001-read-icechunk/quickstart.md#重叠区域) for a runnable example.

### Explicit STAC catalog discovery

Catalog access is opt-in. Discovery functions read only the supplied STAC catalog and do not open an Icechunk repository:

```sql
SELECT collection_id, title, repo_uri, status, reason
FROM icechunk_catalog('https://stac.dynamical.org/catalog.json');

SELECT variable, dimensions, units, status, reason
FROM icechunk_variables(
    'noaa-gfs-forecast',
    catalog_url := 'https://stac.dynamical.org/catalog.json'
);
```

A collection ID can then be passed as `source` with the same explicit `catalog_url`. Direct repository URLs and collection IDs cannot be combined with `catalog_url`. Catalog metadata is advisory; actual snapshots and layouts are validated on read.

### Optional caching

DuckIce keeps a bounded 32 MiB per-database immutable RAM metadata cache enabled by default (`duckice_meta_cache_bytes`; set to `0` to disable for cold measurements). `Version::Main` always resolves the live branch tip remotely and never caches `/repo` or variable chunks. To opt in to persistent local spatial-tile caching (`.ditl` v1 LRU; empty default performs zero disk I/O):

```sql
SET duckice_cache_dir = '/path/to/duckice-cache';
SET duckice_cache_max_bytes = 2147483648; -- 2 GiB
SELECT * FROM duckice_cache_stats();
PRAGMA duckice_clear_cache;
```

`.ditl` v1 stores `128×128` tiles with `shuf_zstd1` (`codec_id = 2`), `aws-lc-rs` SHA-256 keys, and hardware CRC32C checksums. Reads use lock-free `pread` (no `mmap`); corrupt files are unlinked and refetched from remote. Cross-process `flock` manages LRU eviction down to 90% and reaps stale `.tmp` files (`mtime >= 60s`). `enable_external_access = false` always blocks before any cache lookup.

## Performance

Measured on Linux ARM64 against live Dynamical WeatherNext 3 snapshots (`15d-0.1°` `D3ERK9HN9P2DR69XSN00` and `15d-0.05°` `3GVWSA7HKNCMMCCZBJ60`), comparing `v0.3.2` (`9fe9ebb`) to `v0.4.0` (core implementation `0c9828a`). Outputs matched bit-for-bit across all comparable runs. Actual timings depend on WAN bandwidth and local NVMe throughput.

### Tier A cold remote (`duckice_meta_cache_bytes = 0, duckice_cache_dir = ''`)

| Query | `v0.3.2` (`9fe9ebb`) | `v0.4.0` (`0c9828a`) | Speedup | Reqs (Old → New) | Peak buffer (Old → New) |
|---|---:|---:|---:|---:|---:|
| `0.1°` empty 1 var | `6.113s` | **`4.206s`** | **1.45×** | 14 → **11** | 386 B → 386 B |
| `0.1°` 1 pt, 1 lead / 1 var | `13.599s` | **`11.593s`** | **1.17×** | 17 → 18 | 31.0 → **25.4 MiB** |
| `0.1°` 1 pt, 24 lead / 1 var (524.1 MiB) | `48.50s` | **`25.963s`** | **1.87×** | 63 → **36** | 127.6 → **28.0 MiB** (4.6×↓) |
| `0.05°` 1 pt, 1 lead / 1 var (74.56 MiB) | `17.595s` | **`12.995s`** | **1.35×** | 22 → 18 | 83.7 → 78.1 MiB |
| `0.05°` 1 pt, 4 lead / 1 var (298.4 MiB) | `30.999s` | **`17.435s`** | **1.78×** | 43 → **16** | 83.7 → **14.0 MiB** (6.0×↓) |
| `0.05°` 10 regions empty | `7.571s` | **`5.940s`** | **1.27×** | 15 → **11** | 746 → 916 B |
| `0.05°` 10 regions, 1 lead (259,210 rows) | **OOM (164.6 MiB)** | **`13.138s` PASS** | **OOM → PASS** | — → 18 | 164.6 → **89.0 MiB** |

- Cold `0.1°` 24-lead effective bandwidth rose from `10.9 MiB/s` to `20.2 MiB/s` (~91% of the `23.7s` WAN ceiling measured in the same session).
- Single-lead 0.05° 10-region reads use adaptive 6-range splitting; multi-lead 0.05° stays at `14.0 MiB` peak buffer.

### Projection pushdown, multi-statistic, and `read_icechunk_points` (cold remote)

| Query | Wall | Reqs | `fetch_bytes` | Observed behavior |
|---|---:|---:|---:|---|
| 4-var `SELECT count(*)` | **`4.892s`** | 11 | **`0 B`** | Validates all 4 vars; 0 variable GETs |
| 4-var project 1 var (`wind_speed_100m`) | **`13.115s`** | 18 | **`21.89 MiB`** | **3.68× less wire** than all 4 vars |
| 4-var project all 4 vars | **`18.712s`** | 19 | `80.47 MiB` | Full wide scan |
| `statistics := ['mean','p10','p90']` (1 lead) | **`22.759s`** | 15 | `65.68 MiB` | Unified multi-statistic streaming scan |
| `read_icechunk_points` (1,000-st table, 1 lead) | **`13.636s`** | — | `21.89 MiB` | Single layer shared across all 1,000 rows |

### Warm cache (32 MiB RAM metadata + `.ditl` v1 NVMe tile cache)

Cold populate overhead: `0.1°` 24 lead moved from `25.963s` to `27.354s` (`+1.39s` / `+5.4%`, `430.16 MiB` across 24 `.ditl` files, `42.1 MiB` peak buffer); `0.05°` 4 lead stored `204.38 MiB` across 4 `.ditl` files (`28.1 MiB` peak buffer). Subsequent interactive queries on the same `init_time` targeting **brand-new stations, tables, bboxes, or regions** issued `0` HTTP requests and `0 B` fetched:

| Warm query (release build) | `v0.3.2` (`9fe9ebb`) | `v0.4.0` (`0c9828a`) | Reqs / bytes | Speedup vs baseline |
|---|---:|---:|---|---:|
| `0.1°` brand-new pt (`xian`), 1 lead | `16.069s` | **`2.47 ms`** | `0` / `0 B` | **6,506×** |
| `0.1°` brand-new pt (`tokyo`), 24 lead | `48.500s` | **`5.10 ms`** | `0` / `0 B` | **9,510×** |
| `0.1°` 1,000-st table (`read_icechunk_points`), 24 lead | `49.613s` | **`13.36 ms`** | `0` / `0 B` | **3,714×** |
| `0.1°` `15°×15°` bbox (547,224 rows), 24 lead | `~50s` | **`14.52 ms`** | `0` / `0 B` | **~3,440×** |
| `0.1°` 10 regions (1,574,640 rows), 24 lead | `~50s+` | **`53.23 ms`** | `0` / `0 B` | **~940×** |
| `0.05°` brand-new pt (`london`), 4 lead | `41.965s` | **`2.79 ms`** | `0` / `0 B` | **15,041×** |
| `0.05°` 10 regions (259,210 rows), 1 lead | **OOM** | **`88.73 ms`** | `0` / `0 B` | **OOM → 88.7 ms** |
| `0.05°` 10 regions (1,036,840 rows), 4 lead | **OOM** | **`156.30 ms`** | `0` / `0 B` | **OOM → 156.3 ms** |

## Reference

### SQL functions

| Function / statement | Purpose | `projection_pushdown` | Key parameters |
|---|---|---:|---|
| `read_icechunk(source, ...)` | Single-point, inline `points`, or `bbox` reads | `true` | `variable`/`variables`, `statistic`/`statistics`, `latitude`/`longitude`/`bbox`/`points`, `match`, `execution_timeout_sec` |
| `read_icechunk_points(source, points_table, ...)` | Table/subquery batch stations (3 cols: `(VARCHAR, DOUBLE, DOUBLE)`) | `false` | `variable`/`variables`, `statistic`/`statistics`, `match`, `execution_timeout_sec` |
| `read_icechunk_regions(source, ...)` | Multi-region Polygon / MultiPolygon WKB point reads | `true` | `regions`, `region_crs := 'grid_lonlat'`, `method := 'points'`, `variable`/`variables`, `statistic`/`statistics`, `execution_timeout_sec` |
| `icechunk_catalog(catalog_url)` | List collections and repository URIs from a STAC catalog | — | `catalog_url` (positional) |
| `icechunk_variables(collection_id, catalog_url := ...)` | Inspect variable hints for a collection | — | `collection_id`, `catalog_url` |
| `duckice_cache_stats()` | Return `'meta_memory'` and `'local_tiles'` cache statistics | — | none |
| `duckice_runtime_stats()` | Return `'runtime'` and `'last_query'` request concurrency, timeout, retry, and timing stats | — | none |
| `PRAGMA duckice_clear_cache` | Clear RAM metadata cache and `.ditl` / stale `.tmp` files under `duckice_cache_dir` | — | none |

### Key parameters and budgets

| Parameter / budget | Type | Default / limit | Notes |
|---|---|---|---|
| `variable` / `variables` | `VARCHAR` / `VARCHAR[]` | exclusive; `1..=64` | Wide names ASCII case-insensitive unique; cannot collide with reserved metadata columns |
| `statistic` / `statistics` | `VARCHAR` / `VARCHAR[]` | exclusive; `1..=64` | Required on 5D statistical grids (case-sensitive); omit on 4D grids |
| `points` / `points_table` | `STRUCT[]` / `TABLE` | `1..=4096` rows | Non-blank unique IDs (`≤ 1024 B` each, `≤ 4 MiB` total); `lat ∈ [-90, 90]`, `lon ∈ [-180, 180)` |
| `match` | `VARCHAR` | `'nearest'` (`points`), `'exact'` (single point) | Only `'exact'` or `'nearest'`; disallowed for `bbox` |
| `regions` | `STRUCT(id, wkb)[]` | `1..=4096` regions | 2D Polygon / MultiPolygon WKB, `grid_lonlat`, planar `covers` |
| `execution_timeout_sec` | `BIGINT` | `300`; `1..=86400` | Per-query execution timeout, separate from per-HTTP-request timeout |
| Mask/task table / decode working buffers | Memory | `64 MiB` / `128 MiB` | Fails with `resource` error when exceeded |

### Global options (`GLOBAL`)

| Option | Type | Default | Notes |
|---|---|---|---|
| `duckice_max_in_flight_requests` | `UBIGINT` | `8` | Range `1..=64`; bounds both in-flight HTTPS requests and WN3 statistical layer task concurrency (STAC child requests use `min(4, value)`) |
| `duckice_request_timeout_sec` | `UBIGINT` | `120` | Range `1..=86400`; bounds connect/response-header wait and per-chunk streaming read-idle wait (reset on each non-empty data chunk, capped by `execution_timeout_sec`; also applies to STAC catalog requests) |
| `duckice_request_max_retries` | `UBIGINT` | `2` | Range `0..=10`; max backoff retries per WN3 virtual or native layer stream on transient network errors, timeouts, or `408/429/5xx` (`0` disables retries; forced to `0` in measurement/test builds) |
| `duckice_meta_cache_bytes` | `UBIGINT` | `33554432` (32 MiB) | Range `0..=268435456` (256 MiB); `0` disables caching. Tier 1 (~3/8): compressed coords and layer refs; Tier 2 (~5/8): `snapshots/*`, `manifests/*`, `repo@snap:<id>`. Never caches `main` `/repo` or variable chunks |
| `duckice_cache_dir` | `VARCHAR` | `''` (disabled) | Empty performs zero disk I/O; existing non-directory path errors |
| `duckice_cache_max_bytes` | `UBIGINT` | `2147483648` (2 GiB) | `0` disables `.ditl` reads/writes; cross-process `flock` LRU down to 90% |

## Dev

The checked-in DuckDB submodule is pinned to `v1.5.5`. CI builds natively for `aarch64-unknown-linux-gnu`, `x86_64-unknown-linux-gnu`, and `aarch64-apple-darwin`. Builds and tests require Rust `1.100.0`, CMake, a C++17 compiler, Python 3, and the matching DuckDB CLI. Rust dependencies are locked in `Cargo.lock`; GEOS 3.14.1 static linking is documented in [docs/geos-distribution.md](docs/geos-distribution.md).

```sh
git submodule update --init --recursive
make release
make test-offline
make test_release
```

- `make release` outputs `build/release/extension/duckice/duckice.duckdb_extension`.
- `make test-offline` builds a separate test extension (`build/test/duckdb/extension/duckice/duckice.duckdb_extension`) containing local HTTPS and GEOS probes that are excluded from the release artifact. It runs against loopback HTTPS fixtures and generated Icechunk repositories with no external network access.
- `make test_release` runs the community offline SQLLogicTest (`test/community/smoke.test`).
- Override `BUILD_DIR`, `CARGO_TARGET_DIR`, `RUST_TARGET`, and `TEST_TMPDIR` on the make command line to use custom directories.

Public benchmark tests are opt-in (requires network access and Python `icechunk`/`zarr` packages; compares fixed GFS snapshot `74SR2FAATS3DC9PB21Q0`):

```sh
make test-online
```

Source layout: `crates/duckice-core/` (Icechunk sessions, Zarr decode, caches, geometry, HTTP transport), `crates/duckice-ffi/` (C ABI), `src/` (thin DuckDB C++ binding layer), and tests under `test/sql/`, `test/integration/`, `test/fixtures/`, and `test/community/`.

## Docs

| Topic | Document |
|---|---|
| Architecture, module boundaries, and invariants | [ARCHITECTURE.md](ARCHITECTURE.md) |
| 002 batch points, wide reads, pushdown, and cache SQL contract | [002 SQL contract](specs/002-batch-points-multivariable/contracts/sql-interface.md) |
| 002 FFI contract | [002 FFI contract](specs/002-batch-points-multivariable/contracts/ffi-interface.md) |
| 001 SQL contract and runnable multi-region example | [001 SQL contract](specs/001-read-icechunk/contracts/sql-interface.md) · [quickstart](specs/001-read-icechunk/quickstart.md) |
| Design notes, types, and public snapshots | [docs/duckice-design.md](docs/duckice-design.md) |
| Dependency patches and static GEOS distribution | [dependency patches](docs/dependency-patches.md) · [GEOS distribution](docs/geos-distribution.md) |
| Roadmap and acceptance records | [ROADMAP.md](ROADMAP.md) · [001 acceptance](specs/001-read-icechunk/evidence/acceptance.md) · [002 acceptance](specs/002-batch-points-multivariable/tasks.md#本地验收记录) |

## Scope and constraints

The current reader supports read-only Icechunk v2 repositories over anonymous HTTPS, explicit snapshots or a `main` tip resolved once per execution, single (`variable`) or same-grid multi-variable (`variables`, 1–64) float32 arrays on a 4D forecast grid or a selected 5D statistical slice, exact UTC initialization time, exact/nearest single and batch points, bounding boxes, and planar multi-region reads. Binding checks source parameters, reserved column names, and input budgets offline; execution validates layouts, codecs, and scan budgets before requesting variable chunks. Ordinary SQL filters may run after storage reads.

## Acknowledgements

- [DuckDB](https://github.com/duckdb/duckdb) and [extension-ci-tools](https://github.com/duckdb/extension-ci-tools): SQL engine, extension API, and cross-platform build toolchain.
- [Icechunk](https://github.com/earth-mover/icechunk), [zarrs](https://github.com/LDeakin/zarrs), and [GEOS](https://libgeos.org/): versioned array storage, Zarr decoding, and planar geometry predicates.
- [Dynamical](https://dynamical.org/), NOAA Global Forecast System, and Google WeatherNext 3: public benchmark and example forecast datasets. Follow upstream dataset terms and attribution when using or redistributing data; DuckIce does not relicense forecast data.

Project code is licensed under [Apache-2.0](LICENSE).
