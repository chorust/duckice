# DuckIce

DuckIce is a read-only DuckDB extension for querying versioned Icechunk forecast arrays. It provides point, batch-point, bounding-box, and multi-region reads, with either single-variable results or a multi-variable wide table. STAC catalog discovery is opt-in.

- [Architecture](ARCHITECTURE.md)
- [SQL reference and design](docs/duckice-design.md)
- [Acceptance guide](specs/001-read-icechunk/quickstart.md)
- [Dependency patches](docs/dependency-patches.md)
- [GEOS distribution](docs/geos-distribution.md)

## GitHub releases

The release workflow builds separate Linux ARM64 binaries for DuckDB v1.5.4, v1.5.5, v1.5.6, v2.0.0, and v2.0.1. Each binary is built against the corresponding DuckDB source and tested with the matching official CLI and signed Spatial extension. The release job requires every version to pass offline regression and all configured public GFS benchmarks before publishing the ZIP and gzip packages, `manifest.json`, and `SHA256SUMS`.

[DuckIce v0.3.2](https://github.com/chorust/duckice/releases/tag/v0.3.2) accelerates [WeatherNext 3 forecasts](#weathernext-3) and adds per-query execution timeouts. On Linux ARM64, download `SHA256SUMS` and the ZIP whose DuckDB version matches `duckdb --version`. For DuckDB v2.0.1, run the following commands from the download directory.

```sh
sha256sum --ignore-missing --check SHA256SUMS
unzip duckice-v0.3.2-duckdb-v2.0.1-linux_arm64.zip
duckdb -unsigned -c "LOAD './duckice.duckdb_extension';"
```

## Supported build used for acceptance

The checked-in DuckDB submodule is pinned to v1.5.5. The validated target is `aarch64-unknown-linux-gnu` (`linux_arm64`) with Rust 1.100.0, CMake, a C++17 compiler, Python 3, and the matching DuckDB CLI. Run the commands from the repository root. The Cargo lockfile pins Rust dependencies. GEOS is linked as described in [docs/geos-distribution.md](docs/geos-distribution.md).

```sh
git submodule update --init --recursive
make release
make test-offline
```

The default release artifact is `build/release/duckice.duckdb_extension`. `make test-offline` builds a separate test extension with local HTTPS and GEOS probes; the probes are not included in the release artifact. To use another build directory or Cargo target directory, set `BUILD_DIR`, `CARGO_TARGET_DIR`, `RUST_TARGET`, and `TEST_TMPDIR` on the make command line.

The offline suite uses loopback HTTPS fixtures and generated Icechunk repositories. It requires no public data access. Public benchmark tests are opt-in:

```sh
make test-online
```

They compare the fixed GFS snapshot `74SR2FAATS3DC9PB21Q0` with an independent Python Icechunk/Zarr read. Network availability and Python Icechunk/Zarr packages are required for that target.

## Example

Load the release extension in a DuckDB build with the matching version and platform, then query a fixed snapshot:

```sql
LOAD 'build/release/duckice.duckdb_extension';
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

The query opens an anonymous HTTPS repository read-only and pins the requested snapshot for that execution. Values confirmed as missing remain in the output as `NULL`. Use `COPY` to export results through DuckDB.

Both `read_icechunk` and `read_icechunk_regions` accept `execution_timeout_sec` from 1 to 86,400 seconds. The default is 300 seconds. Individual HTTP requests have their own timeout.

## WeatherNext 3

For the Dynamical WeatherNext 3 (WN3) collections, select one ensemble statistic by its exact label (`mean`, `p10`, `p25`, `p50`, `p75`, or `p90`). Both read functions append a `statistic VARCHAR` column when the argument is present. Leave it out for four-dimensional forecasts such as GFS. An absent or unknown statistic on WN3 fails before reading variable chunks.

```sql
SELECT valid_time, latitude, longitude, statistic, value, units
FROM read_icechunk(
    'https://google-weathernext3.r2.dynamical.org/google-weathernext3-forecast-15-day-0-1-degree-virtual/v0.2.0.icechunk',
    snapshot_id := 'D3ERK9HN9P2DR69XSN00',
    variable := 'wind_speed_100m', statistic := 'mean',
    init_time := TIMESTAMPTZ '2026-12-20 00:00:00+00', lead_hours := 1,
    latitude := 34.3, longitude := 108.9, match := 'nearest'
);
```

The 15-day and 48-hour 0.1° products include `wind_speed_10m` and `wind_speed_100m` in m/s. The 0.05° products contain `temperature_2m` and `dew_point_temperature_2m`. The first lead is one hour. Use `min_lead_hours` and `lead_hours` to bound the scan. Each selected variable, statistic and lead requires downloading a compressed global layer, even for one point. Batch stations with `points` to share that work.

Queries and results use longitudes in `[-180, 180)` for both grids. For example, use `-110` for WN3 source longitude `250`. Use nearest matching for decimal coordinates that differ from the stored floating-point values. External chunk reads are limited to the WN3 repository origin `https://google-weathernext3.r2.dynamical.org` and the HTTPS chunk prefix `https://wn.dynamical.org/chunks/`.

## Explicit catalog discovery

Catalog access is opt-in. Discovery functions only read the supplied STAC catalog and do not open an Icechunk repository:

```sql
SELECT collection_id, title, repo_uri, status, reason
FROM icechunk_catalog('https://stac.dynamical.org/catalog.json');

SELECT variable, dimensions, units, status, reason
FROM icechunk_variables(
    'noaa-gfs-forecast',
    catalog_url := 'https://stac.dynamical.org/catalog.json'
);
```

A collection ID can then be used as the `source` argument to either read function with the same explicit `catalog_url`. Direct repository URLs and collection IDs cannot be combined with a catalog URL. Catalog metadata is advisory; the actual snapshot and array layout are validated during a read.

## Multi-region reads

`read_icechunk_regions` accepts 1–4096 unique region IDs and standard 2D Polygon or MultiPolygon WKB in `grid_lonlat` coordinates. It uses planar `covers` semantics: outer and hole boundaries are included, points inside holes are excluded, and overlapping regions retain separate `region_id` rows while sharing the underlying chunk read. It does not reproject geometries or wrap across the longitude seam. See the [quickstart](specs/001-read-icechunk/quickstart.md#重叠区域) for a runnable example.

## Batch points and multi-variable wide reads

`read_icechunk` accepts `points := STRUCT(id VARCHAR, latitude DOUBLE, longitude DOUBLE)[]` (1–4096 unique non-blank IDs) alongside optional `match := 'nearest' | 'exact'` (default `'nearest'` for `points`, `'exact'` for single-point `latitude`/`longitude`). Nearest matching uses absolute latitude distance and 360° periodic longitude distance (ties select the smaller source index). Stations sharing a grid cell or logical chunk decode once while emitting separate rows with `point_id`, `requested_latitude`, `requested_longitude`, and actual source `latitude`/`longitude`.

Both `read_icechunk` and `read_icechunk_regions` accept `variables := VARCHAR[]` (1–64 names, mutually exclusive with `variable`), `statistics := VARCHAR[]` (1–64 unique labels on 5-D statistical grids, mutually exclusive with `statistic`), and `execution_timeout_sec` (1–86,400 s). Wide projections prune unprojected variables while still validating every declared variable's layout before fetching data blocks (`SELECT count(*)` issues zero variable GETs). For table- or subquery-driven station batches, use `read_icechunk_points(source, (SELECT id, latitude, longitude FROM stations), ...)`.

### Optional caching

DuckIce keeps a bounded 32 MiB per-database immutable metadata cache enabled by default (`duckice_meta_cache_bytes`; set to `0` to disable for cold measurements). `Version::Main` always resolves the live branch tip before consulting caches. To opt in to a persistent local `.ditl` v1 spatial-tile LRU cache (`shuf_zstd1`, CRC32C self-healing, `pread` without `mmap`):

```sql
SET duckice_cache_dir = '/path/to/duckice-cache';
SET duckice_cache_max_bytes = 2147483648; -- 2 GiB
SELECT * FROM duckice_cache_stats();
PRAGMA duckice_clear_cache;
```

Leaving `duckice_cache_dir = ''` (default) performs zero disk I/O. `enable_external_access = false` always blocks before any cache lookup. See [specs/002-batch-points-multivariable/contracts/sql-interface.md](specs/002-batch-points-multivariable/contracts/sql-interface.md) for the full schema matrix, cache semantics, and reserved column rules.

## Scope and constraints

The current reader supports read-only Icechunk v2 repositories over anonymous HTTPS, explicit snapshots or the `main` tip resolved once per execution, single (`variable`) or same-grid multi-variable (`variables`, 1–64) float32 arrays on a four-dimensional forecast grid or a selected five-dimensional statistical slice, exact UTC initialization time, exact/nearest grid points, bounding boxes, and planar multi-region reads. Binding checks source parameters, reserved column names, and input budgets offline. Execution checks layouts, codecs, and scan budgets before requesting variable chunks. Ordinary SQL filters may run after storage reads.

The public benchmark uses NOAA Global Forecast System data served through Dynamical's STAC and Icechunk repositories. Follow the upstream dataset terms and attribution when using or redistributing data; DuckIce does not relicense the forecast data.
