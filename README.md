# DuckIce

DuckIce is a read-only DuckDB extension for querying versioned Icechunk forecast arrays. It provides direct point and bounding-box reads, multi-region reads with DuckDB Spatial, and explicit STAC catalog discovery.

- [Architecture](ARCHITECTURE.md)
- [SQL reference and design](docs/duckice-design.md)
- [Acceptance guide](specs/001-read-icechunk/quickstart.md)
- [Dependency patches](docs/dependency-patches.md)
- [GEOS distribution](docs/geos-distribution.md)

## GitHub releases

The release workflow builds separate Linux ARM64 binaries for DuckDB v1.5.4, v1.5.5, v1.5.6 and v2.0.0. Each binary is built against the corresponding DuckDB source and tested with the matching official CLI and signed Spatial extension. The release job requires every version to pass offline regression and the two public GFS benchmarks before publishing the ZIP and gzip packages, `manifest.json`, and `SHA256SUMS`.

Choose the package whose DuckDB version matches `duckdb --version`. The `v0.1.2` release includes Linux ARM64 packages for DuckDB v1.5.4, v1.5.5, v1.5.6 and v2.0.0 and can be loaded as follows (example for v2.0.0). [GitHub Releases](https://github.com/chorust/duckice/releases)

```sh
sha256sum --ignore-missing --check SHA256SUMS
unzip duckice-v0.1.2-duckdb-v2.0.0-linux_arm64.zip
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

## Scope and constraints

The current reader supports read-only Icechunk v2 repositories over anonymous HTTPS, explicit snapshots or the `main` tip resolved once per execution, single float32 four-dimensional variables, exact UTC initialization time and exact grid coordinates. It rejects unsupported codecs, layouts, URI schemes, ambiguous catalog sources, and over-budget geometry before storage access. Ordinary SQL filters are not promised to push down into storage reads.

The public benchmark uses NOAA Global Forecast System data served through Dynamical's STAC and Icechunk repositories. Follow the upstream dataset terms and attribution when using or redistributing data; DuckIce does not relicense the forecast data.
