# Acceptance evidence

Updated 2026-12-18. The initial acceptance results are followed by verification after the code review fixes.

## Initial environment and build

| Item | Observed |
|---|---|
| DuckDB CLI / extension | v1.5.5 |
| Target | `linux_arm64` (`aarch64-unknown-linux-gnu`) |
| Rust | 1.100.0 |
| Python | 3.13 |
| Icechunk / Zarr / NumPy | 2.4.2 / 3.4.2 / 2.5.2 |
| GEOS distribution | Static GEOS 3.14.1; see [distribution notes](../../../docs/geos-distribution.md) |
| Rust workspace tests | 116 core and 19 FFI tests passed (including split-range reassembly, multipart 206 rejection, execution deadline cleanup, repeated cancellation gauges and slow-consumer cleanup) |
| Formatting | `cargo +1.100.0 fmt --all -- --check` passed |
| Clippy | DuckIce modules clean; three existing warnings remain in vendored Icechunk |
| Release / test artifacts | `make release` and `make test-build` passed. Packaging integration verified release probes are not registered. |
| Offline SQL/Python suite | Final `make test-offline`: 11 scheduled tests passed, 0 failed, including catalog isolation, storage faults/cancellation, actual region byte accounting and resource-limit checks |
| Public point and region benchmarks | Latest complete `make test-online`: 2 tests passed (point 191.53 s, regions 81.02 s) |
| CI workflow | Added ARM64 offline PR/push workflow and a separately opt-in manual online job. GitHub-hosted execution has not run from this workspace. |

The build was performed in the current workspace, which already contained project changes. A clean-checkout build has not been recorded. The workflow provides a clean-checkout CI path once run by GitHub Actions. Release was rebuilt after the final Rust test additions; these additions are inside the test module and do not change the release binary. The latest successful online benchmark run preceded those test-only additions, with no production Rust or C++ changes afterward.

Online wall time varied substantially. One earlier suite attempt passed the point benchmark in 228.11 s but timed out the region benchmark at 300 s while its Python Icechunk/Zarr baseline was running. Four later full-suite attempts passed both benchmarks; successful point times ranged from 65.59–191.53 s and successful region times from 34.72–99.13 s. The timeout is retained here as observed network/baseline variance rather than omitted from the evidence.

The synthetic M1 point read recorded 19 requests (2 bodyless), 5,790 body bytes, 0.728643 s to the first returned row and 133,764 KiB Python-process high-water RSS (including fixture generation). Request counts and bytes were reconciled across metadata, transaction, manifest, coordinate, index and variable categories; see [M1](m1.md). Region payload bytes were 171/171/0/346 for single/overlapping/empty/distant selections; repeating the read returned both payloads (342 bytes) and charged them twice. The fixture reconciled successful body bytes against disjoint object categories; local HTTPS transport tests force a logical range to split into two independent `206` requests and verify ordered reassembly, then reject a multipart `206` before byte accounting. See [M2](m2.md). Public benchmark request totals by category are still unrecorded and marked unverified. Test builds now report decoded chunks/elements and peak decoder buffer bytes for each read; the generated fixture reported 2/2/0/4 chunks, 8/8/0/16 elements and a 16-byte peak buffer for single/overlapping/empty/distant selections. The region fixture explicitly asserts each reported peak remains within the configured 128 MiB budget.

## Initial success criteria

| Criterion | Status | Evidence |
|---|---|---|
| SC-001 fixed point and export reproducibility | Pass | 209 rows; mean 26.96 °C; every lead/value/time/snapshot/coordinate matched the independent Python Icechunk/Zarr baseline; 120–124 h returned 120 and 123 h; both Parquet differences were empty. See [M1](m1.md). |
| SC-002 region correctness and public grouping | Pass | Synthetic full-grid Spatial comparison and the ten public region groups passed: 45 box rows plus 5 center rows over five leads, with all ten counts and means matching the independent baseline. See [M2](m2.md). |
| SC-003 authorization and source isolation | Pass for the covered scenarios | Offline lifecycle and A → B → A catalog isolation checks passed; direct source sent zero catalog requests; missing/ambiguous IDs sent zero storage requests; all four prepared SQL functions failed after external access was disabled without new requests. See [M3](m3.md). |
| SC-004 identifiable failures and cancellation | Pass for the covered contract | SQL error tests; storage HTTP 503/200/Content-Range/timeout/truncation/missing-object failures; prepared main-branch movement; valid/missing and unsupported layout variants; prompt cancellation and same-connection reuse; and catalog t0–t3 gauges passed. |
| SC-005 byte reuse and empty-region traffic | Pass for the generated fixture | `region_bytes.py` measured 171 variable bytes and 2 decoded chunks for one region; 171 bytes and 2 chunks for identical overlapping regions with twice the rows; zero bytes/chunks for an empty region; and 346 bytes/4 chunks for distant regions. See [M2](m2.md). |

The initial `resource_limits.py` run also passed: twelve concurrent scans completed with measured server-side in-flight requests capped at eight; oversized and malformed WKB failed before any HTTP request; a blocked request cancelled promptly with same-connection reuse. `cancellation_releases_execution_task_and_decode_permit_ten_times` sampled `(1,0,0) → (1,1,1) → (1,0,0) → (0,0,0)` for each of ten rounds. A full output queue cancellation test proves the slow-consumer producer exits and resource counters return to baseline. A controlled 30 ms execution deadline test proves a pending tracked task exits with `DeadlineExceeded` and returns activity counters to zero; the storage test also verified the configured HTTP request timeout through DuckDB. The five-minute execution deadline was validated with a controlled core task, not a five-minute real storage query.

## Verification after code review fixes

| Check | Result |
|---|---|
| Rust workspace | `cargo test --locked --workspace --all-features` passed 99 core and 19 FFI tests, including finite and NaN xarray `_FillValue` encodings. |
| Offline suite | `make test-build` and `make test-offline` passed all 11 cases in 63.31 s. The normal catalog scan returned 2047, 2048, 2049, 4096 and 4103 rows with every row checked. A partially consumed batch was released on `LIMIT`, and the next scan succeeded. |
| Snapshots and bind validation | The storage fixture advanced `main` while the first branch resolution was in progress. The active scan returned the old ID and 255, and the next execution returned the new ID and 1255. Invalid lead types, empty explicit snapshots and invalid catalog URLs failed during binding. |
| Cancellation and deadline | The catalog fixture measured four active requests at t0, closed transport admission at t1 and observed the same dispatch sequence at t2. Executions, tasks, decode permits and active requests were all zero at t3. A blocked DuckDB variable request surfaced the 2500 ms test execution deadline and the connection remained usable. |
| Resource budgets | Geometry rejected oversized inputs before any request. The storage fixture exceeded the projected result budget with a valid geometry list and observed zero variable payload requests. |
| Release build and packaging | `make release` passed in the workspace and in an isolated source export with separate CMake and Cargo build directories. The export used `OVERRIDE_GIT_DESCRIBE=v1.5.5-0-gd8cdaa33` to provide the submodule version metadata. The release loaded in DuckDB v1.5.5 and registered zero `duckice_test_%` functions. |
| Multi-chunk shards | `region_bytes.py` used two logical longitude chunks per physical shard. One region returned 8 rows, 171 variable bytes and 2 decodes. Two identical regions returned 16 rows for the same 171 bytes and 2 decodes. The empty region used zero variable bytes and decodes. Two regions in different inner chunks of the same shards returned 16 rows, 351 variable bytes and 4 decodes. The fixture reconciled bytes against the individual inner payload intervals and index intervals. |
| Public benchmarks | `make test-online` passed 2/2 against the isolated release. The point benchmark took 132.17 s and checked all 209 rows and the Parquet round trip. The region benchmark took 64.89 s and checked 45 box rows, 5 center rows and all 10 group aggregates. An earlier post-review run identified the xarray Base64 `_FillValue` encoding on the fixed public snapshot. The successful rerun included the decoder for that encoding. |

## Hosted CI and release verification (`v0.1.2`)

Updated 2026-12-20. GitHub Actions workflow run `50475399682` (tag `v0.1.2`, commit `052d01b`, 2026-12-19) completed cleanly across all four pinned DuckDB runtimes (`v1.5.4`, `v1.5.5`, `v1.5.6`, `v2.0.0` on `linux_arm64`):

- `Read pinned DuckDB versions`: passed.
- `Build and offline regression` (4/4 runtimes): passed (clean-checkout build, Rust workspace tests, offline suite, zero `duckice_test_%` probes, static GEOS check).
- `Public GFS benchmarks` (4/4 runtimes): passed (point and region benchmarks against the signed Spatial extension).
- `Publish GitHub Release`: published `v0.1.2` with per-version `.zip`/`.duckdb_extension.gz` packages, `manifest.json`, and verified `SHA256SUMS`.

## Remaining acceptance work

- Public benchmark transport bytes by category remain unmeasured. The controlled HTTPS fixture provides the SC-005 byte accounting.
