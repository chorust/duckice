# DuckIce · C++ 与 Rust 的内部 C ABI v6

[SQL 契约](sql-interface.md) · [001 FFI 契约](../../001-read-icechunk/contracts/ffi-interface.md)

`src/include/duckice_ffi.h` 与 `crates/duckice-ffi` 同步编译链接到同一扩展，使用 `DUCKICE_ABI_VERSION = 6`。v2 增加变量列表与站点列表，v3 增加统计量选择，v4 在请求末尾增加执行超时，v5 增加投影掩膜、多统计量列表与本地缓存配置尾部字段并将 `DuckIceColumn.reserved` 改为 `flags` 以支持零拷贝常量列（`DUCKICE_COLUMN_FLAG_CONSTANT = 1`），v6 在请求末尾追加传输并发、请求超时与重试配置字段（总长 288 字节）并新增 `DuckIceRuntimeStats`（48 字节）与 `duckice_runtime_stats` 查询入口。调用契约、句柄所有权、生命周期、取消与错误码（1–11）沿用 ABI v1。

## 1. 数据布局变更

保留 `DuckIceBytes`、`DuckIceRegion`、`DuckIceBatch`、`DuckIceError` 布局不变；`DuckIceColumn` 保持 56 字节不变并将 `reserved` 改为 `flags`；新增 `DuckIcePoint` 与 `DuckIceRuntimeStats`，并在 `DuckIceRequest` 中扩展以下字段：

```text
Point        = { id: Bytes, latitude: f64, longitude: f64 }  // 32 bytes
RuntimeStats = { peak_in_flight_requests: u64, request_timeout_count: u64,
                 request_retry_count: u64, max_request_duration_ms: u64,
                 decode_wait_ms: u64, network_read_ms: u64 } // 48 bytes

Request = { abi: u32, size: u32, op: u32, flags: u32,
            source: Bytes, catalog_url: Bytes, snapshot_id: Bytes, variable: Bytes,
            variables: *const Bytes, variable_count: u64,
            init_us: i64, min_sec: i64, max_sec: i64,
            xy: [f64; 4],
            regions: *const Region, region_count: u64,
            points: *const Point, point_count: u64,
            statistic: Bytes, execution_timeout_sec: u64,
            projected_var_mask: u64,
            statistics: *const Bytes, statistic_count: u64,
            meta_cache_bytes: u64,
            cache_dir: Bytes, cache_max_bytes: u64,
            max_in_flight_requests: u64,
            request_timeout_sec: u64,
            request_max_retries: u64 }
```

- `abi = 6`，`size = sizeof(DuckIceRequest)`（64 位平台为 `288` 字节）。C++ 与 Rust 均断言布局和关键字段偏移。
- `statistic` 位于偏移 `184`，共 `16` 字节。省略时为 `{NULL, 0}`。仅操作 `3..=6` 可传入非空白 UTF-8 标签，按原字节保留。
- `execution_timeout_sec` 位于偏移 `200`，共 `8` 字节。值 `0` 表示采用默认的 300 秒。操作 `3..=6` 可传 `1..=86400`，其余操作须填 `0`。Rust 将超时用于扫描截止时间和传输执行截止时间。
- `projected_var_mask` 位于偏移 `208`（8B）：仅当 `DUCKICE_FLAG_PROJECTED_VARS = 16` 置位时生效，允许 `mask = 0` 明确表示 `SELECT count(*)`；未置位时须填 `0`。
- `statistics`（偏移 `216`, 8B）、`statistic_count`（偏移 `224`, 8B）：多统计量列表，上限 64 项，与 `statistic` 互斥。
- `meta_cache_bytes`（偏移 `232`, 8B, 上限 256 MiB）、`cache_dir`（偏移 `240`, 16B）、`cache_max_bytes`（偏移 `256`, 8B）：L7 内存元数据缓存与本地 `.ditl` 瓦片缓存配置，`0` / `{NULL, 0}` 表示禁用。
- `max_in_flight_requests`（偏移 `264`, 8B, `1..=64`）、`request_timeout_sec`（偏移 `272`, 8B, `1..=86400`）、`request_max_retries`（偏移 `280`, 8B, `0..=10`）：仅当 `DUCKICE_FLAG_REQUEST_OPTIONS = 32` 置位时生效；越界按 `resource`（9）拒绝。未置位时三者须全为 `0`，非零按 `internal`（11）拒绝。`test-probes` 测量构建强制将实际重试次数归 `0`。
- `DuckIcePoint` 布局：`id`（offset 0, 16B）、`latitude`（offset 16, 8B）、`longitude`（offset 24, 8B），总计 32 字节。
- `DuckIceRuntimeStats` 布局：6 个连续 `u64` 字段（总计 48 字节，8 字节对齐）。通过 `duckice_runtime_stats(DuckIceRuntime *runtime, DuckIceRuntimeStats *out_runtime, DuckIceRuntimeStats *out_last_query, DuckIceError **err)` 同步读取运行时累计/峰值统计与最近一次执行的统计，不访问网络，成功返回 `DUCKICE_STATUS_OK`。

### 操作码（`DuckIceOperation`）

| 值 | 常量 | 含义 |
|---:|---|---|
| 1 | `DUCKICE_OP_CATALOG` | 目录浏览 |
| 2 | `DUCKICE_OP_VARIABLES` | 目录变量列表 |
| 3 | `DUCKICE_OP_POINT` | 单点读取 |
| 4 | `DUCKICE_OP_BBOX` | 矩形读取 |
| 5 | `DUCKICE_OP_REGIONS` | 多区域读取 |
| 6 | `DUCKICE_OP_POINTS` | 批量站点读取 |
| 100 | `DUCKICE_OP_TEST_HTTPS` | 仅 `DUCKICE_TESTING` / `test-probes` |
| 101 | `DUCKICE_OP_TEST_GEOS` | 仅 `DUCKICE_TESTING` / `test-probes` |

### 标志位（`DuckIceRequestFlags`）

| 位 | 常量 | 含义 |
|---:|---|---|
| `1` | `DUCKICE_FLAG_COLLECTION_ID` | `source` 为集合 ID，配合 `catalog_url` |
| `2` | `DUCKICE_FLAG_EXPLICIT_SNAPSHOT` | 显式固定 `snapshot_id` |
| `4` | `DUCKICE_FLAG_MATCH_NEAREST` | 点匹配使用 `nearest`（仅 `OP_POINT` 与 `OP_POINTS` 允许置位；其余操作码置位报 `selection`） |
| `8` | `DUCKICE_FLAG_WIDE_VARIABLES` | 多变量宽表模式（仅读操作 `3..=6` 允许置位；置位时读 `variables[0..variable_count]` 且要求 `variable.len == 0`；未置位时读 `variable` 且要求 `variable_count == 0`） |
| `16` | `DUCKICE_FLAG_PROJECTED_VARS` | `projected_var_mask` 生效（仅读操作 `3..=6` 允许置位） |
| `32` | `DUCKICE_FLAG_REQUEST_OPTIONS` | 传输请求选项（`max_in_flight_requests`、`request_timeout_sec`、`request_max_retries`）生效；未置位时三字段须为 `0` |

`DuckIceColumn.flags` 支持 `DUCKICE_COLUMN_FLAG_CONSTANT = 1`：置位时 `count` 仍等于 `batch.rows`，但底层缓冲区仅存 1 个物理元素（`VARCHAR` 的 `offsets` 为 `[0, data_bytes]`，不允许 `VARCHAR_LIST`），C++ 以 `Vector::Reference(Value, count)` 输出零拷贝常量向量。

未知标志位一律拒绝。

## 2. 借用复制与校验分工

- C++ `BoundRequest` 持有变量名、站点数据和统计量标签，并在 `RebindPointers()` 中刷新全部内部指针。
- Rust `CopiedRequest` 在 `duckice_start` 返回前复制变量、站点和统计量输入。入口独立复核版本、大小、标志位、变量和站点约束、统计量标签及本次输出的列名冲突。校验通过后才允许联网。

## 3. 批次列布局

`DuckIceColumn` 与 `DuckIceBatch` 类型枚举无需新增（宽表各变量列均使用 `DUCKICE_COLUMN_FLOAT = 4` + 各自独立 `validity` 位图；`point_id` 使用 `DUCKICE_COLUMN_VARCHAR = 5`；`requested_latitude`/`requested_longitude` 使用 `DUCKICE_COLUMN_DOUBLE = 3`）。

C++ `CopyBatchSegment` 核对列数，并按每列 `kind` 逐列复制。Rust 批次沿用以下列布局：

- 单变量 + `OP_POINTS`：13 列（001 基础 10 列 + `point_id`, `requested_latitude`, `requested_longitude`）。
- 宽表 + `OP_POINT`/`OP_BBOX`：`7 + N` 列（`repo_uri`, `snapshot_id`, `init_time`, `lead_time_sec`, `valid_time`, `latitude`, `longitude`, `var_0..var_{N-1}`）。
- 宽表 + `OP_POINTS`：`10 + N` 列（上述 7 列 + `point_id`, `requested_latitude`, `requested_longitude` + `var_0..var_{N-1}`）。
- 宽表 + `OP_REGIONS`：`8 + N` 列（上述 7 列 + `region_id` + `var_0..var_{N-1}`）。

宽表每变量列共享同一 `rows` 长度，各列独立维护 `validity` 位图（无缺测时可置 `nullptr` 表示全有效）。指定统计量时，`output.ColumnCount()` 为 `batch.column_count + 1`。Rust 在交付批次前按快照校验标签，C++ 用绑定的标签填充末尾的 `statistic VARCHAR` 常量列。省略标签时，批次与输出列数相等。
