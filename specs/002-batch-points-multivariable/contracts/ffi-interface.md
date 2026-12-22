# DuckIce 002 · C++ 与 Rust 的内部 C ABI v2

[SQL 契约](sql-interface.md) · [001 FFI 契约](../../001-read-icechunk/contracts/ffi-interface.md)

`src/include/duckice_ffi.h` 与 `crates/duckice-ffi` 在同一扩展二进制内同步升级到 `DUCKICE_ABI_VERSION = 2`（不做向后兼容垫片，C++ 与 Rust 始终同步编译链接）。调用契约、句柄所有权、生命周期、取消与错误码（1–11）与 ABI v1 完全一致。

## 1. 数据布局变更

保留 `DuckIceBytes`、`DuckIceRegion`、`DuckIceColumn`、`DuckIceBatch`、`DuckIceError` 布局不变；新增 `DuckIcePoint`，并在 `DuckIceRequest` 中扩展变量列表与站点列表字段：

```text
Point   = { id: Bytes, latitude: f64, longitude: f64 }  // 32 bytes

Request = { abi: u32, size: u32, op: u32, flags: u32,
            source: Bytes, catalog_url: Bytes, snapshot_id: Bytes, variable: Bytes,
            variables: *const Bytes, variable_count: u64,
            init_us: i64, min_sec: i64, max_sec: i64,
            xy: [f64; 4],
            regions: *const Region, region_count: u64,
            points: *const Point, point_count: u64 }
```

- `abi = 2`，`size = sizeof(DuckIceRequest)`（64 位平台为 `184` 字节；两侧用 `static_assert` 与 Rust `const _: () = assert!(...)` 校验 `sizeof`、`alignof` 和关键字段偏移）。
- `DuckIcePoint` 布局：`id`（offset 0, 16B）、`latitude`（offset 16, 8B）、`longitude`（offset 24, 8B），总计 32 字节。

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

未知标志位一律拒绝。

## 2. 借用复制与校验分工

- C++ `BoundRequest` 持有 `std::vector<std::string> variables_storage`、`std::vector<DuckIceBytes> variables_abi`、`std::vector<std::string> point_ids_storage`、`std::vector<DuckIcePoint> points_abi`，并在 `RebindPointers()` 中刷新全部内部指针。
- Rust `CopiedRequest` 在 `duckice_start` 返回前深拷贝 `variables` 与 `points`，不保留任何宿主指针；入口独立复核 `abi`、`size`、未知标志位、变量数（`1..=64`）、变量名合法性与大小写不敏感去重/列名冲突、站点数（`1..=4096`）、ID 长度与总量预算、ID 唯一性及经纬度范围，通过校验后才允许联网。

## 3. 批次列布局

`DuckIceColumn` 与 `DuckIceBatch` 类型枚举无需新增（宽表各变量列均使用 `DUCKICE_COLUMN_FLOAT = 4` + 各自独立 `validity` 位图；`point_id` 使用 `DUCKICE_COLUMN_VARCHAR = 5`；`requested_latitude`/`requested_longitude` 使用 `DUCKICE_COLUMN_DOUBLE = 3`）。

C++ 通用 `CopyBatchSegment` 已按 `output.ColumnCount()` 与每列 `kind` 逐列复制，支持任意列数，只需确保 `batch.column_count == output.ColumnCount()` 且每列类型与 `return_types` 严格匹配：

- 单变量 + `OP_POINTS`：13 列（001 基础 10 列 + `point_id`, `requested_latitude`, `requested_longitude`）。
- 宽表 + `OP_POINT`/`OP_BBOX`：`7 + N` 列（`repo_uri`, `snapshot_id`, `init_time`, `lead_time_sec`, `valid_time`, `latitude`, `longitude`, `var_0..var_{N-1}`）。
- 宽表 + `OP_POINTS`：`10 + N` 列（上述 7 列 + `point_id`, `requested_latitude`, `requested_longitude` + `var_0..var_{N-1}`）。
- 宽表 + `OP_REGIONS`：`8 + N` 列（上述 7 列 + `region_id` + `var_0..var_{N-1}`）。

宽表每变量列共享同一 `rows` 长度，各列独立维护 `validity` 位图（无缺测时可置 `nullptr` 表示全有效）。
