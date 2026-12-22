# Implementation Plan: DuckIce 002 批量多站点与多变量宽表

**Branch** Git main · Spec Kit 002-batch-points-multivariable | **Date** 2026-12-20 | **Spec** [功能规格](spec.md)

## Summary

在保持 001 全部单变量行为、并发/内存预算与取消不变量不变的前提下，通过三层增量演进交付批量站点与多变量宽表：

1. **`duckice-core`**：扩展请求校验、最近邻坐标选择（含 360° 周期经度与小索引破平）、站点归属表（复用块规划去重），以及一次开仓/一次读坐标/多变量列式解码的 `MultiVariableReader`。
2. **`duckice-ffi` & `duckice_ffi.h`**：内部 C ABI 升级至 v2（增加 `DuckIcePoint`、`variables`、`points`、`OP_POINTS` 与 `MATCH_NEAREST`/`WIDE_VARIABLES` 标志），批次列式直出宽表 `FLOAT` 列，零逐行小分配。
3. **C++ 宿主适配层**：在 `read_icechunk` 增加 `variables`、`points`、`match`，在 `read_icechunk_regions` 增加 `variables`；绑定期离线计算动态宽表 `return_types`/`names` 并拦截大小写不敏感列名冲突。

## Architecture & Data Flow

```text
SQL bind (offline)
  ├── 校验 variable XOR variables（1..=64，ASCII 小写去重 + 禁碰元数据列）
  ├── 校验空间选择（lat/lon | bbox | points; match 规则; points 1..=4096 + ID 预算）
  ├── 检查 enable_external_access
  └── 声明精确输出 schema（单变量长表 或 宽表元数据列 + N 个 FLOAT 列）

init_global → duckice_start (ABI v2)
  └── 后台异步执行（受控 Tokio runtime + 8 请求许可 + 2 解码许可）：
        1. 解析来源（直连或 STAC），打开 OpenRepository（固定 1 个 snapshot_id）
        2. 打开并读取 4 个坐标数组（仅读一次！）
        3. 解析时空选择：
             - init_time（精确）
             - lead_time（闭区间）
             - 空间：单点(exact/nearest) | bbox | 区域(GEOS covers) | 批量站点(exact/nearest → PointMembership)
        4. 逐个打开并校验所有请求变量 DataArray（强制与同一 4 维坐标轴形状一致）
        5. 为每个变量基于去重后的 (leads, unique_grid_points) 生成 BlockPlan
             - 若 leads 为空或 unique_grid_points 为空：零变量块请求，直接 END
        6. 预算预检（在任何变量块请求前）：
             - membership_bytes + sum(plan_task_bytes) ≤ 64 MiB
             - columnar_result_bytes(rows, N) + max_var_decode_work_bytes ≤ 128 MiB
        7. 按变量、按 ChunkTask 顺序解码（每块获取 decode_permit，仅读一次）：
             - 将解码值写入列式缓冲 values[var_idx][row_idx] 与 validity[var_idx]
        8. 将列式缓冲直接包装为 DuckIceBatch（每变量一列 FLOAT + validity）交付 DuckDB
```

## Key Design Decisions

### 1. 列式宽表缓冲（避免 `O(rows)` 堆分配）

001 的单变量路径使用 `BTreeMap<(lead, lat, lon, entity), OutputRow>`。多变量宽表若在每行存 `Vec<Option<f32>>`，10 万行就会产生 10 万次小分配。改为：

- 在解码任何变量前，由 `(leads, unique_grid_points, entity_membership)` **确定性地构建稠密行索引表**（按 001 同样的排序：lead 升序，lat/lon 按源轴序，region/station 按输入序号），得到总行数 `R` 以及 `(lead_idx, lat_idx, lon_idx) → row_range` 映射（同一 `(lead, lat, lon)` 下的多个区域或重叠站点连续存放）。
- 一次性分配 `N` 个连续 `Vec<f32>`（各长 `R`，或 `Vec<u8>` validity 位图各长 `ceil(R / 8)`），总字节 `R × (fixed_meta_bytes + N × 4 + ceil(N / 8))` 精确计入 128 MiB 预算。
- 每个变量解码块时直接按 `row_range` 写入自己的 `values[v]` 和 `validity[v]`；交付 FFI 时直接把每个 `Vec<f32>` 与 `Vec<u8>` 交给 `DuckIceColumn`，零二次复制！
- 单变量路径也可以复用同一套核心管线（`N = 1`，仅输出模式切换为单变量列布局 + `units`）。

### 2. 站点归属与块复用（同构于区域归属）

- `PointMembership` 将每个已解析的源格点 `(lat_idx, lon_idx)` 映射到命中该格点的站点索引列表 `Vec<u32>`（保留输入顺序）。
- `BlockPlan` 只接收去重后的唯一 `GridPoint` 列表，因此：
  - 两个站点命中同一源格点 → 同一个 `PointSlot`、同一次块解码、各自一行。
  - 两个站点落在同一逻辑块的不同格点 → 同一个 `ChunkTask`、同一次块解码、各自一行。
  - 两个站点落在不同逻辑块 → 各自 `ChunkTask`，不产生跨块联合大矩形。

### 3. 最近邻匹配细节

- 在 `crates/duckice-core/src/coordinates.rs` 新增：
  - `select_nearest_latitude(latitude: &[f64], value: f64) -> Result<usize, CoordinateError>`
  - `select_nearest_longitude(longitude: &[f64], value: f64) -> Result<usize, CoordinateError>`
  - `select_point_with_mode(latitude, longitude, lat, lon, mode: MatchMode) -> Result<GridPoint, CoordinateError>`
- 纬度支持升序和降序严格单调轴：先用 `partition_point`（`O(log M)`）找到包围请求值的两个相邻候选索引，比较距离并严格等距取较小索引（不扫描全轴）。
- 经度支持周期 360°：除包围请求的相邻两个候选外，额外比较轴的首尾端点（`index = 0` 和 `index = len - 1`），用周期距离 `d = |a - b|; d.min(360.0 - d)` 比较，严格等距取较小索引。仅需检查最多 4 个候选索引，`O(log M)` 且无浮点环绕遗漏。

### 4. 异构变量块布局

- 各变量均针对共享 4 维坐标数组调用 `open_data`，得到各自的 `DataArray`（含各自的 `chunk_shape`、`shard_shape`、`missing_values`）。
- 只要坐标形状一致即可，不强制要求各变量内部 chunk/shard 形状相同；若某变量 chunk 形状不同，为其独立运行 `plan_blocks`，并按同一 `(lead_idx, lat_idx, lon_idx) → row_range` 写入自身结果列。

## Verification Strategy

1. **Rust 单元测试（`cargo test --locked --workspace --all-features`）**：
   - `coordinates.rs`：升/降序纬度最近邻、经度周期接缝（`179.9° → -180.0°`、`-179.9° → 179.75°`）、严格等距取小索引、越界/NaN 拒绝。
   - `request.rs`：变量列表 1–64 限制、大小写不敏感去重、元数据列冲突（点/矩形/站点/区域四种集合）、站点列表 1–4096 限制、ID 唯一与字节预算、`match` 组合互斥。
   - `reader.rs`：单次坐标读取、多变量独立缺测、异构 chunk 形状对齐、宽表 128 MiB 预算拦截（零变量块请求）、同格点/同块多站点复用。
   - `duckice-ffi`：ABI v2 静态尺寸/偏移断言、宽表多列批次布局与释放平衡、非法标志位拒绝。
2. **离线集成套件（`make test-offline`）**：
   - 保留 001 全部 11 项离线测试零修改通过。
   - 扩展离线夹具生成 3 变量快照（`temperature_2m`, `wind_u_10m`, `wind_v_10m`，含不同缺测值，以及一个不同 chunk 形状的辅助变量与一个非法 5D 变量）：
     - SQL 契约测试：宽表 `DESCRIBE`/`PREPARE`、全部 6 种列组合、全部绑定拒绝反例。
     - 字节对账测试：验证多站点同格点/同块复用（行数翻倍、变量字节与解码次数不变）、远隔站点分块读取、多变量仅读一次坐标轴（坐标请求数与单变量一致）、超预算零变量请求。
     - 取消与权限测试：多变量/批量站点禁网与中断收尾。
3. **公开 GFS 联网基准（`make test-online`）**：
   - 保留 001 两个公开基准不变。
   - 新增批量站点 + 多变量公开基准（固定快照 `74SR2FAATS3DC9PB21Q0`），与独立 Python Icechunk/Zarr 读取逐行核对。
4. **发布产物检查**：
   - `make release`（确保零 `duckice_test_%` 探针、静态 GEOS、无多余导出符号）。
