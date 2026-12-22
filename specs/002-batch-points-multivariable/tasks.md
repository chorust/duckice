# Tasks: DuckIce 002 批量多站点与多变量宽表

[功能规格](spec.md) · [计划](plan.md) · [SQL 契约](contracts/sql-interface.md) · [FFI v2 契约](contracts/ffi-interface.md)

## Phase 1: Core (`crates/duckice-core`)

- [X] **T001** `crates/duckice-core/src/coordinates.rs`：实现 `MatchMode`（`Exact` / `Nearest`）、`O(log M)` 升降序纬度最近邻与 360° 周期经度最近邻（严格等距取较小源索引），补齐单测（含接缝与破平）。
- [X] **T002** `crates/duckice-core/src/request.rs`：新增 `VariableList`（1–64、大小写不敏感去重、元数据列冲突检测）、`PointRequest` / `PointList`（1–4096、ID 非空白唯一、单 ID ≤ 1024B、总 ID ≤ 4 MiB、经纬度范围）、`MatchMode` 组合互斥校验，补齐单测。
- [X] **T003** `crates/duckice-core/src/membership.rs`：新增 `PointMembership`（`(lat_idx, lon_idx) → Vec<u32>` 站点索引列表，受 64 MiB 掩膜/任务预算约束），补齐单测。
- [X] **T004** `crates/duckice-core/src/reader.rs`：重构核心读取管线支持多变量与批量站点：
  - 一次开仓、一次读坐标轴；
  - 全部变量逐一 `open_data` 校验后再调度块读取（支持不同变量不同 chunk/shard 形状）；
  - 空时效/空选区仍校验全部变量元数据、零变量块请求；
  - 构建稠密行索引与列式宽表缓冲 `WideResult`，将总结果缓冲 + 最大单块解码缓冲统一纳入 128 MiB 预算预检；
  - 保持单变量读取接口与 001 行为等价；补齐单测（单次坐标读取、独立缺测、异构 chunk、同格点/同块多站点复用、预算拦截）。

## Phase 2: Internal FFI ABI v2 (`src/include/duckice_ffi.h`, `crates/duckice-ffi`)

- [X] **T005** `src/include/duckice_ffi.h` 与 `crates/duckice-ffi/src/abi.rs`：升级至 `DUCKICE_ABI_VERSION = 2`，新增 `DuckIcePoint`、`variables`/`variable_count`、`points`/`point_count`、`DUCKICE_OP_POINTS = 6`、探针移至 `100`/`101`、标志 `DUCKICE_FLAG_MATCH_NEAREST = 4` 与 `DUCKICE_FLAG_WIDE_VARIABLES = 8`，同步两侧 `sizeof`/`offsetof` 静态断言与 `CopiedRequest` 深拷贝校验。
- [X] **T006** `crates/duckice-ffi/src/read_ops.rs`：接入 `OP_POINTS` 与 `WIDE_VARIABLES`，将列式 `WideResult` 零额外拷贝封装为 `DuckIceBatch`（覆盖全部 6 种列组合，独立 `validity` 位图），更新 `probes.rs` 探针操作码，补齐 FFI 单元测试。

## Phase 3: C++ Host Adapter (`src/`)

- [X] **T007** `src/include/duckice_scan.hpp` 与 `src/scan.cpp`：扩展 `BoundRequest` 存储 `variables` 与 `points` 自有副本及 `RebindPointers()`；核对 `CopyBatchSegment` 对宽表动态列数和 `FLOAT`/`DOUBLE`/`VARCHAR` 空位图的处理。
- [X] **T008** `src/duckice_extension.cpp`：
  - `read_icechunk` 注册 `variables VARCHAR[]`、`points STRUCT(id VARCHAR, latitude DOUBLE, longitude DOUBLE)[]`、`match VARCHAR`；
  - `read_icechunk_regions` 注册 `variables VARCHAR[]`（显式拒绝 `points`/`match`）；
  - 实现离线绑定校验（`variable` XOR `variables`、大小写不敏感去重与元数据列冲突、`points` 预算与范围、`match` 默认值与互斥）及全部 6 种输出 schema 声明；
  - 更新探针操作码常量。

## Phase 4: Offline Fixtures & Regression Tests (`test/`)

- [X] **T009** `test/fixtures/`：扩展离线 Icechunk 夹具生成器，增加多变量（`temperature_2m`, `wind_u_10m`, `wind_v_10m`，含各自不同缺测值）、异构 chunk 形状变量与非法额外维度变量。
- [X] **T010** `test/sql/` 与 `test/integration/`：新增 002 离线测试覆盖：
  - SQL 契约：`DESCRIBE`/`PREPARE` 离线动态列、6 种输出组合、绑定期与执行期全部错误反例；
  - 批量站点与多变量正确性：最近邻、跨接缝 `179.9° → -180.0°`、等距破平、`exact` 失败、独立缺测、异构 chunk 对齐；
  - 字节/解码对账：同格点/同块多站点共享解码（变量字节不变、行数翻倍）、远隔站点分块读取、多变量零重复坐标请求、超预算零变量块请求、禁网与取消。

## Phase 5: Online Benchmark, Release & Docs

- [X] **T011** `test/integration/`：新增公开 GFS（快照 `74SR2FAATS3DC9PB21Q0`）批量站点 + 多变量宽表联网基准，与独立 Python Icechunk/Zarr 对照。
- [X] **T012** 全量验证：`cargo test --locked --workspace --all-features`、`cargo fmt --check`、`make release`、`make test-build`、`make test-offline`、`make test-online`（含 001 零退化检查），更新 `README.md` 与 `ROADMAP.md`。

### 本地验收记录

目标平台为 `linux_arm64`，DuckDB 为 `v1.5.5`。

| 命令 | 结果 |
|---|---|
| `cargo fmt --all -- --check` | 通过 |
| `cargo test --locked --workspace --all-features` | 133 项通过 |
| `make test-build`、`make release` | 测试版与发布版均构建成功 |
| `make test-offline` | 13 项通过，含 001 的 11 项回归 |
| `make test-online` | 三个公开 GFS 基准通过，新增宽表批量站点的 15 行与 Python 基准一致 |

四种空间选择的宽表均与本地 Python Zarr 逐值一致。64 MiB 任务预算和 128 MiB 结果预算的超限用例均返回 `resource`，变量 GET 为零。批量站点宽表读取阻塞于变量请求时可在一秒内中断，原连接可继续执行 `SELECT 1`。四版本发布矩阵仍待验收。
