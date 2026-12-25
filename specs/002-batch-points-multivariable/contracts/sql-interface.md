# DuckIce 002 SQL 契约（增量）

[功能规格](../spec.md) · [计划](../plan.md) · [001 SQL 契约](../../001-read-icechunk/contracts/sql-interface.md)

本契约在 `001` 基础上扩展 `read_icechunk`、`read_icechunk_regions`，并新增表输入批量站点函数 `read_icechunk_points`。既有四维查询沿用 `001` 的权限、时间区间与显式 `NULL` 禁止规则。目录解析沿用 [001 来源规则](../../001-read-icechunk/contracts/sql-interface.md)。当集合仅公布同一个已支持 WN3 仓库的两个地址且二者只相差末尾斜杠时，选择无尾斜杠的地址。

## 1. 参数扩展

### 变量选择（`read_icechunk`、`read_icechunk_regions` 与 `read_icechunk_points` 共用）

| 参数 | 类型 | 约束 |
|---|---|---|
| `variable` | `VARCHAR` | 001 单变量模式；与 `variables` 严格二选一 |
| `variables` | `VARCHAR[]` | 多变量宽表模式；与 `variable` 严格二选一。长度 `1..=64`；每项非 NULL、非空、合法根组变量名（禁止 `/`、`\`、`..`、控制字符）；列表内按 ASCII 大小写不敏感必须唯一；不得与本次输出的元数据列名按 ASCII 大小写不敏感冲突 |
| `statistic` | `VARCHAR` | 五维统计预报单统计量选择；与 `statistics` 严格二选一。标签按快照的 `statistic` 坐标精确匹配，区分大小写，保留原字符串。显式 NULL 或空白标签报绑定错误 |
| `statistics` | `VARCHAR[]` | 五维统计预报多统计量批量选择；与 `statistic` 严格二选一。长度 `1..=64`；列表及元素非 NULL、非空白，按原字符串区分大小写唯一。五维预报省略二者时报布局错误，四维预报无需传入 |

- 显式传 `variable := NULL`、`variables := NULL`、`statistic := NULL` 或 `statistics := NULL` 报绑定错误。
- 宽表模式下与元数据列名冲突的保留名集合（ASCII 大小写不敏感）：
  - `read_icechunk`（点或矩形）：`repo_uri`, `snapshot_id`, `init_time`, `lead_time_sec`, `valid_time`, `latitude`, `longitude`
  - `read_icechunk`（`points`）与 `read_icechunk_points`：上述 7 列 + `point_id`, `requested_latitude`, `requested_longitude`
  - `read_icechunk_regions`：上述 7 列 + `region_id`
  - 传入 `statistic` 或 `statistics` 时，以上三种宽表均额外保留 `statistic`。

### 投影下推（L5a）

`read_icechunk` 与 `read_icechunk_regions` 启用 `projection_pushdown = true`（`filter_pushdown` 仍为 `false`）：

- 未被查询投影的 `<var_i>`（或单变量模式下的 `value`）**不**分配值/有效位缓冲、**不**解析统计层 manifest 引用、**不**发起变量数据块 GET 或解码。
- `SELECT count(*)` 与仅投影元数据列（如 `valid_time`, `latitude`, `longitude`, `statistic`）发出 **0** 次变量块 GET，仍返回精确行数与元数据。
- 预检契约不变：在发起任何变量块请求前，仍对 `variable`/`variables` 声明的**全部**变量执行 `open_data` 布局/存在性校验（如 `bad_5d`、`absent_var` 仍报布局错误且 0 变量 GET）。

### 表输入批量站点（L5c：`read_icechunk_points`）

由于 DuckDB v1.5.5 禁止在同一 `TableFunctionSet` 中混用 `function` 与 `in_out_function`，也禁止 `TABLE` 参数函数存在多个重载，表/子查询驱动的批量站点注册为独立的单重载函数：

```sql
read_icechunk_points(source VARCHAR, points_table TABLE, <共享参数>, match := 'nearest')
```

- `points_table` 须恰好含 3 列，按位置类型为 `(VARCHAR, DOUBLE, DOUBLE)`（对应 `id`, `latitude`, `longitude`，列名不限）。
- 通过 `in_out_function` + `in_out_function_final` 流式收集输入行；即使用户子查询返回 0 行，终结阶段仍会执行并以绑定错误拒绝空站点表（0 次网络请求）。
- 站点预算与验证与 `points` 参数完全一致（`1..=4096` 行、非 NULL、非空白、区分大小写唯一、单 ID `<= 1024 B`、总 ID `<= 4 MiB`、有限 `latitude in [-90, 90]`、有限 `longitude in [-180, 180)`）；绑定期、初始化与执行启动均执行外部访问权限检查，支持 `conn.interrupt()` 取消。
- `read_icechunk_points` 固定 `projection_pushdown = false`。

### 缓存配置与管理（L7）

注册 3 个 `GLOBAL` DuckDB 扩展选项（每次执行在 `init_global` / `PointsTableFinalize` 实时读取，不冻结在绑定数据中）：

| 选项 | 类型 | 默认值 | 约束与语义 |
|---|---|---|---|
| `duckice_meta_cache_bytes` | `UBIGINT` | `33554432`（32 MiB） | 每数据库实例不可变内存元数据缓存上限（`0..=268435456`）；`0` 完全关闭内存缓存（供冷字节计量回归测试使用）。两级结构：Tier 1（约 3/8）存压缩坐标与 `(repo, snapshot, variable, init, stat)` 层引用表；Tier 2（约 5/8）存 `snapshots/*`、`manifests/*` 及显式快照专属 `repo@snap:<id>`。绝不缓存 `Version::Main` 的 `/repo` 或变量数据块 |
| `duckice_cache_dir` | `VARCHAR` | `''`（关闭） | 可选本地 `.ditl` v1 空间瓦片 LRU 缓存目录。空字符串保证零磁盘 I/O；已存在但非目录路径报错。`.ditl` v1 采用 `128×128` `shuf_zstd1`（`codec_id = 2`）、`aws-lc-rs` SHA-256 键、硬件 CRC32C 与 `pread` 无 `mmap` 读取；损坏自动删除并回退远端抓取 |
| `duckice_cache_max_bytes` | `UBIGINT` | `2147483648`（2 GiB） | `duckice_cache_dir` 磁盘上限（`0` 关闭读写）。跨进程 `flock` LRU 淘汰，超限回落至 90%；仅回收 `mtime >= 60s` 的过期 `.tmp` |

本地诊断与清理（不联网）：
- `duckice_cache_stats()` → `TABLE(scope VARCHAR, entries BIGINT, bytes BIGINT, max_bytes BIGINT, hits BIGINT, misses BIGINT, evictions BIGINT)`，返回 `'meta_memory'` 与 `'local_tiles'` 两行。
- `PRAGMA duckice_clear_cache`：清空内存元数据缓存，并删除 `duckice_cache_dir` 下所有 `.ditl` 与过期（`>= 60s`）`.tmp` 文件。
- `enable_external_access = false` 始终在任何内存或本地瓦片缓存查询之前拒绝。

### 传输并发、超时与运行时可观测性

额外注册 3 个 `GLOBAL` DuckDB 扩展选项（同样在 `init_global` / `PointsTableFinalize` 实时读取，不冻结在绑定数据中；越界报 `OutOfRangeException` / `resource`）：

| 选项 | 类型 | 默认值 | 约束与语义 |
|---|---|---|---|
| `duckice_max_in_flight_requests` | `UBIGINT` | `8` | 范围 `1..=64`；同时限制 HTTPS 最大在途请求数与 WN3 统计层任务并发（动态更新共享运行时限流上限）；STAC 子目录请求并发取 `min(4, duckice_max_in_flight_requests)` |
| `duckice_request_timeout_sec` | `UBIGINT` | `120` | 范围 `1..=86400`；分别约束单次请求的建连/等待响应头超时与流式读取空闲超时（每次收到非空数据块重置，不计入调用侧 Zstd 解码暂停，仍受 `execution_timeout_sec` 封顶）；同时作用于 STAC 目录请求 |
| `duckice_request_max_retries` | `UBIGINT` | `2` | 范围 `0..=10`；WN3 虚拟层与原生层流式读取遇到瞬时网络错误、空闲超时或 `408/429/5xx` 时的最大指数退避重试次数（重试前重置解码器且不重复扣减预算/写入结果）；`0` 关闭重试；测量/测试构建（`test-probes`）强制归 `0` |

运行时统计诊断函数（本地查询，不联网）：
- `duckice_runtime_stats()` → `TABLE(scope VARCHAR, peak_in_flight_requests BIGINT, request_timeout_count BIGINT, request_retry_count BIGINT, max_request_duration_ms BIGINT, decode_wait_ms BIGINT, network_read_ms BIGINT)`，固定返回 `'runtime'`（实例累计/峰值）与 `'last_query'`（最近一次执行）两行。`request_timeout_count` 仅计单请求建连/空闲超时（不把 `execution_timeout_sec` 整体到期混入）；`max_request_duration_ms` 仅计单次网络请求耗时（不含调用侧解码等待与解压）；`request_retry_count` 覆盖 WN3 虚拟层、原生层与 `object_store` 重试。

### 执行超时

`read_icechunk`、`read_icechunk_regions` 和 `read_icechunk_points` 均接受可选的 `BIGINT` 命名参数 `execution_timeout_sec`，取值范围为 `1..=86400` 秒。省略时使用 300 秒。显式 `NULL` 和越界值在绑定时拒绝。超时覆盖本次读取执行，单次 HTTP 请求仍受独立的请求超时约束。执行超时按 `resource`（9）报告。

### 空间选择与匹配（`read_icechunk` 专用）

`read_icechunk` 必须且只能提供三种空间选择之一：单点（`latitude` + `longitude`）、矩形（`bbox`）或批量站点（`points`）。`read_icechunk_regions` 拒绝 `points` 与 `match`。

| 参数 | 类型 | 约束 |
|---|---|---|
| `points` | `STRUCT(id VARCHAR, latitude DOUBLE, longitude DOUBLE)[]` | 长度 `1..=4096`。列表、元素及三个字段均不可为 NULL。`id` 须含至少一个非空白字符且按原字符串精确唯一（区分大小写，不自动 trim）。`latitude` 有限且在 `[-90, 90]`，`longitude` 有限且在 `[-180, 180)`。详见下方预算 |
| `match` | `VARCHAR` | 可选，仅允许 `'exact'` 或 `'nearest'`，禁止显式 NULL。`points` 默认 `'nearest'`；单点 `latitude`/`longitude` 默认 `'exact'`；`bbox` 禁止传入 `match` |

### 站点输入预算

在绑定期与 Rust 入口均用有检查整数运算预检，超限报 `resource`（绑定期 `OutOfRangeException`），先于任何网络访问：

| 计量对象 | 上限 |
|---|---:|
| 站点数 | 4,096 |
| 单站点 `id` UTF-8 字节 | 1,024 B |
| 全部站点 `id` UTF-8 总字节 | 4 MiB |

站点归属表与块任务表总内存仍受 001 的 64 MiB 掩膜/任务预算约束；结果缓冲与解码工作缓冲总计仍受 128 MiB 预算约束。

## 2. 匹配语义

### `match := 'exact'`

- 与 001 单点规则一致：`-0.0` 与 `0.0` 视为相等，无容差、无自动最近邻回退。
- `points` 模式下，列表中**任一**站点未精确命中源坐标均以 `selection` 错误失败，不返回部分站点。

### `match := 'nearest'`

在已验证严格单调的一维源坐标轴上，对纬度和经度分别独立选择最近源索引：

- **纬度**：最小化 `|lat_axis[i] - req_lat|`。
- **经度**：最小化 360° 周期距离 `min(|lon_axis[j] - req_lon|, 360.0 - |lon_axis[j] - req_lon|)`。
- **等距破平**：同一轴上多个索引距离严格相等（`==`）时，选择**较小的源数组索引**（无论轴升序还是降序）。
- 多个站点可映射到同一个源格点 `(i, j)`；每站均输出独立行，底层数据块共享解码。

## 3. 输出列定义

所有模式在绑定期离线确定输出列，`DESCRIBE` 与 `PREPARE` 不联网。无默认行序保证。

| 调用组合 | 输出列（按顺序） |
|---|---|
| `read_icechunk` + `(lat/lon \| bbox)` + `variable` | `repo_uri VARCHAR, snapshot_id VARCHAR, variable VARCHAR, units VARCHAR, init_time TIMESTAMPTZ, lead_time_sec BIGINT, valid_time TIMESTAMPTZ, latitude DOUBLE, longitude DOUBLE, value FLOAT`（与 001 相同） |
| `read_icechunk` + `points` + `variable` | 上行 10 列 + `point_id VARCHAR, requested_latitude DOUBLE, requested_longitude DOUBLE` |
| `read_icechunk_regions` + `regions` + `variable` | 001 10 列 + `region_id VARCHAR`（与 001 相同） |
| `read_icechunk` + `(lat/lon \| bbox)` + `variables` | `repo_uri VARCHAR, snapshot_id VARCHAR, init_time TIMESTAMPTZ, lead_time_sec BIGINT, valid_time TIMESTAMPTZ, latitude DOUBLE, longitude DOUBLE, <var_1> FLOAT, ..., <var_N> FLOAT` |
| `read_icechunk` + `points` + `variables` | `repo_uri VARCHAR, snapshot_id VARCHAR, init_time TIMESTAMPTZ, lead_time_sec BIGINT, valid_time TIMESTAMPTZ, latitude DOUBLE, longitude DOUBLE, point_id VARCHAR, requested_latitude DOUBLE, requested_longitude DOUBLE, <var_1> FLOAT, ..., <var_N> FLOAT` |
| `read_icechunk_regions` + `regions` + `variables` | `repo_uri VARCHAR, snapshot_id VARCHAR, init_time TIMESTAMPTZ, lead_time_sec BIGINT, valid_time TIMESTAMPTZ, latitude DOUBLE, longitude DOUBLE, region_id VARCHAR, <var_1> FLOAT, ..., <var_N> FLOAT` |

- 指定 `statistic` 或 `statistics` 时，以上各组合（以及 `read_icechunk_points`）均在末尾追加非空 `statistic VARCHAR`；`statistics` 按请求顺序依次流式输出各统计量（与对应单 `statistic` 查询的 `UNION ALL` 等价）。
- `latitude` 与 `longitude` 为实际源格点坐标。五维布局的经度从 `[0, 360)` 归一化为 `[-180, 180)`，保留源索引和升序或降序轴上的破平规则。`requested_latitude` 与 `requested_longitude` 保留用户传入的站点坐标。
- 宽表模式下每个 `<var_i>` 列均为可空 `FLOAT`，列名严格按 `variables` 中的原始字符串声明。单变量缺测仅置该列为 `NULL`，不丢弃行。

## 4. 使用示例

```sql
SET VARIABLE stations = [
  struct_pack(id := 'xian',     latitude := 34.265, longitude := 108.954),
  struct_pack(id := 'baoji',    latitude := 34.361, longitude := 107.237),
  struct_pack(id := 'dateline', latitude := 0.05,   longitude := 179.90)
];

-- 批量站点 + 多变量宽表（默认 match := 'nearest'）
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

-- 多区域 + 多变量宽表
SELECT region_id, valid_time,
       avg(temperature_2m) AS mean_t2m,
       avg(sqrt(wind_u_10m * wind_u_10m + wind_v_10m * wind_v_10m)) AS mean_wind
FROM read_icechunk_regions(
    'https://dynamical-noaa-gfs.s3.us-west-2.amazonaws.com/noaa-gfs-forecast/v0.2.7.icechunk',
    snapshot_id := '74SR2FAATS3DC9PB21Q0',
    variables := ['temperature_2m', 'wind_u_10m', 'wind_v_10m'],
    init_time := TIMESTAMPTZ '2025-01-01 00:00:00+00',
    lead_hours := 4,
    regions := getvariable('regions'),
    region_crs := 'grid_lonlat'
)
GROUP BY ALL
ORDER BY region_id, valid_time;
```

## 5. 错误分类

沿用 001 的错误码与异常映射；新增场景对应如下：

| 条件 | 类别 |
|---|---|
| `variable`/`variables` 冲突或缺失、空列表、变量名重复或与元数据列冲突、非法 `match`、`points` 结构或类型错误、空白/重复 `point_id`、`points` 坐标非有限或越界 | 绑定错误（`BinderException`）或 `selection`（7） |
| 站点数 > 4096、变量数 > 64、ID 字节超限、归属/结果/解码总内存超预算 | `resource`（9 / `OutOfRangeException`） |
| `match := 'exact'` 下任一站点不在源格点上 | `selection`（7） |
| `variables` 中任一变量不存在、维度/形状与共享坐标轴不匹配、dtype/codec 不支持 | `layout`（6） |
| `statistic` 标签在快照中不存在 | `selection`（7），零变量块请求 |
| 五维预报未指定 `statistic`、统计量坐标缺块、标签重复或空白 | `layout`（6），零变量块请求 |
| 选中的压缩层超出预算 | `resource`（9），零变量块请求 |
