# DuckIce 002 SQL 契约（增量）

[功能规格](../spec.md) · [计划](../plan.md) · [001 SQL 契约](../../001-read-icechunk/contracts/sql-interface.md)

本契约在 `001` 基础上扩展 `read_icechunk` 与 `read_icechunk_regions`。既有四维查询沿用 `001` 的权限、时间区间与显式 `NULL` 禁止规则。目录解析沿用 [001 来源规则](../../001-read-icechunk/contracts/sql-interface.md)。当集合仅公布同一个已支持 WN3 仓库的两个地址且二者只相差末尾斜杠时，选择无尾斜杠的地址。

## 1. 参数扩展

### 变量选择（`read_icechunk` 与 `read_icechunk_regions` 共用）

| 参数 | 类型 | 约束 |
|---|---|---|
| `variable` | `VARCHAR` | 001 单变量模式；与 `variables` 严格二选一 |
| `variables` | `VARCHAR[]` | 多变量宽表模式；与 `variable` 严格二选一。长度 `1..=64`；每项非 NULL、非空、合法根组变量名（禁止 `/`、`\`、`..`、控制字符）；列表内按 ASCII 大小写不敏感必须唯一；不得与本次输出的元数据列名按 ASCII 大小写不敏感冲突 |
| `statistic` | `VARCHAR` | 五维统计预报必填，四维预报省略。标签按快照的 `statistic` 坐标精确匹配，区分大小写，保留原字符串。显式 NULL 或空白标签报绑定错误 |

- 显式传 `variable := NULL` 或 `variables := NULL` 报绑定错误。
- 宽表模式下与元数据列名冲突的保留名集合（ASCII 大小写不敏感）：
  - `read_icechunk`（点或矩形）：`repo_uri`, `snapshot_id`, `init_time`, `lead_time_sec`, `valid_time`, `latitude`, `longitude`
  - `read_icechunk`（`points`）：上述 7 列 + `point_id`, `requested_latitude`, `requested_longitude`
  - `read_icechunk_regions`：上述 7 列 + `region_id`
  - 传入 `statistic` 时，以上三种宽表均额外保留 `statistic`。

### 执行超时

`read_icechunk` 和 `read_icechunk_regions` 均接受可选的 `BIGINT` 命名参数 `execution_timeout_sec`，取值范围为 `1..=86400` 秒。省略时使用 300 秒。显式 `NULL` 和越界值在绑定时拒绝。超时覆盖本次读取执行，单次 HTTP 请求仍受独立的请求超时约束。执行超时按 `resource`（9）报告。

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

- 指定统计量时，以上各组合均在末尾追加非空 `statistic VARCHAR`。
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
