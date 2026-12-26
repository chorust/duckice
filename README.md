<h1 align="center">
  duckice
</h1>

中文 | [English](README.en.md)

duckice 是一个只读 DuckDB 扩展（Rust + C++ 薄层），直接查询版本化 Icechunk 预报数组（GFS 4D、WeatherNext 3 5D 等），支持单点、批量站点、矩形和多区域读取，以及单变量或多变量宽表扫描，无需提前转换格式。

[Features](#features) · [Install](#install) · [Usage](#usage) · [Performance](#performance) · [Reference](#reference) · [Dev](#dev) · [Docs](#docs) · [Acknowledgements](#acknowledgements)

## Features

- **只读快照与分支语义**：通过匿名 HTTPS 只读打开 Icechunk v2 仓库；可固定 `snapshot_id`，或每次执行解析一次实时 `main` 分支指针。缺测值保留行并输出 SQL `NULL`。
- **GFS 4D 与 WeatherNext 3 5D**：支持四维规则经纬度预报（如 NOAA GFS）和五维统计预报（如 Dynamical WeatherNext 3，经度统一归一化至 `[-180, 180)`）。`statistic` / `statistics := [...]` 按快照标签精确选择统计量。
- **批量站点与表输入**：`read_icechunk` 支持 `points := [...]`（1–4096 站），`read_icechunk_points(source, TABLE, ...)` 支持直接传入表或子查询；默认按 `match := 'nearest'` 匹配（360° 周期经度、小索引破平），同格点或同块站点共享解码。
- **多变量宽表与投影下推**：`variables := [...]` 支持 1–64 个同网格 float32 变量宽表扫描。`read_icechunk` 与 `read_icechunk_regions` 已启用 `projection_pushdown`：未投影列不分配缓冲、不抓取数据块，但仍先校验全部声明变量的布局（`SELECT count(*)` 发出 0 次变量块 GET）。
- **多区域平面覆盖读取**：`read_icechunk_regions` 接受 1–4096 个标准二维 Polygon / MultiPolygon WKB（`grid_lonlat`），按平面 `covers` 语义包含外环与洞边界、排除洞内部；重叠区域保留独立 `region_id` 行并共享解码。静态链接 GEOS 3.14.1，无需额外加载空间扩展执行读取。
- **显式 STAC 目录发现**：按需调用 `icechunk_catalog` 和 `icechunk_variables`，只读指定 STAC 目录而不打开 Icechunk 仓库；也可将集合 ID 配合 `catalog_url` 传给读取函数。
- **可控资源与流式执行**：`execution_timeout_sec`（1–86,400 s，默认 300 s）限制单次执行时长；自 `v0.4.0` 起采用分离 HTTP 连接池、Icechunk v2 单 GET 打开、连续流式环缓冲与直接流式 Zstd 解码，消除 0.05° WN3 多区域读取的 OOM 问题。
- **两级内存缓存与可选本地瓦片缓存**：默认启用每数据库实例 32 MiB 不可变内存元数据缓存（`duckice_meta_cache_bytes`）；另提供默认关闭的本地 `.ditl` v1 空间瓦片 LRU 缓存（`shuf_zstd1`、`crc32c` 自愈、无 `mmap` 的 `pread`、`flock` 淘汰）。
- **安全与访问控制**：`enable_external_access = false` 始终在任何内存或本地瓦片缓存查询前拒绝请求；`main` 分支永远先向远端解析实时指针。外部虚拟块读取仅限 WN3 仓库源 `https://google-weathernext3.r2.dynamical.org` 与前缀 `https://wn.dynamical.org/chunks/`。

> **版本范围说明**：[GitHub Release `v0.4.0`](https://github.com/chorust/duckice/releases/tag/v0.4.0)（`linux_arm64`）已包含 WeatherNext 3 读取、`execution_timeout_sec`、单/多变量与 `points` 批量读取，以及 `read_icechunk_points`、`statistics[]`、投影下推、分离连接池/流式 Zstd 管线、反转二进制 GEOS 区域匹配和 32 MiB 内存元数据缓存 / `.ditl` v1 瓦片缓存。

## Install

### GitHub Release

发布工作流为 Linux ARM64（`linux_arm64`）、Linux AMD64（`linux_amd64`）和 macOS ARM64（`osx_arm64`）分别构建 DuckDB **v1.5.4 / v1.5.5 / v1.5.6 / v2.0.0 / v2.0.1** 的独立二进制。每个产物都使用对应官方 CLI 和签名 Spatial 扩展完成离线回归与公开 GFS 基准测试后，才发布 ZIP / gzip 包、`manifest.json` 和 `SHA256SUMS`。

先确认本机 DuckDB 版本和平台：

```sql
SELECT version();
PRAGMA platform;
```

从 [GitHub Releases](https://github.com/chorust/duckice/releases) 下载 `SHA256SUMS` 与 DuckDB 版本、平台均匹配的 ZIP 包（下例为 DuckIce v0.4.5 / DuckDB v2.0.1 / macOS ARM64）：

```sh
package=duckice-v0.4.5-duckdb-v2.0.1-osx_arm64.zip
grep -F "  $package" SHA256SUMS | shasum -a 256 -c
unzip "$package"
duckdb -unsigned -c "LOAD './duckice.duckdb_extension';"
```

GitHub 产物未签名，请只加载可信来源，并以 `duckdb -unsigned` 启动。扩展二进制不跨 DuckDB 版本或平台通用；若需本地调试或未发布改动，请按 [Dev](#dev) 从源码构建。

## Usage

### 快速开始：查询 NOAA GFS 固定快照

从源码构建后，扩展产物位于 `build/release/extension/duckice/duckice.duckdb_extension`（Release ZIP 解压后位于 `./duckice.duckdb_extension`）。匿名只读打开 Dynamical 托管的 GFS 样本并固定快照：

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

缺测值保留行并输出 `NULL`。结果可通过 DuckDB 的 `COPY` 直接导出为 Parquet / CSV 等格式。`read_icechunk`、`read_icechunk_regions` 和 `read_icechunk_points` 均接受 `execution_timeout_sec`（1–86,400 s，默认 300 s）；单次 HTTP 请求另受独立超时约束。

### WeatherNext 3 五维统计预报

对于 Dynamical WeatherNext 3（WN3）集合，通过 `statistic` 选择单个统计量标签（`mean`、`p10`、`p25`、`p50`、`p75`、`p90`），或通过 `statistics := [...]` 一次扫描多个统计量。传入任一参数时输出末尾追加 `statistic VARCHAR`；四维预报（如 GFS）无需传入。WN3 上省略或传入未知统计量会在读取变量数据块前失败。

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

- 15 天与 48 小时 0.1° 产品包含 `wind_speed_10m` 和 `wind_speed_100m`（m/s）；0.05° 产品包含 `temperature_2m` 和 `dew_point_temperature_2m`。
- 首个预报时效为 1 小时，建议用 `min_lead_hours` 与 `lead_hours` 限定扫描范围。
- 查询与输出经度均使用 `[-180, 180)`（例如 WN3 源经度 `250` 传 `-110`）；十进制坐标与存储浮点坐标存在误差时使用 `match := 'nearest'`。
- 每个“变量 × 统计量 × 时效”都需要拉取一个压缩全球层，即使只查一个点也是如此。多站点查询应使用 `points` 或 `read_icechunk_points` 共享下载与解码。

### 批量站点与表输入

`points` 接受 1–4096 个站点结构体，默认 `match := 'nearest'`（单点默认 `'exact'`）。最近邻按纬度绝对距离和 360° 周期经度距离独立选索引，等距时取较小源索引。共享格点或逻辑块的站点只解码一次，仍逐站返回 `point_id`、`requested_latitude`、`requested_longitude` 与实际源坐标 `latitude`、`longitude`。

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

站点来自 SQL 表或子查询时，使用独立单重载函数 `read_icechunk_points`（输入表须恰好 3 列，按位置类型为 `(VARCHAR, DOUBLE, DOUBLE)`，列名不限）：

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

### 多变量宽表与投影下推

`variables` 支持 1–64 个同网格变量（与 `variable` 互斥）。在 `read_icechunk` 与 `read_icechunk_regions` 上启用了投影下推：仅声明但未出现在 `SELECT`/过滤中的列不会分配缓冲、不解析统计层 manifest 引用、也不抓取数据块，同时仍保留全变量布局校验（不存在或 5D 布局错误依然报错）。`SELECT count(*)` 与仅选元数据列发出 0 次变量块 GET。宽表每列独立将缺测置为 `NULL`，不丢弃行。完整保留列名集合见 [002 SQL 契约](specs/002-batch-points-multivariable/contracts/sql-interface.md)。

### 多区域读取

`read_icechunk_regions` 接受 1–4096 个唯一 `region_id` 及二维 Polygon / MultiPolygon WKB（须显式传入 `region_crs := 'grid_lonlat'`，当前仅支持 `method := 'points'`）。它按平面 `covers` 语义判断格点中心，包含外环与洞边界、排除洞内部，不做投影转换或跨日界线包裹；重叠区域各自输出 `region_id` 行并共享数据块读取。完整可运行示例见 [quickstart](specs/001-read-icechunk/quickstart.md#重叠区域)。

### 显式 STAC 目录发现

目录访问默认关闭，需显式传入 `catalog_url`。发现函数只读取指定目录，不打开 Icechunk 仓库：

```sql
SELECT collection_id, title, repo_uri, status, reason
FROM icechunk_catalog('https://stac.dynamical.org/catalog.json');

SELECT variable, dimensions, units, status, reason
FROM icechunk_variables(
    'noaa-gfs-forecast',
    catalog_url := 'https://stac.dynamical.org/catalog.json'
);
```

随后可将 `collection_id` 作为 `source` 并传入同一 `catalog_url` 调用读取函数。直连仓库 URL 与集合 ID 不能同时携带 `catalog_url`。目录元数据仅作提示，实际快照与布局以读取时校验为准。

### 可选缓存配置

每数据库实例默认启用 32 MiB 不可变内存元数据缓存（`duckice_meta_cache_bytes`；设 `0` 可关闭以做冷启动计量）。`Version::Main` 永远先向远端解析实时分支指针，绝不缓存 `/repo` 或变量数据块。需要持久化本地空间瓦片缓存时，显式指定目录以启用 `.ditl` v1 LRU 缓存（默认空字符串保证零磁盘 I/O）：

```sql
SET duckice_cache_dir = '/path/to/duckice-cache';
SET duckice_cache_max_bytes = 2147483648; -- 2 GiB
SELECT * FROM duckice_cache_stats();
PRAGMA duckice_clear_cache;
```

`.ditl` v1 采用 `128×128` 瓦片、`shuf_zstd1`（`codec_id = 2`）、`aws-lc-rs` SHA-256 键与硬件 `crc32c` 校验；读取走无锁 `pread`（无 `mmap`），损坏文件自动删除并回退远端抓取；跨进程通过 `flock` 执行 LRU 淘汰（超限回落至 90%）并回收 `mtime >= 60s` 的过期 `.tmp`。`enable_external_access = false` 始终在任何内存或本地瓦片缓存查询前拒绝请求。

## Performance

以下数据在 Linux ARM64 上针对实时 Dynamical WeatherNext 3 快照（`15d-0.1°` `D3ERK9HN9P2DR69XSN00` 与 `15d-0.05°` `3GVWSA7HKNCMMCCZBJ60`）实测，对比基线 `v0.3.2`（`9fe9ebb`）与 `v0.4.0`（核心实现 `0c9828a`）。输出数值与浮点校验位完全一致。实际耗时取决于出口带宽与本地 NVMe 性能。

### Tier A 冷远端（`duckice_meta_cache_bytes = 0, duckice_cache_dir = ''`）

| 查询场景 | `v0.3.2` (`9fe9ebb`) | `v0.4.0` (`0c9828a`) | 加速比 | 请求数（旧 → 新） | 峰值缓冲（旧 → 新） |
|---|---:|---:|---:|---:|---:|
| `0.1°` 空命中 1 var | `6.113s` | **`4.206s`** | **1.45×** | 14 → **11** | 386 B → 386 B |
| `0.1°` 单点 1 lead / 1 var | `13.599s` | **`11.593s`** | **1.17×** | 17 → 18 | 31.0 → **25.4 MiB** |
| `0.1°` 单点 24 lead / 1 var（524.1 MiB） | `48.50s` | **`25.963s`** | **1.87×** | 63 → **36** | 127.6 → **28.0 MiB**（4.6×↓） |
| `0.05°` 单点 1 lead / 1 var（74.56 MiB） | `17.595s` | **`12.995s`** | **1.35×** | 22 → 18 | 83.7 → 78.1 MiB |
| `0.05°` 单点 4 lead / 1 var（298.4 MiB） | `30.999s` | **`17.435s`** | **1.78×** | 43 → **16** | 83.7 → **14.0 MiB**（6.0×↓） |
| `0.05°` 10 区域空命中 | `7.571s` | **`5.940s`** | **1.27×** | 15 → **11** | 746 → 916 B |
| `0.05°` 10 区域 1 lead（259,210 行） | **OOM（164.6 MiB）** | **`13.138s` PASS** | **OOM → PASS** | — → 18 | 164.6 → **89.0 MiB** |

- `0.1°` 24 lead 冷远端有效吞吐从 `10.9 MiB/s` 升至 `20.2 MiB/s`（约达该次实测 WAN 物理上限 `23.7s` 的 91%）。
- 0.05° 10 区域单 lead 走自适应 6 段 Range 拆分；多 lead 峰值缓冲稳定在 `14.0 MiB`。

### 投影下推、多统计量与 `read_icechunk_points`（冷远端）

| 查询场景 | 耗时 | 请求数 | `fetch_bytes` | 行为说明 |
|---|---:|---:|---:|---|
| 4 var `SELECT count(*)` | **`4.892s`** | 11 | **`0 B`** | 仍校验全部 4 变量，发出 0 次变量 GET |
| 4 var 仅投影 1 var（`wind_speed_100m`） | **`13.115s`** | 18 | **`21.89 MiB`** | 较全量 4 var 减少 **3.68×** 传输字节 |
| 4 var 投影全部 4 var | **`18.712s`** | 19 | `80.47 MiB` | 宽表全量读取 |
| `statistics := ['mean','p10','p90']`（1 lead） | **`22.759s`** | 15 | `65.68 MiB` | 统一多统计量流式扫描 |
| `read_icechunk_points`（1,000 站表，1 lead） | **`13.636s`** | — | `21.89 MiB` | 单层共享下载与解码 |

### 温缓存（32 MiB 内存元数据 + `.ditl` v1 NVMe 瓦片缓存）

冷写开销：`0.1°` 24 lead 从 `25.963s` 变为 `27.354s`（`+1.39s` / `+5.4%`，落盘 `430.16 MiB` / 24 文件，峰值缓冲 `42.1 MiB`）；`0.05°` 4 lead 落盘 `204.38 MiB` / 4 文件（峰值缓冲 `28.1 MiB`）。同一 `init_time` 下查询**全新站点、站点表、矩形或多区域**时，远端请求为 `0`、`fetch_bytes = 0 B`：

| 温缓存查询（release 构建） | `v0.3.2` (`9fe9ebb`) | `v0.4.0` (`0c9828a`) | 远端请求 / 字节 | 对比基线加速 |
|---|---:|---:|---|---:|
| `0.1°` 全新单点（`xian`），1 lead | `16.069s` | **`2.47 ms`** | `0` / `0 B` | **6,506×** |
| `0.1°` 全新单点（`tokyo`），24 lead | `48.500s` | **`5.10 ms`** | `0` / `0 B` | **9,510×** |
| `0.1°` 1,000 站表（`read_icechunk_points`），24 lead | `49.613s` | **`13.36 ms`** | `0` / `0 B` | **3,714×** |
| `0.1°` `15°×15°` 矩形（547,224 行），24 lead | `~50s` | **`14.52 ms`** | `0` / `0 B` | **~3,440×** |
| `0.1°` 10 区域（1,574,640 行），24 lead | `~50s+` | **`53.23 ms`** | `0` / `0 B` | **~940×** |
| `0.05°` 全新单点（`london`），4 lead | `41.965s` | **`2.79 ms`** | `0` / `0 B` | **15,041×** |
| `0.05°` 10 区域（259,210 行），1 lead | **OOM** | **`88.73 ms`** | `0` / `0 B` | **OOM → 88.7 ms** |
| `0.05°` 10 区域（1,036,840 行），4 lead | **OOM** | **`156.30 ms`** | `0` / `0 B` | **OOM → 156.3 ms** |

## Reference

### SQL 函数

| 函数 / 语句 | 作用 | `projection_pushdown` | 关键参数 |
|---|---|---:|---|
| `read_icechunk(source, ...)` | 单点、批量站点（`points`）或矩形（`bbox`）读取 | `true` | `variable`/`variables`, `statistic`/`statistics`, `latitude`/`longitude`/`bbox`/`points`, `match`, `execution_timeout_sec` |
| `read_icechunk_points(source, points_table, ...)` | 表/子查询驱动批量站点（3 列 `(VARCHAR, DOUBLE, DOUBLE)`） | `false` | `variable`/`variables`, `statistic`/`statistics`, `match`, `execution_timeout_sec` |
| `read_icechunk_regions(source, ...)` | 多 Polygon / MultiPolygon WKB 区域点读取 | `true` | `regions`, `region_crs := 'grid_lonlat'`, `method := 'points'`, `variable`/`variables`, `statistic`/`statistics`, `execution_timeout_sec` |
| `icechunk_catalog(catalog_url)` | 列出 STAC 目录下的集合与仓库 URI | — | `catalog_url`（位置参数） |
| `icechunk_variables(collection_id, catalog_url := ...)` | 查看指定集合的变量提示 | — | `collection_id`, `catalog_url` |
| `duckice_cache_stats()` | 返回 `'meta_memory'` 与 `'local_tiles'` 两行缓存统计 | — | 无参数 |
| `duckice_runtime_stats()` | 返回 `'runtime'` 与 `'last_query'` 两行请求并发、超时、重试与耗时统计 | — | 无参数 |
| `PRAGMA duckice_clear_cache` | 清空内存元数据缓存及 `duckice_cache_dir` 下 `.ditl` 与过期 `.tmp` | — | 无参数 |

### 核心参数与预算上限

| 参数 / 计量项 | 类型 | 默认值 / 上限 | 说明 |
|---|---|---|---|
| `variable` / `variables` | `VARCHAR` / `VARCHAR[]` | 互斥；`1..=64` | 宽表名按 ASCII 大小写不敏感唯一，禁止与输出元数据保留列冲突 |
| `statistic` / `statistics` | `VARCHAR` / `VARCHAR[]` | 互斥；`1..=64` | 5D 预报必填，区分大小写精确匹配；4D 预报省略 |
| `points` / `points_table` | `STRUCT[]` / `TABLE` | `1..=4096` 站 | 非空唯一 ID（单 ID `≤ 1024 B`，总 ID `≤ 4 MiB`）；`lat ∈ [-90, 90]`，`lon ∈ [-180, 180)` |
| `match` | `VARCHAR` | `points` 默认 `'nearest'`；单点默认 `'exact'` | 仅 `'exact'` / `'nearest'`；`bbox` 禁止传入 |
| `regions` | `STRUCT(id, wkb)[]` | `1..=4096` 区域 | 二维 Polygon / MultiPolygon WKB，`grid_lonlat`，平面 `covers` |
| `execution_timeout_sec` | `BIGINT` | 默认 `300`；`1..=86400` | 单次读取执行超时，独立于单次 HTTP 请求超时 |
| 掩膜/任务表 / 结果与解码缓冲 | 内存预算 | `64 MiB` / `128 MiB` | 超限在读取前或执行期以 `resource` 报错 |

### 全局选项（`GLOBAL`）

| 选项 | 类型 | 默认值 | 说明 |
|---|---|---|---|
| `duckice_max_in_flight_requests` | `UBIGINT` | `8` | 范围 `1..=64`；同时限制 HTTPS 最大在途请求数与 WN3 统计层并发任务数（STAC 子请求取 `min(4, 该值)`） |
| `duckice_request_timeout_sec` | `UBIGINT` | `120` | 范围 `1..=86400`；用于单次请求的建连/响应头超时与流式读取空闲超时（每次收到非空数据重置，受 `execution_timeout_sec` 封顶，同时作用于 STAC 目录请求） |
| `duckice_request_max_retries` | `UBIGINT` | `2` | 范围 `0..=10`；WN3 虚拟层与原生层流式读取在瞬时网络错误、超时或 `408/429/5xx` 下的最大退避重试次数（`0` 关闭重试；测量/测试构建强制归 `0`） |
| `duckice_meta_cache_bytes` | `UBIGINT` | `33554432`（32 MiB） | 范围 `0..=268435456`（256 MiB）；`0` 完全关闭。Tier 1（约 3/8）存坐标与层引用表，Tier 2（约 5/8）存 `snapshots/*`、`manifests/*`、`repo@snap:<id>`；绝不缓存 `main` `/repo` 或变量块 |
| `duckice_cache_dir` | `VARCHAR` | `''`（关闭） | 留空保证零磁盘 I/O；已存在但非目录路径报错 |
| `duckice_cache_max_bytes` | `UBIGINT` | `2147483648`（2 GiB） | `0` 关闭 `.ditl` 瓦片读写；跨进程 `flock` LRU，超限回落至 90% |

## Dev

仓库内置 DuckDB 子模块固定在 `v1.5.5`。CI 原生构建目标为 `aarch64-unknown-linux-gnu`、`x86_64-unknown-linux-gnu` 和 `aarch64-apple-darwin`。构建和测试需要 Rust `1.100.0`、CMake、C++17 编译器、Python 3 和匹配版本的 DuckDB CLI。Rust 依赖由 `Cargo.lock` 锁定，GEOS 3.14.1 静态链接说明见 [docs/geos-distribution.md](docs/geos-distribution.md)。

```sh
git submodule update --init --recursive
make release
make test-offline
make test_release
```

- `make release` 默认生成 `build/release/extension/duckice/duckice.duckdb_extension`。
- `make test-offline` 另行构建带本地 HTTPS / GEOS 探针的测试扩展（`build/test/duckdb/extension/duckice/duckice.duckdb_extension`），探针不会进入发布产物。测试使用本地回环 HTTPS 和生成的 Icechunk 仓库，无需外网访问。
- `make test_release` 运行社区版离线 SQLLogicTest（`test/community/smoke.test`）。
- 切换构建或 Cargo 目标目录时，可在命令行覆盖 `BUILD_DIR`、`CARGO_TARGET_DIR`、`RUST_TARGET` 和 `TEST_TMPDIR`。

公开基准测试需显式执行（需要联网及 Python `icechunk`/`zarr` 包，对比固定 GFS 快照 `74SR2FAATS3DC9PB21Q0`）：

```sh
make test-online
```

源码入口：`crates/duckice-core/` 负责 Icechunk 会话、Zarr 解码、缓存、几何与传输；`crates/duckice-ffi/` 提供 C ABI；`src/` 为 DuckDB C++ 绑定薄层；测试位于 `test/sql/`、`test/integration/`、`test/fixtures/` 与 `test/community/`。

## Docs

| 内容 | 文档 |
|---|---|
| 总体架构、模块边界与约束 | [ARCHITECTURE.md](ARCHITECTURE.md) |
| 002 批量站点、宽表、投影下推与缓存 SQL 契约 | [002 SQL 契约](specs/002-batch-points-multivariable/contracts/sql-interface.md) |
| 002 FFI 契约 | [002 FFI 契约](specs/002-batch-points-multivariable/contracts/ffi-interface.md) |
| 001 基础 SQL 契约与多区域可运行示例 | [001 SQL 契约](specs/001-read-icechunk/contracts/sql-interface.md) · [quickstart](specs/001-read-icechunk/quickstart.md) |
| 详细设计、类型与公开快照 | [docs/duckice-design.md](docs/duckice-design.md) |
| 依赖补丁与 GEOS 静态链接说明 | [依赖补丁](docs/dependency-patches.md) · [GEOS 分发](docs/geos-distribution.md) |
| 路线图与验收记录 | [ROADMAP.md](ROADMAP.md) · [001 验收](specs/001-read-icechunk/evidence/acceptance.md) · [002 验收](specs/002-batch-points-multivariable/tasks.md#本地验收记录) |

## Scope and constraints

当前仅支持通过匿名 HTTPS 只读访问 Icechunk v2 仓库、固定快照或每次执行解析一次的实时 `main` 分支、四维预报网格或选定统计量切片的五维统计网格上的 float32 单变量/同网格多变量数组（1–64）、精确 UTC 起报时间、精确/最近邻单点与批量站点、矩形及平面多区域读取。绑定期离线检查参数、保留列名与输入预算；执行期在请求变量块前检查布局、编解码器与扫描预算。常规 SQL 过滤可能在存储读取之后执行。

## Acknowledgements

- [DuckDB](https://github.com/duckdb/duckdb) 与 [extension-ci-tools](https://github.com/duckdb/extension-ci-tools)：SQL 引擎、扩展接口及跨平台构建工具链。
- [Icechunk](https://github.com/earth-mover/icechunk)、[zarrs](https://github.com/LDeakin/zarrs) 与 [GEOS](https://libgeos.org/)：版本化数组存储、Zarr 解码和平面几何覆盖判断。
- [Dynamical](https://dynamical.org/)、NOAA Global Forecast System 与 Google WeatherNext 3：公开基准与示例预报数据。使用或再分发数据时请遵守上游数据条款与署名要求，DuckIce 不对预报数据重新授权。

本项目代码采用 [Apache-2.0](LICENSE) 许可。
