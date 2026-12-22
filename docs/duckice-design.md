# DuckIce 首版需求与验收草案

[路线图](../ROADMAP.md) · [目标架构](../ARCHITECTURE.md) · [001 规范与维护分工](../specs/001-read-icechunk/plan.md#约定的维护位置)

本文保留早期设计与样本。实现以 [SQL 契约](../specs/001-read-icechunk/contracts/sql-interface.md)、[编码兼容矩阵](../specs/001-read-icechunk/research.md#首版编码兼容矩阵) 和 [FFI 契约](../specs/001-read-icechunk/contracts/ffi-interface.md) 为准。

目标是在 DuckDB CLI 中直接扫描远端 Icechunk 快照，按站点或行政区取出预报，关联业务表并用 `COPY` 导出 Parquet。用户无需启动 Python、下载整个仓库或先生成中间文件。本文是接口提案，仓库尚无可加载的扩展。

**建议首版同时交付点、矩形、Polygon/MultiPolygon 三种读取。** 先用 `noaa-gfs-forecast` 跑通一条可复现的链路。三种模式共享同一套时间选择、格点坐标、快照与缺测语义。区域输出保留每个格点，SQL 可以按业务需求算均值、峰值、阈值覆盖率或关联站点权重。

## 1. 从目录到可读取的数组

DuckIce 不设默认数据提供方或 STAC 目录。调用者可以直接传入 Icechunk 仓库 URI，也可以显式指定 STAC 目录来发现仓库。Dynamical 是首个联网验收数据源。

本次沿 [Dynamical STAC 根目录](https://stac.dynamical.org/catalog.json) 的 `child` 链接检查了 55 个 collection。全部提供 `assets.icechunk-https.href`，没有 `item` 链接。37 个使用起报和时效，18 个使用 `time`。33 个使用经纬度命名，14 个用米制 x/y，7 个用角度 x/y，1 个使用 cell。32 个声明虚拟块容器。各维度统计互相交叉，目录也会更新，不能据此推算实际可读数量。参考[官方说明](https://stac.dynamical.org/README.md)。

| 用户要做的事 | 提议接口 | 交付范围 |
|---|---|---|
| 查找数据集 | `icechunk_catalog(catalog_url)` | 必须传入 STAC 根目录 URL，返回 `catalog_url, collection_id, version, title, repo_uri, license, grid_hint, time_axes, status, reason`。每个集合一行，元数据读取失败也给出原因 |
| 查询有哪些变量可读 | `icechunk_variables(collection_id, catalog_url := …)` | 首版从指定目录中对应 collection 的 `cube:variables` 返回 `variable, dimensions, units, status, reason`，提供筛选提示。实际扫描仍校验快照元数据 |
| 取站点时间序列或矩形窗口 | `read_icechunk(source, …)` | `source` 可为匿名 HTTPS Icechunk 仓库根 URI，或与 `catalog_url` 配套的 collection ID |
| 同时读取多个区县 | `read_icechunk_regions(source, …)` | 首版接受与 duckomo 一致的区域列表，按 `region_id` 区分结果 |

目录状态建议区分 `candidate`、`unsupported`、`unknown`。发现阶段仅并发拉取 collection JSON，建议最多 4 个在途请求、单次超时 10 秒，部分失败标记 `unknown`。

**数据源解析规则**

- 目录查询、变量查询及两种读取函数均无隐式目录。使用 collection ID 时必须提供 `catalog_url`，缺失时在发起网络请求前报错。按 `(catalog_url, collection_id)` 查找，缓存也按此隔离。
- 首版沿指定 STAC 根目录的直接 `child` 链接查找 Collection，按文档位置解析相对链接，匹配实际 `id`，不拼接供应商路径。优先识别 `type = 'application/x-icechunk'` 的 HTTPS 资产，按解析后的 URI 去重。缺少可用资产或存在多个不同候选时说明原因，不猜测资产键名。缺少 `cube:variables` 时提示变量元数据不可用。
- 直接读取仓库 URI 时跳过 STAC，方便重跑老版本。此时同时传 `catalog_url` 报参数冲突。Icechunk 是版本化仓库，单个 shard、普通 Zarr URL 和 STAC JSON 文件不能直接当作仓库根。

| 数据类型与实例 | 支持策略 |
|---|---|
| [GFS forecast](https://stac.dynamical.org/noaa-gfs-forecast/collection.json) | 首版承诺该集合的原生四维规则经纬度预报，先验收 `temperature_2m`。其他变量须通过相同轴、类型、编码及缺测检查。显式 URI 同样校验 |
| [GFS analysis](https://stac.dynamical.org/noaa-gfs-analysis/collection.json)、[IMERG](https://stac.dynamical.org/nasa-imerg-analysis-early/collection.json) | 下一批验证单 `time` 轴，建议 `start_time <= time < end_time`，映射到 `valid_time`，起报和时效留空 |
| [GEFS](https://stac.dynamical.org/noaa-gefs-forecast-35-day/collection.json) 等额外维度 | 后续显式选择成员、层次或统计量并保留对应结果列。首版遇到额外轴报错，禁止默认取第一个成员 |
| [HRRR](https://stac.dynamical.org/noaa-hrrr-forecast-48-hour/collection.json)、[ICON-EU](https://stac.dynamical.org/dwd-icon-eu-forecast-5-day-icosahedral/collection.json) | 投影网格需要坐标转换，非结构网格需要 mesh 拓扑与单元选择。分别验证后开放 |
| [WeatherNext 3](https://stac.dynamical.org/google-weathernext3-forecast-15-day-0-1-degree-virtual/collection.json) | 15 天与 48 小时产品按 `statistic` 选取单个统计量。0.1° 含 10 米和 100 米风速，0.05° 仅含气温和露点。参见 [SQL 示例](../README.md#weathernext-3) |
| [GFS virtual](https://stac.dynamical.org/noaa-gfs-forecast-virtual/collection.json)、[WeatherNext 2](https://stac.dynamical.org/google-weathernext2-forecast-operational-virtual/collection.json) | 未授权这些仓库的外部引用，需另行验证其解码器与访问方式 |

## 2. SQL 使用方式

以下 `duckice` 函数待实现。日常查询可使用目录 URL 和集合 ID，固定回归使用完整 URI 和快照，避免目录切换版本。示例只需在准备 WKB 或作空间对照时加载 `spatial`。

```sql
LOAD './duckice.duckdb_extension';
SET TimeZone = 'UTC';
SELECT *
FROM icechunk_catalog('https://stac.dynamical.org/catalog.json')
WHERE collection_id LIKE 'noaa-gfs%';

SET VARIABLE catalog_url = 'https://stac.dynamical.org/catalog.json';
SELECT *
FROM icechunk_variables('noaa-gfs-forecast', catalog_url := getvariable('catalog_url'))
WHERE variable LIKE '%temperature%';

SET VARIABLE repo = 'https://dynamical-noaa-gfs.s3.us-west-2.amazonaws.com/noaa-gfs-forecast/v0.2.7.icechunk';
COPY (
  SELECT * FROM read_icechunk(
    getvariable('repo'), snapshot_id := '74SR2FAATS3DC9PB21Q0',
    variable := 'temperature_2m', init_time := TIMESTAMPTZ '2025-01-01 00:00:00+00',
    latitude := 0.0, longitude := 0.0, lead_hours := 384)
) TO 'gfs_point.parquet' (FORMAT PARQUET);

-- 读取西安附近的矩形窗口，结果带实际快照 ID
SELECT snapshot_id, valid_time, max(value) AS peak_c
FROM read_icechunk('noaa-gfs-forecast', catalog_url := getvariable('catalog_url'),
  variable := 'temperature_2m',
  init_time := TIMESTAMPTZ '2025-01-01 00:00:00+00', lead_hours := 24,
  bbox := [108.5, 33.9, 109.5, 34.7])
GROUP BY ALL ORDER BY valid_time;
```

区域示例中外框覆盖 9 个格点，内框只覆盖原点。原点在两个区域中各出现一次。实际区县可用 `ST_Read` 读取已转换到经度、纬度顺序的边界，再用 `list(struct_pack(id := …, wkb := …))` 构造同类型变量。

```sql
LOAD spatial;
SET VARIABLE regions = [
  struct_pack(id := 'box', wkb := ST_AsWKB(ST_GeomFromText(
    'POLYGON((-0.25 -0.25,0.25 -0.25,0.25 0.25,-0.25 0.25,-0.25 -0.25))'))::BLOB),
  struct_pack(id := 'center', wkb := ST_AsWKB(ST_GeomFromText(
    'POLYGON((-0.1 -0.1,0.1 -0.1,0.1 0.1,-0.1 0.1,-0.1 -0.1))'))::BLOB)
];
SELECT region_id, snapshot_id, init_time, valid_time, units,
       count(*) AS grid_points, count(value) AS observed,
       avg(value) AS mean_c, max(value) AS peak_c
FROM read_icechunk_regions(getvariable('repo'),
  snapshot_id := '74SR2FAATS3DC9PB21Q0', variable := 'temperature_2m',
  init_time := TIMESTAMPTZ '2025-01-01 00:00:00+00', lead_hours := 4,
  regions := getvariable('regions'), region_crs := 'grid_lonlat', method := 'points')
GROUP BY ALL ORDER BY region_id, valid_time;
```

## 3. 可测试的读取契约

**时间与版本。** 每次绑定只选一个变量、一个精确 `init_time` 和一个非负整数 `lead_hours` 上限，三项必填。起报统一为 UTC 瞬间，缺失起报报错。可选非负整数 `min_lead_hours` 默认 0，上下限倒置报错。按真实坐标取 `min_lead_hours * 3600 <= lead_time_sec <= lead_hours * 3600`，不补齐时效。例如只取 120–144 h 时应跳过前 105 个时效所在的逻辑块。`valid_time` 等于起报加实际秒数，首版拒绝非整数秒及溢出。省略 `snapshot_id` 时每次执行只解析一次 `main`，所有线程复用同一只读会话。重复执行准备语句时重新检查权限并解析当次版本。指定快照不存在时失败，禁止回退到最新版本。跨语句复现使用结果中的 URI 与快照组合。

**输出。** 每行代表一个变量、起报、时效、源格点和可选区域的组合。建议固定长表，方便参数化查询和多次 `UNION ALL`。交接样例中的宽列可用 `value AS temperature_2m` 得到。没有隐含排序。

| 列 | DuckDB 类型与含义 |
|---|---|
| `repo_uri, snapshot_id, variable, units` | `VARCHAR`，保留来源和原单位，单位未知为 NULL |
| `init_time, valid_time` | `TIMESTAMPTZ`，微秒精度 |
| `lead_time_sec` | `BIGINT`，秒 |
| `latitude, longitude` | `DOUBLE`，实际源坐标 |
| `value` | `FLOAT`，首版支持已验证的 float32 编码，NaN 和已确认缺测标记转 NULL，保留所在行。未支持的缩放、偏移或编码报错 |
| `region_id` | `VARCHAR`，仅区域函数追加 |

**点和矩形。** `latitude` 与 `longitude` 成对传入，与 `bbox` 互斥，缺少空间条件报错。首版经度域 `[-180,180)`，纬度 `[-90,90]`。001 只支持精确匹配，非格点报错。后续可增加显式 `nearest`，按规则网格两轴分别取最近坐标，经度按周期距离，等距取较小源索引。`bbox` 接收恰好四个非空有限数值，转为 `DOUBLE`，顺序为 `[west,south,east,north]`，按格点中心、闭区间选择，允许东界 180°，不合成 180° 格点。反向区间报错，跨日界线先拆成两段。纬度降序也须正确裁剪。

**区域。** 参照 duckomo `bcdb8c0` 的 `specs/005-polygon-region-statistics/contracts/sql-interface.md`、`src/scan/region_input.cpp` 和 `test/sql/regions.test`。

- `regions STRUCT(id VARCHAR, wkb BLOB)[]` 为绑定时可求值的非空列表。建议沿用最多 4096 个区域，ID 非空且唯一。仅接受有效非空二维 Polygon/MultiPolygon，拒绝自交、坏 WKB、非有限坐标与未知参考。`region_crs := 'grid_lonlat'` 必填，调用方保证 x 为经度、y 为纬度。
- 首版区域仅支持默认 `points`，采用平面 `ST_Covers(区域, 格点中心)`。包含外环与洞边界，排除洞内部。经度跨度或相邻经差达到 180°、跨接缝、触及极点的面先拒绝。包围盒只筛候选，不能代替精确判断。
- 同区域多部件命中同一点只返回一次，不同区域重叠分别返回。有效小面没有格点时零行，不能静默改为最近点。要展示空区，用区域清单左连接统计结果。全缺测组 `count(*) > 0`、`count(value) = 0`、`avg(value) IS NULL`。均值按非空格点等权计算，面积权重需要单元与边界的相交面积。

## 4. 实现顺序与通过条件

| 阶段 | 工作与验收 |
|---|---|
| M0 加载与绑定 | 本机已确认 `v1.5.5 / linux_arm64`。先用 C++ 表函数薄层与 Rust 静态库验证加载、`TIMESTAMPTZ`、列表嵌套 WKB、分批输出、取消与错误回传。仅本地未签名测试使用 `duckdb -unsigned`。验证发请求前复核 `enable_external_access`，精确锁定 CLI 和构建版本 |
| M1 直接扫描 | 独立 Rust 读取库从 HTTPS 打开只读快照，连接 DuckDB 表函数，跑通固定点 `COPY` 和回读。覆盖缺变量、缺起报、坏快照、时效跨 120 h、非格点及 NULL |
| M2 区域读取 | 加入 bbox、区域列表和掩膜。真实双区域样本与下节数值一致。合成网格覆盖凹面、洞边界、洞内、多部件、重叠、空命中、极区、接缝和坏输入。用独立完整小网格与 Spatial `ST_Covers` 生成基准，按全列双向 `EXCEPT ALL` 均为空 |
| M3 首版交付 | 完成目录和变量查询、支持状态、资源限制及错误信息。显式目录加集合 ID 与直传仓库 URI 在同一快照下结果一致。用两个含同名集合的模拟目录验证来源隔离、相对链接与不同资产键名，断言缺少目录的 ID 查询零请求、直连仓库不访问 STAC。离线固定样例进入常规 CI，公开快照作为联网回归。记录版本、请求数、字节、解码块数、峰值内存和首批延迟，覆盖冷启动、相邻区域和远隔区域 |

OmO 的 `docs/spikes/dynamical-icechunk-duckdb-handoff.md` 已验证 Rust 读取、写入 Parquet 及 DuckDB 回读。扩展从该实验的 `icechunk 2.4.2`、`zarrs 0.23.14`、`zarrs_icechunk 0.7.1` 起步，独立锁定 Cargo 依赖。参考 [DuckDB 表函数 API](https://duckdb.org/docs/stable/clients/c/table_functions.html)、[Rust 模板固定版本](https://github.com/duckdb/extension-template-rs/blob/c517ec1d417cf4ed7a1d6e9925eecf7e53b001d9/Makefile) 和 [COPY](https://duckdb.org/docs/stable/sql/statements/copy.html)。模板目标与本机 CLI 有版本差异。几何判定优先评估 Rust 侧 WKB 和 GEOS，避免依赖 spatial 私有符号，打包和一致性仍需验证。

- 绑定时检查参数和外部访问权限，执行时复核权限并解析仓库、快照、变量和坐标。支持一维经纬度的 `init_time × lead_time × latitude × longitude` 及 `init_time × statistic × lead_time × y × x` 布局。后者要求显式指定 `statistic`，在结果末尾增加同名列。经度从 `[0,360)` 转到 `[-180,180)`，点、矩形与区域选择保留原始网格索引。按快照数组判断，遇到不支持的维度或编解码器明确返回原因。网络设置有限超时，受控测量禁用重试，遵守 DuckDB 禁用外部访问的配置。
- 先算每个区域的格点索引和归属，再合并所需逻辑块。避免为相距很远的区域读取整个联合矩形。单次扫描按仓库、快照、变量、块索引分派唯一任务，解码一次向多个区域分发。没有命中格点时不读变量数据块。
- 样本逻辑块为 `[1,105,121,121]`，shard 为 `[1,210,726,726]`。单点全时效跨两个逻辑块。测量 shard 索引与 HTTP Range 请求，不能把两个块当作两次请求。验收需证明小窗口没有整片下载，重叠区域不会重复解码该块。
- Tokio 任务通过有界队列向同步 DuckDB 回调交付数据块。限制并发、在途字节和掩膜内存，超预算提示缩小范围。取消、提前结束或读取失败时停止新请求，跟踪在途工作直至资源回收，网络失败不能伪装成缺测。首版依赖显式参数裁剪，普通 `WHERE` 和 `LIMIT` 不保证减少远程读取。

## 5. 可复验的真实数据基准

本次用 Python Icechunk/Zarr 读取 `v0.2.7.icechunk` 的固定快照。将前五个时效的真实 3×3 数值与源格点坐标交给 DuckDB `v1.5.5`，用示例 WKB 和 Spatial `ST_Covers` 分组，10 组点数和均值均与 Python 一致。以下是未来扩展应复现的结果。

| 查询 | 预期 |
|---|---|
| 原点 0–384 h | 209 个有限值，最小 26，最大 27.5，平均约 26.96 °C。前五个值为 26.875、26.75、26.75、26.625、26.625 |
| 原点截至 121 h | 121 行，最后时效为 120 h，下一实际时效为 123 h |
| `box` 在 0 h | 9 点，等权均值 26.8611111111 °C，最大 27 °C |
| `box` 与 `center` 在 0–4 h | 45 + 5 = 50 行，聚合得到 10 组。外框逐时均值约为 26.861111、26.75、26.583333、26.625、26.611111 °C，内框等于原点序列 |

```bash
uv run --no-project --with icechunk==2.4.2 --with zarr==3.4.2 python - <<'PY'
import icechunk, zarr, numpy as np
url = 'https://dynamical-noaa-gfs.s3.us-west-2.amazonaws.com/noaa-gfs-forecast/v0.2.7.icechunk'
s = icechunk.Repository.open(icechunk.http_storage(url)).readonly_session(snapshot_id='74SR2FAATS3DC9PB21Q0')
g = zarr.open_group(store=s.store, mode='r')
def index(axis, value):
    i, = np.flatnonzero(g[axis][:] == value)
    return int(i)
t, y, x = index('init_time', 1735689600), index('latitude', 0), index('longitude', 0)
lead = g['lead_time'][:]
b = g['temperature_2m'][t, :, y-1:y+2, x-1:x+2]
p = b[:, 1, 1]
assert len(p) == 209 and np.isfinite(p).all() and (lead <= 121*3600).sum() == 121
assert (p.min(), p.max(), round(float(p.mean()), 2)) == (26, 27.5, 26.96)
assert b[0].astype(float).mean() == 26.86111111111111
np.testing.assert_array_equal(lead[:5], np.arange(5) * 3600)
print(p[:5], b[:5].astype(float).mean(axis=(1, 2)), lead[119:123])
PY
```

导出数据应保留[来源及许可](https://dynamical.org/catalog/noaa-gfs-forecast/)。该样本署名为 NOAA NWS NCEP GFS data processed by dynamical.org from NOAA Open Data Dissemination archives. CC BY 4.0.

## 6. 后续优先级

1. **批量站点与多变量。** 传入带 ID 的站点列表，保留请求坐标和实际源坐标。共享相邻站点的解码结果。多变量先要求共用网格和时间轴，保持长表，交给 SQL `PIVOT`。
2. **版本与用量查询。** 提供快照历史、扫描前预计格点数和逻辑块数，便于每日任务固定版本、评估读取成本。再支持多起报、分析场和集合成员。
3. **区域代表点与面积权重。** 按 duckomo 的 `nearest` 区分面内代表点、实际源格点和距离，单独验收。面积加权需要定义网格单元、相交面积及缺测分母，建议另做权重表。
4. **扩展覆盖面。** 本地仓库、带凭证的对象存储、跨日界线、投影网格、虚拟块分项验证。写入 Icechunk、管理分支和内置数据导出器不在当前范围内。
