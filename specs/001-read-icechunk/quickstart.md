# 001 验收指南

[计划](plan.md) · [SQL 契约](contracts/sql-interface.md) · [独立 Python 基准](../../docs/duckice-design.md)

仓库包含可构建的 DuckDB 扩展。经验证的平台为 DuckDB v1.5.5、`linux_arm64`，Rust 1.100.0；须使用与扩展完全匹配的 DuckDB CLI。准备 Git、CMake、C++17 编译器、Python 3 和可写临时目录，依赖版本由 Cargo.lock 与 DuckDB 子模块固定。区域示例需使用同版本 Spatial 扩展生成 WKB。测试构建只用于本地验收；不要对不受信任的扩展启用 unsigned。

## 构建与离线回归

```bash
duckdb :memory: 'SELECT version(); PRAGMA platform;'
git submodule update --init --recursive
make release
make test-offline
```

验收构建目标为 v1.5.5 / linux_arm64。离线测试使用 loopback HTTPS 服务、合成仓库和目录夹具，不访问公网；通过后可单独执行固定公开样本回归：

```bash
make test-online
```

此目标需能访问公开仓库，独立比对每个时效和值、版本及坐标。上游不可用时明确记录阻塞，不用其他版本替代。以下手工检查用同一会话，避免覆盖既有文件。

```bash
artifact="$PWD/build/release/duckice.duckdb_extension"
workdir=$(mktemp -d)
cd "$workdir" && duckdb -unsigned -init /dev/null -cmd "LOAD '$artifact';" :memory:
```

## 离线验收的必查证据

在 test-offline 的独立测试构建中执行下列检查。CLI 手工示例仅用于核对输出，不能取代服务端日志。所有门槛和阈值以 [计划](plan.md#执行预算与取消验收) 为准。

| 场景 | 通过证据 |
|---|---|
| 授权对照 | 同一连接、同一端点。先 DESCRIBE 与 PREPARE，日志无新增请求。EXECUTE 取回本次随机标记，请求数上升。记录基线，禁网再执行同一准备语句，报 access 且计数不变。新禁网连接先加载扩展再关权限，验证绑定也失败 |
| 几何与打包 | 两种加载顺序都实际调用 Rust 探针和 Spatial。版本正确，内部、边界和外部分别为真、真、假。发布包无探针，M2 用正式区域函数复验 |
| 跨语言批次 | 保存 [FFI 检查](contracts/ffi-interface.md#m0-验收) 的两侧布局对照、跨批次值、异常释放计数 |
| 取消与收尾 | 在各阶段屏障后中断，保存每轮 t0–t3 和请求 ID。含四个慢目录子项及至少一个排队项，取消后不得发起排队请求，不能将取消伪装成 unknown |
| 区域与字节 | 检查输入预算边界、超限零请求、[Range 分账算例](plan.md#range-计量与-sc-005)、单区非零负载、双区两倍行数和空区零变量字节 |
| 兼容性 | 逐项核对 [编码矩阵](research.md#首版编码兼容矩阵) 及 [目录失败矩阵](contracts/sql-interface.md#失败行为矩阵) 的成功行、状态与错误 |

## 固定点与导出

```sql
SET TimeZone = 'UTC';
SET VARIABLE repo = 'https://dynamical-noaa-gfs.s3.us-west-2.amazonaws.com/noaa-gfs-forecast/v0.2.7.icechunk';
SET VARIABLE snap = '74SR2FAATS3DC9PB21Q0';
SET VARIABLE run_at = TIMESTAMPTZ '2025-01-01 00:00:00+00';
CREATE TEMP TABLE point_sample AS
SELECT * FROM read_icechunk(getvariable('repo'),
    snapshot_id := getvariable('snap'), variable := 'temperature_2m',
    init_time := getvariable('run_at'), lead_hours := 384,
    latitude := 0.0, longitude := 0.0);
SELECT count(*), count(value), min(value), max(value), round(avg(value), 2),
       count(DISTINCT snapshot_id), min(lead_time_sec), max(lead_time_sec)
FROM point_sample;
SELECT lead_time_sec FROM point_sample WHERE lead_time_sec BETWEEN 120*3600 AND 124*3600 ORDER BY 1;
COPY point_sample TO 'point.parquet' (FORMAT PARQUET);
SELECT count(*) AS differences FROM (
  (FROM point_sample EXCEPT ALL FROM read_parquet('point.parquet'))
  UNION ALL
  (FROM read_parquet('point.parquet') EXCEPT ALL FROM point_sample)
) d;
```

预期依次为 209、209、26、27.5、26.96、1、0、1382400。时效子集为 432000 和 442800 秒。Parquet 双向差异为 0。此处仅检查回读一致性，独立值对照由联网回归执行。

## 重叠区域

```sql
LOAD spatial;
SET VARIABLE regions = [
  struct_pack(id := 'box', wkb := ST_AsWKB(ST_GeomFromText(
    'POLYGON((-0.25 -0.25,0.25 -0.25,0.25 0.25,-0.25 0.25,-0.25 -0.25))'))::BLOB),
  struct_pack(id := 'center', wkb := ST_AsWKB(ST_GeomFromText(
    'POLYGON((-0.1 -0.1,0.1 -0.1,0.1 0.1,-0.1 0.1,-0.1 -0.1))'))::BLOB)
];
SELECT region_id, lead_time_sec, count(*) AS n, round(avg(value), 6) AS mean_c
FROM read_icechunk_regions(getvariable('repo'),
    snapshot_id := getvariable('snap'), variable := 'temperature_2m',
    init_time := getvariable('run_at'), lead_hours := 4,
    regions := getvariable('regions'), region_crs := 'grid_lonlat')
GROUP BY ALL ORDER BY 1, 2;
```

应返回十组。box 每组 9 点，均值为 26.861111、26.75、26.583333、26.625、26.611111。center 每组 1 点，依次为 26.875、26.75、26.75、26.625、26.625。

## 显式目录与拒绝路径

```sql
SELECT * FROM icechunk_catalog('https://stac.dynamical.org/catalog.json')
WHERE collection_id LIKE 'noaa-gfs%';
SELECT * FROM icechunk_variables('noaa-gfs-forecast',
    catalog_url := 'https://stac.dynamical.org/catalog.json')
WHERE variable = 'temperature_2m';
```

核对集合来源、仓库地址和变量维度。仅在目录仍指向上述固定仓库时才对照历史快照。不同版本指向必须单独报告。

```sql
SELECT * FROM icechunk_variables('noaa-gfs-forecast');
SET enable_external_access = false;
SELECT * FROM icechunk_catalog('https://stac.dynamical.org/catalog.json');
SELECT 1;
```

在交互模式逐条执行。两次元数据查询分别报告缺目录与外部访问受限，最后返回 1。此公网示例只核对错误和会话可用性。请求数由上述离线对照独立验证。关闭本次连接后再继续联网测试。
