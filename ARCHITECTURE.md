# DuckIce 目标架构

DuckIce 是只读 DuckDB 扩展。核心读取器接收仓库地址和查询条件，按固定快照返回源格点。STAC 是可选的发现入口。数组读取器根据布局选择解码方式。会话层单独限制外部虚拟块的来源和目标，目前仅允许 Dynamical 的 WeatherNext 3 仓库读取其指定的 HTTPS 块前缀。

[交付路线图](ROADMAP.md) · [SQL、类型与验收数据](docs/duckice-design.md)

## 两条数据源路径

```text
仓库 HTTPS URI ───────────────────────────┐
                                         ▼
显式 STAC URL + 集合 ID → 解析 Icechunk 资产 → 仓库 URI
                                             │
                                      固定只读快照
                                             │
                                 校验数组、坐标与时间轴
                                             │
                                选择源格点、建立区域归属
                                             │
                                合并逻辑块、按需读取解码
                                             │
                                   分批输出到 DuckDB
                                             │
                                   SQL 聚合 / JOIN / COPY
```

- `icechunk_catalog(catalog_url)` 必须显式传入目录 URL。`icechunk_variables(collection_id, catalog_url := …)` 查询指定目录的变量描述。目录提示与实际快照分开校验。
- `read_icechunk` 和 `read_icechunk_regions` 共用解析规则。直接传仓库 URI 时跳过 STAC。传集合 ID 时必须同时传 `catalog_url`。来源缺失或冲突在联网前报错。
- 首版发现范围是根目录直接链接的 Collection。按相对链接的文档位置解析地址，按集合实际 ID 匹配。以媒体类型识别 HTTPS Icechunk 资产，按解析后的 URI 去重。存在歧义时报告候选，允许用户改用直连。目录缓存按目录 URL 与集合 ID 隔离。

## 模块边界

| 模块 | 负责的工作 | 交给下一层的结果 |
|---|---|---|
| DuckDB 表函数 | 绑定参数、检查外部访问权限、声明列类型、接收取消、转换错误 | 经过校验的查询条件 |
| STAC 解析 | 目录和集合发现、资产选择、变量提示 | 仓库 URI 或带原因的发现结果 |
| Icechunk 会话 | 打开仓库、解析指定快照或 `main`、维持只读视图 | 仓库与不可变快照标识、只读数据访问 |
| 数组与坐标 | 校验 Zarr 轴、单位、编码与缺测，选择起报和实际时效 | 源索引范围与坐标映射 |
| 空间选择 | 精确或最近邻单点、批量站点匹配、矩形裁剪和区域覆盖判断 | 源格点及所属站点或区域 |
| 读取与交付 | 合并块任务、读取 shard 所需范围、解码并按归属展开 | 有界数据批次与读取统计 |

## 一次扫描的约束

**快照一致性。** 绑定时离线校验参数和外部访问权限并声明固定结果列。每次执行重新检查外部访问权限并解析一次版本。所有工作线程使用同一只读快照。指定版本不可用则失败。跨查询重跑记录 `repo_uri` 和 `snapshot_id`，避免目录更新或分支推进改变结果。

**坐标与结果。** 每次扫描使用同一 `init_time × lead_time × latitude × longitude` 规则网格。支持单个 float32 变量或同一网格的多变量宽表。五维预报先按 `statistic` 标签固定统计量，再在其余四轴上共用读取计划。按真实坐标裁剪，包括降序纬度、不等间隔时效和最近邻的周期经度。`valid_time` 由 UTC 起报加实际时效计算。每列独立将缺测转为 NULL 并保留行。读取错误终止查询。站点行保留 ID、请求坐标和源格点，区域行保留 `region_id`。

**区域语义。** 沿用 duckomo 的 `STRUCT(id VARCHAR, wkb BLOB)[]` 输入与显式 `grid_lonlat` 约定。按经度、纬度解释二维 WKB。先用包围盒缩小范围，再按平面 `ST_Covers` 语义判断中心点，包含外环和洞边界，排除洞内部。同一区域的同一格点只输出一次。重叠区域各自输出，无格点时零行。`avg(value)` 表示有效点等权均值。

**读取成本。** 先将格点归属映射为逻辑块任务，以仓库、快照、变量和块索引去重。远隔区域分别裁剪，重叠区域共享解码。无命中时不读变量数据块。`read_icechunk` 与 `read_icechunk_regions` 支持宽表投影下推（未投影列跳过数据块读取，仍保留全变量布局预检）；`SELECT count(*)` 与元数据投影发出零变量块请求。默认启用每实例 32 MiB 两级不可变内存元数据缓存（`duckice_meta_cache_bytes`，绝不缓存 `main` 分支指针），并支持可选本地 `.ditl` v1 空间瓦片 LRU 缓存（`duckice_cache_dir = ''` 默认关闭）。逻辑块、物理 shard 和 HTTP 请求分别计量。常规 SQL 过滤与 `LIMIT` 不保证降低读取量。

**生命周期。** 有界队列连接异步读取和 DuckDB 同步回调。限制并发、缓冲字节和几何掩膜大小。查询取消、消费提前结束或任一任务失败时停止调度并唤醒阻塞任务。实例继续跟踪已发请求和不可中断的解码工作，按 [FFI 契约](specs/002-batch-points-multivariable/contracts/ffi-interface.md) 回收资源。网络错误终止查询。

## 已验证的技术选择

| 决策 | 落地结果 |
|---|---|
| Rust 扩展与 DuckDB ABI | 采用 C++ 薄层与 Rust staticlib，已在 `linux_arm64` 上针对 DuckDB `v1.5.4`–`v2.0.0` 构建并通过权限复核、嵌套参数与取消验证 |
| Icechunk 与 Zarr 读取 | 锁定 `icechunk 2.4.2`、`zarrs`、`zarrs_icechunk` 与 Tokio（含两处本地补丁，见 [依赖补丁](docs/dependency-patches.md)）。离线回归与多块 shard 字节对账确认按需 Range 读取不会拉取整块 shard |
| 几何实现 | 静态链接 GEOS 3.14.1（见 [GEOS 分发说明](docs/geos-distribution.md)），并与 DuckDB Spatial 的 `ST_Covers` 语义完成全网格对照 |

001 约定见[实施计划中的维护分工](specs/001-read-icechunk/plan.md#约定的维护位置)。[详细设计](docs/duckice-design.md) 保存 SQL 草案、输入限制、公开快照和 Python 对照代码。新数据提供方应通过兼容性检查接入，避免在扫描路径中添加供应商默认值。
