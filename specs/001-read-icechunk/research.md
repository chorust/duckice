# 001 技术调研与决策

[实施计划](plan.md) · [功能规格](spec.md)

本轮依据四项只读调研及既有数据基准选择实现路径。源码能力、独立对照与未来扩展验收分开记录。

## DuckDB 宿主与异步读取

**决定**　DuckDB v1.5.5 的 C++ 表函数薄层链接 Rust staticlib。使用官方扩展构建工具和 EXTENSION_STATIC_BUILD，生成带匹配元数据的可加载产物。锁定 [v1.5.5 源码](https://github.com/duckdb/duckdb/tree/d8cdaa33fda8df955cc76ef58a280f68f4cd43fa)，避免复用邻仓当前 v1.5.4 检出。每个 DuckDB 版本和平台分别构建。

**依据**　[稳定与非稳定扩展接口](https://github.com/duckdb/duckdb/blob/v1.5.5/src/include/duckdb_extension.h#L759-L762) 和 [C 表函数回调](https://github.com/duckdb/duckdb/blob/v1.5.5/src/main/capi/table_function-c.cpp#L123-L168) 显示嵌套参数可表达，但稳定 API 缺执行期间直接访问当前查询上下文的能力。C++ 绑定与执行初始化分别检查 [EnableExternalAccessSetting](https://github.com/duckdb/duckdb/blob/v1.5.5/src/include/duckdb/main/settings.hpp#L707-L718)。不得将授权缓存到准备语句。扫描短时轮询 [IsInterrupted](https://github.com/duckdb/duckdb/blob/v1.5.5/src/main/client_context.cpp#L1189-L1198)，覆盖等待网络期间。小时参数保留原始类型再校验，避免 [自动转换](https://github.com/duckdb/duckdb/blob/v1.5.5/src/planner/binder/tableref/bind_named_parameters.cpp#L34-L36) 将 1.5 舍入为 2。

**备选与验证**　纯 Rust 稳定 C API 更便于发布，当前权限与中断要求优先。非稳定 C 接口同样需锁版本且缺少执行回调上下文。M0 必须在真实 CLI 验证加载、禁网重执行与阻塞取消。实验失败时先修复宿主桥接，不能跳过权限检查。

## 远程数组、快照与取消

**决定**　独立 Cargo 锁文件，目标 Rust 1.100.0 与交接记录一致，本机默认 1.96.0，M0 安装并显式选择目标工具链。沿用 [交接实验的公开样本](../../docs/duckice-design.md)。icechunk 2.4.2 和 zarrs_icechunk 0.7.1 禁默认特性并启用 object-store-http。zarrs 0.23.14 保留默认特性并启用 async、bitround。Tokio 1.54.2 使用多线程、同步、时间和宏特性，serde_json 至少 1.0.157。目录 JSON 另用 reqwest 与 url。第一版只接受已验证的原生数组，禁用虚拟数据解析。

**依据**　[Icechunk Repository](https://docs.rs/crate/icechunk/2.4.2/source/src/repository.rs) 的 readonly_session 解析快照并保存实际 ID。采用每次执行一次，所有任务共享 AsyncIcechunkStore。固定输出模式使绑定阶段不必联网。此决定细化了早期草案的绑定时固定方案，避免 PREPARE 长期复用旧授权或旧 main。

**备选与验证**　按每个区域请求大切片会重复解码。按 [有效子块网格](https://docs.rs/crate/zarrs/0.23.14/source/src/array/array_sharded_ext.rs) 生成唯一任务，按 shard 分组，使用 [异步子块读取](https://docs.rs/crate/zarrs/0.23.14/source/src/array/array_async_sharded_readable_ext.rs) 及短生命周期索引缓存。非分片数组使用普通逻辑块读取。源样本单个逻辑块约 5.86 MiB，原点全时效跨两个块。不能由此推断两次请求。

[适配器](https://docs.rs/crate/zarrs_icechunk/0.7.1/source/src/lib.rs) 可传递起始范围和尾部范围，经 [Icechunk 对象层](https://docs.rs/crate/icechunk-arrow-object-store/2.4.2/source/src/lib.rs) 到 HTTP。外层编码可能导致整片读取。测试服务记录 206 和 Content-Range，故意返回 200 或错误范围时必须报错，确认小窗口没有整片下载。未验证的编码组合拒绝扫描。

**取消边界**　关闭 manifest 预加载。[仓库打开](https://docs.rs/crate/icechunk/2.4.2/source/src/repository/builder.rs) 可能派生任务，[Tokio 阻塞任务](https://docs.rs/tokio/1.54.2/tokio/task/fn.spawn_blocking.html) 启动后不能强杀。请求入口必须拦截取消后的派发，句柄释放与剩余受管任务回收分开计时。若上游默认实现无法拦截派生请求，改用可注入传输层并按 [计划](plan.md#执行预算与取消验收) 重测。

## 首版编码兼容矩阵

本次用 Python Icechunk 2.4.2、Zarr 3.4.2 读取 [固定仓库与快照](../../docs/duckice-design.md) 中五个数组的 metadata。下表区分样本事实与待实现的离线变体。所有来源使用同一套规则，不能按集合 ID 或域名放行。

| 角色 | 实测类型与单位 | 物理布局 | 读取规则 |
|---|---|---|---|
| init_time | int64，seconds since 1970-01-01，proleptic_gregorian | 普通 B8 | UTC epoch 秒，转换到微秒检查溢出。存储 fill 为 0，不能仅据此将真实 epoch 0 判为缺测 |
| lead_time | float64，seconds | 普通 B8 | 属性 dtype 虽写 timedelta64[us]，仍按实际秒值读取。只接受有限、非负、≤ 2⁵³−1 的整数秒。1800 合法，0.5 非法。与起报相加和转换微秒均须检查溢出 |
| latitude、longitude | float64，degree_north、degree_east | 普通 B8 | 有限、规则、严格单调，值域按 SQL 契约，允许降序纬度 |
| 数据变量 | float32，样本单位 degree_Celsius | sharding_indexed 内层 B4，索引在末尾 | 样本内块 [1,105,121,121]，物理 shard [1,210,726,726]。形状按实际元数据计算。单位未知输出 NULL |

B4/B8 表示依次使用 bytes(little) 和 Blosc(zstd, clevel=3, shuffle=shuffle, blocksize=0)，typesize 分别为 4 或 8。分片索引依次使用 bytes(little)、crc32c，分片外没有附加编码。首版还规划支持同一 B4 的普通未分片变量和索引在开头的分片变量，两者须分别通过离线正例。坐标数组和数据数组分别校验。未列出的类型、编码组合、额外压缩层、虚拟引用或非恒等 scale_factor/add_offset 报 layout，并注明数组和失败原因。

变量 NaN、已确认的 _FillValue 或 missing_value 转 NULL。样本 _FillValue 为编码后的 NaN，先按元数据约定解码，禁止把编码文本直接当数值。有限填充值须有明确缺测声明，正常存储默认值不能一概丢弃。无法解释的缺测声明报 layout。合法缺块按 Zarr 填充值还原再应用缺测规则，缺失被清单引用的对象报 transport。坐标缺块或非有限值报 layout，不合成时间或位置。

### 五维统计预报编码增量

五维变量使用 `init_time × statistic × lead_time × y × x`，数据类型为 `float32`。`init_time`、`lead_time`、`y` 和 `x` 沿用上述 B8 编码和相应时间、纬度、经度单位。`x` 是 `[0, 360)` 内严格升序或降序的一维轴。`statistic` 是单位为 `1` 的一维 UTF-8 标签数组，使用 `vlen-utf8` 和 `zstd`，各标签必须非空白且唯一。

数据块形状为 `[1, 1, 1, y, x]`，使用小端 `bytes` 和 `zstd`，可在两者之前配置 `scale_offset`。解码按 `encoded / scale + offset` 应用逆变换。读取变量数据前按固定快照清单预检所选压缩层大小，将结果缓冲、编码层和解码工作缓冲合并计入 128 MiB 预算。虚拟块授权见 [架构边界](../../ARCHITECTURE.md)。

## WKB 与多边形

**决定**　Rust 校验标准二维 WKB，GEOS 3.14.1 C API 检查拓扑和执行 covers。预检字节序、类型 3/6、子面、计数与长度、闭环、尾随字节、有限坐标和经纬度边界。拒绝 EWKB、EMPTY、跨接缝和触极。每个几何工作线程持有自己的 GEOS 上下文，在同一线程内构建和销毁 prepared geometry，不跨异步挂起点共享裸指针。GEOSPreparedCovers_r 返回 2 必须报错。

**依据**　参照 duckomo bcdb8c0 的 src/scan/region_input.cpp 与 region_geometry.cpp，以及 [GEOS C API](https://libgeos.org/usage/c_api/)。worker 在本机缓存动态库上对照 DuckDB Spatial，四种几何、2916 次判断零差异。GEOS 解析器单独使用会接受部分带尾随字节、SRID 或空几何的输入。

**M0 前置验证**　由 Rust 侧实际链接 GEOS。测试构建提供独立探针，调用 GEOSversion、读取固定 WKB、准备几何，分别对内部点、边界点、外部点断言 covers 为真、真、假。检查实际版本及动态依赖，并分别在 spatial 加载前后执行两侧查询。发布构建不注册探针，M2 再用正式区域查询复测。

**备选与验证**　纯 Rust 方案可降低打包成本，但边界一致性尚缺同等证据。首个本地构建尝试 geos 11.1.1 的 static、v3_14_0 特性，锁定 geos-sys 2.0.9 和 [geos-src 0.2.4](https://docs.rs/crate/geos-src/0.2.4/source/source/Version.txt)。[0.2.5](https://docs.rs/crate/geos-src/0.2.5/source/source/Version.txt) 源码标记为开发版本。M0 检查 C++17、CMake、符号隔离及与 spatial 的双向加载顺序。发布前审查 LGPL 2.1 许可、源码与重新链接材料。静态分发条件不满足时改为独立动态 GEOS C 库并复验。

## 显式 STAC 与元数据

**决定**　首版支持根目录直接 child、Collection 直接资产、HTTPS、显式 catalog_url。按实际 ID 和媒体类型识别。仅处理直接 href，不遍历 alternate、Item 或嵌套目录。展示时子文档局部失败保留原因。四个函数绑定时离线检查参数和权限，每次执行在 init_global 复核权限后方可请求资源，详见 [权限与绑定](contracts/sql-interface.md#权限与绑定)。根失败终止。目录请求并发上限初值 4，单次超时 10 秒，禁用自动重定向，诊断不输出 URL 用户信息或查询参数。

**依据**　[STAC 链接](https://github.com/radiantearth/stac-spec/blob/v1.1.0/commons/links.md)、[资产](https://github.com/radiantearth/stac-spec/blob/v1.1.0/commons/assets.md)、[Datacube](https://github.com/stac-extensions/datacube/blob/v2.2.0/README.md) 与 [GFS 实例](https://stac.dynamical.org/noaa-gfs-forecast/collection.json)。实测根目录有 55 个直接子链接，GFS 有 25 个变量。temperature_2m 的单位字段为 unit。lead_time 的类型为 other，不能靠 temporal 标签推测时效。直接 HTTPS 与备用地址指向同一仓库。

**备选与验证**　按供应商模板拼路径或硬编码资产键会误判其他目录。构造 A/B 两套根目录，链接 ./meta/42.json，资产键 weather-store，地址 ../stores/current。另设错误媒体类型但键名 icechunk-https 的干扰项。按 A→B→A 访问，核对地址和不同源值。重复同一 URL 只算一次，两个不同候选拒绝扫描。
