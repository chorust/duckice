# DuckIce 001 SQL 契约

[计划](../plan.md) · [数据模型](../data-model.md) · [验收示例](../quickstart.md)

以下均为拟实现的只读表函数。固定模式允许 DESCRIBE 离线返回列定义，远端资源不存在等错误在执行时报告。参数须在绑定时可求值，支持常量与 getvariable。显式 NULL 不作为省略参数处理。错误使当前语句失败，后续语句仍能使用连接。

## 权限与绑定

四个函数都在绑定时离线校验参数和外部访问权限。禁网时合法请求的 DESCRIBE、PREPARE 和直接查询均报 access，不发送请求，且在任何内存元数据缓存或本地 `.ditl` 瓦片缓存查找之前拦截。允许时 DESCRIBE 只返回静态列定义，PREPARE 只保存不可变参数，二者均不联网。每次 EXECUTE 或直接执行在 init_global 再查当前权限，禁用后即使准备时已授权也必须失败。`Version::Main`（省略 `snapshot_id`）每次执行均先从远端 `/repo` 解析最新分支尖端，绝不缓存 `main -> snapshot_id` 映射。先处理非法参数，再检查权限，最后才允许执行期访问。远程输入只允许匿名 HTTPS，拒绝 URI 用户信息，错误中隐去查询串。

## 数据源与发现

```sql
SELECT * FROM icechunk_catalog('https://stac.dynamical.org/catalog.json')
WHERE collection_id LIKE 'noaa-gfs%';

SELECT * FROM icechunk_variables('noaa-gfs-forecast',
    catalog_url := 'https://stac.dynamical.org/catalog.json')
WHERE variable = 'temperature_2m';
```

- icechunk_catalog 的唯一位置参数为必填 catalog_url VARCHAR。icechunk_variables 的位置参数为 collection_id VARCHAR，必填命名参数为 catalog_url VARCHAR。
- 两个扫描函数的首个位置参数 source VARCHAR 可以是匿名 HTTPS 仓库根地址或集合 ID。前者禁止传 catalog_url，后者必须显式传 catalog_url。没有默认 URL、供应商或自动目录回退。禁止将其他 URI scheme 当作集合 ID。
- 按根目录直接 child 的文档位置解析链接，匹配 Collection 实际 ID，跳过嵌套 Catalog。只读取 assets 中 type 为 application/x-icechunk 的直接 href，以集合文档为基准解析。仅 HTTPS 可用。按解析后的 URL 去重，保留尾斜杠。仅 alternate、item_assets 或 S3 不构成首版候选。不同文档同 ID 或多个不同仓库地址均视为歧义。浏览时报告原因，按 ID 扫描时拒绝打开。
- WeatherNext 3 已发布仓库的尾斜杠别名规则见 [增量 SQL 契约](../../002-batch-points-multivariable/contracts/sql-interface.md)。
- 目录结果按直接子集合返回。列依次为 catalog_url、collection_id、version、title、repo_uri、license、grid_hint、time_axes、status、reason。time_axes 为 VARCHAR[]，其他均为 VARCHAR。无法获取的描述字段留空。子链接不可访问时保留 collection_id 可为 NULL 的 unknown 行，在 reason 中标出脱敏链接及原因。
- 变量结果列依次为 variable VARCHAR、dimensions VARCHAR[]、units VARCHAR、status VARCHAR、reason VARCHAR。从 cube:variables 的键、dimensions、unit 取值，单位缺失时 units 为 NULL。每个声明变量一行，缺少变量描述时返回一条 variable 为空的 unknown 行。目录和变量状态仅为提示。candidate 表示可进一步校验，unsupported 表示已知不兼容，unknown 表示信息不足或歧义。后两者携带原因。实际扫描按快照校验。

### 失败行为矩阵

| 条件 | icechunk_catalog | icechunk_variables | read_icechunk 与 read_icechunk_regions |
|---|---|---|---|
| 未传必填目录或来源冲突 | 缺参失败 | 缺参失败 | ID 缺目录或 URI 加目录报 source。直连 URI 单独使用时不访问 STAC |
| 根目录不可读取或无效 | transport 或 catalog | 同左 | 按 ID 时同左 |
| 子文档不可读取或损坏 | 每个失败链接一行 unknown，ID 可空，保留其他行 | 已唯一匹配的集合继续。未找到且有失败项时报告 catalog 并注明解析不完整 | 按 ID 同变量查询，禁止猜测地址 |
| 完整目录中找不到指定 ID | 正常列出可见集合 | catalog | 按 ID 报 catalog |
| 不同文档同 ID | 各保留一行 unknown，仓库留空 | catalog，拒绝选择文档 | catalog，零仓库请求 |
| 唯一集合但无匹配资产或多仓库歧义 | 零候选为 unsupported，多候选为 unknown，仓库留空 | 仍列出已声明变量，继承集合限制和原因 | catalog，零仓库请求 |
| 集合缺少变量描述 | 保留资产信息，提示描述不足 | 单条 unknown，变量名留空 | 有唯一仓库时按快照实际元数据校验 |
| 外部访问被禁或用户取消 | access 或 cancelled | 同左 | 同左，不转换为子项失败 |

仅对成功读取的不同文档判断 ID 冲突。相同子链接去重。目录和变量查询只读取目录元数据，均不打开仓库。单个变量缺 unit 时 units 为 NULL，不影响其他变量。无法确认兼容性用 unknown，已知不支持用 unsupported。根连接失败为 transport，根文档结构错误为 catalog。

## 读取函数

read_icechunk(source, …) 选择一个点或一个矩形。read_icechunk_regions(source, …) 选择多个区域。两者共享下列命名参数。

| 参数 | 类型 | 约束 |
|---|---|---|
| catalog_url | VARCHAR | 按上述来源规则传递 |
| snapshot_id | VARCHAR | 可选非空 ID，省略时在每次执行开始解析一次 main |
| variable | VARCHAR | 必填，单个根组变量名，禁止路径穿越 |
| init_time | TIMESTAMPTZ | 必填，按 UTC 瞬间精确匹配，不截断小数秒 |
| min_lead_hours | BIGINT | 默认 0 |
| lead_hours | BIGINT | 必填，上限不小于下限。两端均须非负整数且换算不溢出 |

两个时效边界乘 3600 后与实际时效秒数做闭区间比较。无时效命中则零行。点和起报无精确匹配则报错。已确认缺测值输出 NULL，保留行。用户输入的小时换算溢出报 selection，源坐标、有效时间计算或微秒转换溢出报 layout，禁止截断。

| 选择 | 专有参数 | 校验 |
|---|---|---|
| 点 | latitude DOUBLE、longitude DOUBLE | 必须成对，精确匹配源坐标，不自动取最近点 |
| 矩形 | bbox DOUBLE[] | 四个有限值 west、south、east、north，闭区间，西不大于东、南不大于北 |
| 区域 | regions STRUCT(id VARCHAR, wkb BLOB)[]、region_crs VARCHAR、method VARCHAR | 前两项必填，参考固定为 grid_lonlat。method 默认且仅支持 points |

只允许一种空间选择。坐标 x 为经度，范围 [-180,180)，矩形东界可为 180。y 为纬度，范围 [-90,90]。不自动环绕或重投影。区域列表 1–4096 个，ID 非空白且按原字符串唯一，拒绝 NULL 元素、空面、无效拓扑、非二维标准 WKB、非 Polygon/MultiPolygon、触极、跨度或相邻经差达到 180° 的面。按平面 covers 选择格点中心，保留外环和洞边界，排除洞内。区域不命中时零行。

## 几何输入预算

首版沿用 duckomo 的容量上限。MiB 为 2²⁰ 字节，等于上限仍须通过其他校验。

| 计量对象 | 每区域 | 每次扫描 |
|---|---:|---:|
| 原始 WKB 字节 | 1 MiB | 16 MiB |
| 所有环的坐标对，含闭环重复点 | 65,536 | 1,048,576 |
| 几何预处理估算 G | 2 MiB | 计入下项 |
| 输入及预处理工作预算 B | — | 64 MiB |

先查列表长度和各字段字节数，再以只读游标核对计数与剩余长度。每个点占 16 字节，禁止根据未核实的计数分配。建议初值采用 G = 24 × 坐标对数 + 64 × 环数 + 128 × 面数，B = Σ(2 × (ID 的 UTF-8 字节数 + WKB 字节数) + G + 128)。覆盖输入双份副本和结构开销的估算，不承诺 GEOS 进程总内存。全部使用有检查的整数运算，预算超限或算术溢出报 resource，截断或计数与内容不符报 region_input。先完成全列表预算预检，再复制自有载荷、构造 GEOS 几何和联网。此预算与扫描时掩膜、块任务及解码缓冲分开核算。

## 结果与错误

基础列顺序如下。区域函数在末尾追加 region_id VARCHAR。无默认行序。仅 units 和 value 可为空。

```text
repo_uri VARCHAR, snapshot_id VARCHAR, variable VARCHAR, units VARCHAR,
init_time TIMESTAMPTZ, lead_time_sec BIGINT, valid_time TIMESTAMPTZ,
latitude DOUBLE, longitude DOUBLE, value FLOAT
```

错误分类用于回归断言，具体说明允许随诊断改进。参数名或类型错误可由宿主绑定器直接报告。

| 类别 | 条件 |
|---|---|
| source / catalog | 缺失或冲突来源、根目录失败、集合不唯一、无唯一可用资产 |
| access / transport | 宿主禁网、超时、远端中断。禁止在诊断中包含凭证 |
| snapshot / layout | 版本不存在、变量不存在、坐标或编码不受支持 |
| selection / region_input | 无效时空条件、区域输入非法 |
| resource / cancelled | 超预算、用户中断。宿主原生取消错误同样有效 |
| internal | 内部 ABI 版本或批次布局不匹配、捕获到内部异常 |
