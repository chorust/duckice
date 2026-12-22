# Feature Specification: 批量多站点读取与多变量宽表扫描

**Feature Branch** `main`（规格号 `002-batch-points-multivariable`）

**Created** 2026-12-20

**Status** 已通过 DuckDB v1.5.5 本地验收，待发布验收

**Input** 延续 `001-read-icechunk` 与 [路线图](../../ROADMAP.md) 后续候选 #1：在 `read_icechunk` 中支持批量站点输入（默认最近源格点并共享块读取），在 `read_icechunk` 与 `read_icechunk_regions` 中支持同网格同时间轴的多变量宽表扫描。

## User Scenarios & Testing *(mandatory)*

### User Story 1 - 一次查询批量场站的预报序列 (Priority: P1)

气象或新能源业务分析人员有一批场站（经纬度不在规则格点中心），希望一次调用 `read_icechunk` 传入站表列表，按最近源格点取回全部站点的预报，同时保留请求坐标与实际源格点，相邻站点自动共享数据块读取。

**Why this priority** 真实业务站点几乎不落在 0.25° 格点上，逐站循环调用会重复开仓、重复读坐标并重复下载相邻站点所在的数据块。

**Independent Test** 使用本地受控 HTTPS 夹具生成多变量规则网格快照，传入落在同一格点、同一逻辑块不同格点、跨经度接缝（`-179.9°` 与 `179.9°`）以及远隔逻辑块的站点列表，核对输出值、请求坐标、源格点、行数与实际传输字节/解码块数。

**Acceptance Scenarios**

1. **Given** 一批包含非格点坐标的场站列表，**When** 以默认 `match := 'nearest'` 调用 `read_icechunk(..., points := ...)`，**Then** 每个站点按纬度和周期经度分别匹配最近源格点，返回 `point_id`、`requested_latitude`、`requested_longitude` 以及实际源 `latitude`、`longitude`。
2. **Given** 两个不同 ID 的站点映射到同一个源格点（或同一逻辑块内的两个不同格点），**When** 一次批量读取，**Then** 两个站点均各自输出完整行，而该逻辑块只下载和解码一次。
3. **Given** 站点经度位于 `179.9°`，源经度轴为 `[-180.0, -179.75, ..., 179.75]`，**When** 使用 `match := 'nearest'`，**Then** 按周期距离匹配到 `-180.0°`（距离 `0.1° < 0.15°`）；若与两个相邻格点严格等距，确定性地选择较小的源索引。
4. **Given** 用户显式传入 `match := 'exact'`，**When** 任一站点不在源格点上，**Then** 查询以 `selection` 错误失败，不静默丢弃站点或回退到最近点。

### User Story 2 - 一次扫描读取多个同网格变量为宽表 (Priority: P1)

分析人员需要同时使用温度、10 米风速分量（U/V）等多个变量计算衍生指标（如风速模长 `sqrt(wind_u_10m^2 + wind_v_10m^2)`），希望在 `read_icechunk`（单点、矩形、批量站点）和 `read_icechunk_regions` 中传入 `variables := [...]`，直接得到每变量一列的宽表，且整个查询只打开一次仓库、只读取一次坐标轴。

**Why this priority** 多次单变量查询再 SQL JOIN 既增加网络往返与坐标重复读取，又要求调用方手动固定同一 `snapshot_id` 防止分支推进导致变量版本错位。

**Independent Test** 在受控 HTTPS 夹具中用 `variables := ['temperature_2m', 'wind_u_10m', 'wind_v_10m']` 分别执行单点、矩形、批量站点与多区域查询，验证宽表列名与列序、各变量独立缺测（某变量为 NULL 不影响同行其他变量）、单次坐标读取以及总内存预算拦截。

**Acceptance Scenarios**

1. **Given** 同一快照下有多个共享 4 维坐标轴的 float32 变量，**When** 传入 `variables := ['temperature_2m', 'wind_u_10m', 'wind_v_10m']`，**Then** 结果按传入顺序直接输出 `temperature_2m`、`wind_u_10m`、`wind_v_10m` 三个 `FLOAT` 列，坐标数组仅读取一次，所有变量严格来自同一个 `snapshot_id`。
2. **Given** 某格点在某时效上 `wind_u_10m` 为缺测而 `temperature_2m` 有效，**When** 宽表查询该点，**Then** 该行保留，`temperature_2m` 为有效值、`wind_u_10m` 为 `NULL`；所有变量均缺测时行仍保留。
3. **Given** `variables` 中包含一个存在额外维度、不支持编码或不存在的变量，**When** 执行查询，**Then** 在读取任何变量数据块前报 `layout` 错误并指出问题变量。
4. **Given** 两个变量共享相同的 4 维坐标轴但拥有不同的内部 chunk/shard 形状，**When** 一次宽表查询这两个变量，**Then** 各自按自身块布局规划解码，仍按 `(lead_time, latitude, longitude)` 正确对齐输出宽行。

### User Story 3 - 保持 001 行为完全向后兼容 (Priority: P1)

现有使用 `variable := '...'` 的单点、矩形与区域查询无需任何修改即可继续运行，列名、类型、匹配语义与错误分类保持不变。

**Independent Test** 运行完整的 001 离线回归与公开 GFS 基准套件，结果与 001 一致。

**Acceptance Scenarios**

1. **Given** 现有 001 单变量 SQL 语句，**When** 不做修改直接执行，**Then** 单点默认仍为精确匹配（非格点报错），列结构与 `001` 逐列一致。
2. **Given** 对宽表或批量站点查询执行 `DESCRIBE` 或 `PREPARE`，**When** 外部访问允许，**Then** 离线完成绑定并返回准确的静态列定义，不发起网络请求；禁网时报错且零网络请求。

### Edge Cases

- `variable` 与 `variables` 同时传入或同时省略，或任一显式传 `NULL`，或 `variables` 为空列表 / 超过 64 个变量 → 绑定期拒绝。
- `variables` 存在大小写不敏感重复（如 `['t2m', 'T2M']`），或与本次输出的元数据列名冲突（如 `['latitude']`、`['point_id']`、`['region_id']`） → 绑定期拒绝，避免 DuckDB 宽表列名冲突或静默改名。
- `read_icechunk` 中 `latitude`/`longitude`、`bbox`、`points` 三者出现 0 个或多个 → 绑定期拒绝；`bbox` 与 `match` 同时传入，或 `read_icechunk_regions` 传入 `points`/`match` → 绑定期拒绝。
- `points` 为空或超过 4096 个、含 NULL 元素/字段、空白或重复 `id`、非有限或越界经纬度（`lat ∉ [-90, 90]`、`lon ∉ [-180, 180)`）、ID 字节超预算 → 绑定期拒绝，零网络请求。
- `points` 配合 `bbox` 外的空时效区间（合法 `min_lead_hours..lead_hours` 无匹配时效），或空矩形/空区域搭配多变量：仍校验全部请求的变量元数据，零变量数据块请求，返回零行。
- 宽表输出行缓冲 + 最大块解码工作内存超过 128 MiB 预算 → 在读取任何变量数据块前报 `resource` 错误。
- 取消、超时与外部访问禁用沿用 001 全部预算与清理不变量，不泄露借出批次或句柄。

## Requirements *(mandatory)*

### Functional Requirements

- **FR-001（多变量选择）** `read_icechunk` 与 `read_icechunk_regions` 均接受可选命名参数 `variables VARCHAR[]`，与 `variable VARCHAR` 严格二选一。列表长度 `1..=64`，元素非空、合法根组变量名、ASCII 大小写不敏感去重，且不得与当前查询输出的元数据列名（大小写不敏感）冲突。
- **FR-002（宽表输出）** 传入 `variables` 时（含单元素列表），输出宽表：去掉 `variable`、`units`、`value` 三列，在固定元数据列之后按 `variables` 传入顺序追加 `<var_1> FLOAT, ..., <var_N> FLOAT`。传入 `variable` 时保持 001 单变量列结构不变。
- **FR-003（多变量一致性校验）** 一次扫描仅打开一次仓库、解析一次快照、读取一次 4 个坐标数组。所有请求变量必须存在、与该 4 维坐标轴形状完全一致，并全部通过 001 编码与缺测元数据检查后，方可调度变量块读取。允许各变量内部 chunk/shard 形状不同。
- **FR-004（批量站点参数）** `read_icechunk` 新增可选命名参数 `points STRUCT(id VARCHAR, latitude DOUBLE, longitude DOUBLE)[]`，与 `latitude`/`longitude` 和 `bbox` 三选一。接受 `1..=4096` 个站点，ID 非空白且精确唯一，坐标有限且满足 `latitude ∈ [-90, 90]`、`longitude ∈ [-180, 180)`，ID 长度与总量受预算限制。
- **FR-005（批量站点输出）** 传入 `points` 时，输出在基础列之后保留 `point_id VARCHAR`、`requested_latitude DOUBLE`、`requested_longitude DOUBLE`（宽表模式位于元数据列末、变量列前；单变量模式追加在 `value` 之后），`latitude` 和 `longitude` 始终为匹配到的实际源格点坐标。
- **FR-006（格点匹配模式）** `read_icechunk` 新增可选命名参数 `match VARCHAR`，允许 `'exact'` 或 `'nearest'`。`points` 默认 `'nearest'`；单点 `latitude`/`longitude` 默认 `'exact'`（显式传入 `'nearest'` 时同样生效）；`bbox` 禁止传入 `match`。
- **FR-007（最近邻规则）** `nearest` 在纬度轴按绝对差 `|lat_src - lat_req|` 取最小，在经度轴按 360° 周期距离 `min(|lon_src - lon_req|, 360 - |lon_src - lon_req|)` 取最小；严格等距时确定性选择较小的源数组索引。单点或批量任一站点在 `exact` 模式下未命中时均报 `selection` 错误。
- **FR-008（块复用与预算）** 多个站点映射到相同源格点或落入同一逻辑块时，每个变量的同一逻辑块只读取与解码一次，再按站点归属展开。宽表结果缓冲与解码缓冲统一计入 128 MiB 每执行预算，超限在变量块读取前报 `resource` 错误。
- **FR-009（离线绑定与权限）** 绑定期离线校验新增参数、列名冲突和输入预算。依赖快照元数据的掩膜、任务、结果和解码预算在执行期、读取变量块前预检。`DESCRIBE` 与 `PREPARE` 不联网。外部访问禁网和取消语义与 001 一致。
- **FR-010（向后兼容）** 001 的全部 SQL 接口、返回列、错误分类、离线测试和公开基准保持通过。

### Key Entities

- **多变量请求（VariableList）**。1–64 个已校验根组变量名；决定输出为单变量长表还是宽表，以及待打开的 `DataArray` 集合。
- **站点列表（PointList）**。1–4096 个 `(point_id, requested_latitude, requested_longitude)` 请求记录及其匹配模式（`nearest` / `exact`）。
- **站点归属（PointMembership）**。`(lat_index, lon_index) → Vec<station_idx>`，与 `Membership`（区域归属）同构，确保多站点共享源格点与逻辑块解码，同时展开为逐站行。
- **多变量列式结果（WideColumnBuffer）**。固定行键 `(lead_time_sec, valid_time_micros, lat, lon, entity_idx)` 加按变量分列的 `Vec<f32>` 与有效位缓冲，避免逐行小分配，直接交付 FFI `DuckIceColumn`。

## Success Criteria *(mandatory)*

### Measurable Outcomes

- **SC-001（批量站点正确性与复用）** 在无重试的受控 HTTPS 夹具中：两个不同站点映射到同一源格点（或同一逻辑块不同格点）时，输出行数随站点翻倍，而变量传输字节与解码块数与单站点完全相同；远隔站点分别读取各自逻辑块；跨接缝（`179.9° → -180.0°`）及等距破平（取较小源索引）100% 匹配基准。
- **SC-002（多变量宽表正确性与坐标复用）** 一次查询 3 个变量（`temperature_2m`、`wind_u_10m`、`wind_v_10m`）分别覆盖单点、矩形、批量站点与多区域：输出列序与数值逐元素匹配独立 Python Icechunk/Zarr 基准；不同变量的独立缺测互不影响；坐标轴总请求数与单变量查询完全相同（零重复坐标请求）。
- **SC-003（异构块形状兼容）** 两个共享坐标轴但 chunk 形状不同的变量在一次宽表查询中结果与独立单变量查询 JOIN 零差异。
- **SC-004（绑定预检与错误隔离）** 变量冲突、重复/非法站点、`match` 冲突、缺失或额外维度变量、超 128 MiB 预算等反例均返回规范错误分类，其中绑定期与预检错误均满足零网络/零变量块请求；取消后同连接可继续执行 `SELECT 1`。
- **SC-005（公开 GFS 回归与 001 零退化）** 001 离线套件（11 项）和公开 GFS 基准全部通过；新增公开 GFS 批量多站点多变量基准（固定快照 `74SR2FAATS3DC9PB21Q0`）与独立 Python 基准逐行一致。

## Assumptions

- 首版多变量要求所有请求变量共享同一 4 维坐标轴（`init_time × lead_time × latitude × longitude` 形状与轴名完全一致）且均为 float32 支持编码。混合不同网格分辨率或混合 3D/4D 变量不在本规格范围内。
- 宽表模式不输出逐变量 `units` 列；调用方通过 `icechunk_variables(...)` 或单变量 `variable := ...` 查看单位。
- 仍保持只读、匿名 HTTPS、单 `init_time` 与 001 的执行/并发/内存预算上限。
