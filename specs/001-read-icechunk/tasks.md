# Tasks: DuckIce 001 直接读取与区域查询

依据 [规格](spec.md)、[实施计划](plan.md)、[研究](research.md)、[数据模型](data-model.md)、[SQL 契约](contracts/sql-interface.md)、[FFI 契约](contracts/ffi-interface.md) 和 [验收指南](quickstart.md)。路径相对仓库根目录。以下是待执行任务，测试任务来自规格列出的独立测试和 SC-001 至 SC-005。

规范与样例的维护位置见[计划](plan.md#约定的维护位置)。每阶段按编号执行，同一小节内连续的 `[P]` 任务在该组前置工作完成后可并行，全部完成再进入下一项。US3 可提前启动的范围见依赖图。测试先验证能捕获目标失败，故事验收时再要求全绿。所有真实联网样本只进入显式联网目标。

## Phase 1 — Setup · 工程初始化

**目标** 建立可重复的双语言构建和测试入口。

- [X] T001 在 `.gitmodules` 注册 `duckdb/` 并锁定 v1.5.5 提交 `d8cdaa33fda8df955cc76ef58a280f68f4cd43fa`，在 `rust-toolchain.toml` 固定 Rust 1.100.0，核对 CLI 版本与 linux_arm64 平台。
- [X] T002 在 `Cargo.toml`、`crates/duckice-core/Cargo.toml` 和 `crates/duckice-ffi/Cargo.toml` 建立 Rust 2021 workspace、库入口和 staticlib，按研究记录锁定 Icechunk、Zarr、Tokio、HTTP 及 GEOS 依赖和特性，生成并校验 `Cargo.lock`。
- [X] T003 在 `CMakeLists.txt`、`extension_config.cmake` 和 `src/duckice_extension.cpp` 接入 C++17、DuckDB 官方扩展构建与 Rust 静态库，生成带版本元数据的最小扩展。
- [X] T004 在 `Makefile` 和 `test/integration/run.py` 接通 `make release`、`make test-offline`、`make test-online`，分离本地与公网用例，发现零用例时报明原因。默认产物为 `build/release/duckice.duckdb_extension`。支持独立 BUILD_DIR、CARGO_TARGET_DIR 和测试临时目录。

**检查点** 干净检出能按锁定依赖构建，记录宿主和工具链版本。测试入口不可把未实现的场景报告为通过。

## Phase 2 — Foundational · M0 宿主与执行基础

**目标** 在真实 DuckDB 中用测试数据验证生命周期。通过本阶段后才能开始用户故事。

- [X] T005 [P] 在 `test/fixtures/https_server.py` 建立本地 TLS 服务、测试信任链和请求日志，支持 Range、延迟、中断、错误响应、按对象和区间累计实际响应字节，禁止访问公网。提供每次请求独立的随机响应标记、请求 ID、受控阻塞屏障与分阶段时间戳，供正反对照和取消测试使用。
- [X] T006 [P] 在 `test/sql/host.test` 定义仅测试构建使用的表函数验收，覆盖 TIMESTAMPTZ、数值列表、嵌套 STRUCT、含零字节 WKB、跨向量批次和 NULL。增加超过两倍向量容量的变长列、空列表、NULL 列表及子元素、跨段偏移和有效位断言。
- [X] T007 [P] 在 `test/integration/packaging_check.py` 检查扩展导出表、加载版本和平台，分别先加载 spatial 和先加载 duckice，执行两侧几何冒烟检查。要求 Rust 探针实际报告 GEOS 版本，并以同一 WKB 对内部、边界、外部三点调用 prepared covers，断言真、真、假。对 make release 产物查询 duckdb_functions() 并断言两个探针均不存在，调用均须报函数未注册。
- [X] T008 在 `src/include/duckice_ffi.h` 与 `crates/duckice-ffi/src/lib.rs` 定义 start、next、release_batch、cancel、close，明确长度、所有权、有效位、错误释放和 panic 隔离，加入同步与异步失败测试。按 FFI v1 加入 runtime_create、runtime_destroy、free_error 和 C++/Rust 布局对照，覆盖错误版本、畸形偏移、输入复制、借用批次分段释放及错误释放计数。
- [X] T009 在 `crates/duckice-core/src/runtime.rs` 建立每数据库实例共享的有界 Tokio 运行时，限制每执行两批缓冲、两个解码任务及五分钟截止时间，关闭时回收活动执行。由实例跟踪器接管句柄关闭后仍在收尾的任务及许可，销毁前排空。
- [X] T010 在 `crates/duckice-core/src/transport.rs` 统一 HTTPS 校验、超时、诊断脱敏及取消检查，按实际 HTTP 请求限制实例并发为 8，覆盖底层扇出，测试模式关闭所有层重试。在真实发送入口记录准入序号与 t1，依赖内部派发无法拦截时切换到可注入传输层并重测。测试与生产共用准入、TLS 校验和总超时路径，测试只替换受信任端点、加入测量并禁用重试。
- [X] T011 在 `crates/duckice-ffi/src/execution.rs` 实现请求复制、句柄状态机和有界批次交付，支持 50 ms 等待片、首错停止、唤醒满队列、重复取消和唯一关闭。验证取消可与 next 并发、关闭前停用取消回调，部分复制失败后无悬空引用或双重释放。
- [X] T012 在 `src/scan.cpp`、`src/duckice_extension.cpp` 接入测试生产者和宿主向量复制，绑定与 init_global 复核外部权限，init_local 不重开会话，轮询 IsInterrupted 并由全局状态析构兜底清理。在 `crates/duckice-ffi/src/probes.rs` 实现仅测试构建的 HTTPS 和 GEOS 探针，前者复用 T010 并返回真实响应标记，后者执行 T007 所需的真实调用，无需等待 T032。
- [X] T013 在 `test/integration/lifecycle.py` 验证 PREPARE 后禁网重执行零请求、阻塞等待取消、满队列、LIMIT 1、下游错误、连接关闭和连续取消后同连接 SELECT 1，确认无新增请求且进程正常退出。先在授权连接对同一语句 DESCRIBE、PREPARE，确认零请求，再 EXECUTE 校验新增请求和随机标记。禁网后重执行必须报 access。另测禁网绑定和 [t0–t3 取消时序](plan.md#执行预算与取消验收)。
- [X] T014 在 `CMakeLists.txt` 隐藏内部符号，在 `docs/geos-distribution.md` 记录 GEOS 3.14.1 版本、许可和重新链接条件。静态方案不满足条件时切换动态 GEOS，重跑 T006、T007、T013 并记录 M0 结果。静态和动态候选都要验证版本、符号、依赖及双向加载，记录实际采用方案。

**检查点** 真实 CLI 加载、类型传递、权限复核、取消回收和两种加载顺序全部通过。测试表函数不进入发布包。

## Phase 3 — User Story 1 · M1 指定格点与版本复现 (P1, MVP)

**目标** 用户给出匿名 HTTPS 仓库即可在 DuckDB 直接读取并导出一个格点，无需目录或空间扩展。

**独立验收** 两个本地快照覆盖版本切换和失败路径。公开快照 `74SR2FAATS3DC9PB21Q0` 的原点温度应有 209 条，均值 26.96 °C，时间、值和来源与独立基准逐行一致，Parquet 回读双向差集为空。

### 验收用例

- [X] T015 [P] [US1] 在 `test/fixtures/forecast.py` 生成双快照原生 Icechunk v2 样本和独立期望行，包含降序纬度、非均匀时效、1800 秒、缺测、非内联分片、边缘块、两种索引位置及非法布局变体。生成物理区间清单，覆盖[编码矩阵](research.md#首版编码兼容矩阵)中的普通 B4、首尾索引分片、未知外层编码、非恒等缩放、填充与坏坐标。
- [X] T016 [P] [US1] 在 `test/sql/point.test` 定义 `read_icechunk` 固定列、离线 DESCRIBE、常量与 getvariable、点选、范围、UTC 时间、缺测保行、JOIN 及 COPY 往返断言，覆盖契约中的无效参数和精度损失。
- [X] T017 [P] [US1] 在 `test/integration/gfs_point.py` 用独立 Python Icechunk/Zarr 基准读取固定公开快照，对比 2025-01-01 00 UTC、原点、0–384 h 的每一行及导出结果，断言 120–124 h 只含 120 和 123 h。
- [X] T018 [US1] 在 `test/integration/storage.py` 使用 T005、T015 验证读取中推进 main、复用准备语句、指定坏快照、合法缺块与物理对象丢失，模拟错误 200、Content-Range 不符、截断、超时和取消。按编码矩阵逐类断言类型、单位、NULL、layout 与 transport，覆盖 0.5 秒、非有限秒及时间溢出。坏快照、503、错误 200、Content-Range 不符、超时、main 推进中的快照固定、截断、缺对象、真实 Range 取消，以及未知 codec/非恒等 scale_factor/add_offset/坏坐标已通过真实 HTTPS 验证；plain B4、sharded B4 起始/末尾索引、B8 坐标、合法缺块/NULL 和不支持编码布局均已覆盖，0.5 秒、非有限时间与溢出由 core 单测覆盖。

### 实现与集成

- [X] T019 [US1] 在 `crates/duckice-core/src/request.rs` 定义来源、版本、变量、起报、时效及精确点选择，拒绝非 HTTPS 仓库、冲突来源、路径穿越、越界和半组坐标，禁止隐式目录。
- [X] T020 [US1] 在 `crates/duckice-core/src/session.rs` 接入 T010 的传输约束和只读会话，每执行一次解析 main 或显式快照，保存实际 ID，禁用预加载和虚拟引用，错误版本不回退。
- [X] T021 [US1] 在 `crates/duckice-core/src/array.rs` 验证根组 float32 四维布局、轴长度、单位、填充值和编码链，拒绝未知缩放、额外维度、非规则网格及不支持的解码器。按研究中的编码矩阵分别验证 B8 坐标与 B4 变量，区分声明缺测和存储默认值。
- [X] T022 [US1] 在 `crates/duckice-core/src/coordinates.rs` 按源序验证单调轴和精确点，保留非均匀时效索引，检查整数秒和时间溢出，计算闭区间与 UTC 有效时间，无时效命中返回空集。
- [X] T023 [US1] 在 `crates/duckice-core/src/blocks.rs` 按有效逻辑块大小生成唯一块键、边缘长度和局部偏移，按 shard 分组，验证单点全时效两个块及 120–144 h 跳过首块。
- [X] T024 [US1] 在 `crates/duckice-core/src/reader.rs` 实现分片索引短期复用、局部读取和普通块路径，控制解码与缓冲合计 128 MiB，区分缺测和传输失败，记录请求、字节、唯一解码次数与首批耗时。按请求 ID 记录实际接收的字节范围，解码计数与服务端传输量分开采集。
- [X] T025 [US1] 在 `crates/duckice-ffi/src/execution.rs` 和 `src/point_scan.cpp` 对接读取器及基础十列，在 `src/duckice_extension.cpp` 注册 `read_icechunk`，保留原参数类型检查整数小时和显式 NULL，远端错误在执行时传回。
- [X] T026 [US1] 在 `test/integration/storage.py` 核对无整片回退、错误传播和真实读取取消，运行 T016–T018，向 `specs/001-read-icechunk/evidence/m1.md` 写入独立对照、COPY 差集与环境记录。点 SQL、公开点基准、Parquet 双向差集及 HTTP 503/200、Content-Range、超时、main 推进、截断、缺对象、真实读取取消和不支持布局已通过；T018 故障/布局、T016–T017 独立基准与 Parquet 双向差集均已通过；M1 记录了 19 请求（2 个无响应体）、5790 字节分类、首行 0.728643 秒及进程 RSS 高水位 133764 KiB。

**检查点** M1 提供可单独演示的直连 MVP。公网快照不可用时明确标记联网验收受阻，不能以替代版本通过。

## Phase 4 — User Story 2 · M2 矩形与多个区域 (P1)

**目标** 从同一快照按闭合矩形或多个面读取源格点，保留区域归属，交由 SQL 聚合。

**独立验收** 直连仓库，无需目录。合成全网格与 Spatial 的双向差集均为空。固定双区域前五个时效为 45 + 5 行、10 组。完全重叠双区传输字节不增加，空区变量字节为零。

### 验收用例

- [X] T027 [P] [US2] 在 `test/sql/regions.test` 用完整小网格与 ST_Covers 独立构造期望集，按全列双向 EXCEPT ALL 比较矩形、外环、洞边界、洞内、凹面、多部件、重叠、空区和全缺测组。正式区域函数接入后复跑两种扩展加载顺序，避免仅测试探针通过。
- [X] T028 [P] [US2] 在 `test/integration/region_bytes.py` 对相同冷会话条件下的单区、完全重叠双区、远隔区和空区分别核对行数、变量字节及解码次数，隔离元数据与索引流量。按[分账规则](plan.md#range-计量与-sc-005)测试跨界合并、多段、重复传输、分类总和与双端一致性。单区必须有非零负载。冷会话行数、变量字节、解码块和 128 MiB 峰值缓冲上限已验证；跨分类分账、重复读传输字节和解码次数已验证。Icechunk `Storage::get_object` 会按 `ideal_concurrent_request_size` 将大范围拆成独立单范围 GET；`transport::tests::large_storage_range_is_split_into_independent_single_range_responses` 将阈值设为 2 字节，验证两个 206 响应按序重组、发出两个无逗号 Range 请求且请求计数为 2；`multipart_partial_response_is_rejected_as_unsupported` 验证单个 multipart 206 因缺少顶层 Content-Range 被拒绝。该协议形式不进入成功 byte ledger。公开基准按对象类别的请求总数未采集，依 T048 明确列为未验证。
- [X] T029 [P] [US2] 在 `test/integration/gfs_regions.py` 复用固定公开样本，按快速指南的 box、center 逐时对比 10 组点数、均值和源坐标，确保边界点未遗漏。

### 实现与集成

- [X] T030 [P] [US2] 在 `crates/duckice-core/src/bbox.rs` 实现四个有限值的闭合矩形、升降轴索引裁剪和东界 180° 特例，测试反向区间、跨接缝及域外输入。
- [X] T031 [P] [US2] 在 `crates/duckice-core/src/wkb.rs` 预检标准二维 Polygon/MultiPolygon 的字节序、类型、计数、闭环、有限坐标及长度，拒绝 EWKB、尾随字节、触极和经差或跨度达到 180° 的面。提供无分配的计数预检和 G、B 预算计算，覆盖阈值、阈值加一、计数溢出和截断。
- [X] T032 [US2] 在 `crates/duckice-core/src/geometry.rs` 使用线程独立的 GEOS 上下文验证非空与拓扑，准备完整几何，精确执行 covers，区分异常返回值与未命中并释放资源。
- [X] T033 [US2] 在 `crates/duckice-core/src/membership.rs` 分区裁剪候选并建立源格点到区域序号集合的映射，同区去重、跨区保留，空区不调度，掩膜及任务表合计限制为 64 MiB。
- [X] T034 [US2] 在 `crates/duckice-core/src/blocks.rs` 与 `crates/duckice-core/src/reader.rs` 将归属映射合并到唯一块任务，按块解码一次并分批展开区域行，避免读取远隔区域之间的空隙。
- [X] T035 [US2] 在 `src/point_scan.cpp`、`src/region_scan.cpp`、`src/duckice_extension.cpp` 与 `crates/duckice-ffi/src/execution.rs` 接入 bbox 和 `read_icechunk_regions`，校验互斥选择、1–4096 个唯一非空 ID、grid_lonlat 与 points，输出追加 region_id。宿主在拷贝自有载荷前执行全列表输入预算预检，Rust 复查长度并在联网前完成几何验证。
- [X] T036 [US2] 在 `test/sql/region_errors.test` 验证无效区域、列表上下限、冲突参数和错误类别，复跑 M1、T027–T029，在 `specs/001-read-icechunk/evidence/m2.md` 记录差集、实际字节与解码结果。断言超预算为 resource，坏几何为 region_input，二者均无远程请求。区域错误 SQL、合成空间差集、公开区域基准、单/重叠/远隔/空区字节与解码计数均已复跑并记录；`resource_limits.py` 验证超预算和坏 WKB 均零远程请求。

**检查点** 点、矩形和区域结果可独立重现。无格点和全缺测的统计行为不同，重复归属不重复传输。

## Phase 5 — User Story 3 · M3 自选 STAC 目录 (P2)

**目标** 浏览显式目录和变量，按集合 ID 使用同一套扫描能力，拒绝模糊来源。

**独立验收** 使用两套本地目录按 A → B → A 交替查询同名集合，核对不同变量描述和仓库地址。集成后分别对比两种扫描函数的目录与直连结果。无目录的 ID 应在联网前失败。

### 验收用例

- [X] T037 [P] [US3] 在 `test/fixtures/catalogs.py` 构造同名集合双目录、相对链接、任意资产键、重复与歧义 URL、损坏子项、嵌套目录、仅备用资产和缺失变量描述的样本。补充不同文档同 ID、慢子项和并发阻塞场景。
- [X] T038 [P] [US3] 在 `test/sql/catalog.test` 定义 `icechunk_catalog` 和 `icechunk_variables` 的列顺序、空值、三种状态、单位映射、根失败与局部失败断言，覆盖缺少必填目录。逐行覆盖 [失败行为矩阵](contracts/sql-interface.md#失败行为矩阵)，核对变量查询的重复 ID、资产歧义、描述缺失及部分目录不可用行为。

### 实现与集成

- [X] T039 [US3] 在 `crates/duckice-core/src/catalog.rs` 只遍历显式根目录直接 child，跳过嵌套 Catalog，按文档位置解析相对 URL 和实际集合 ID，限制目录并发 4、请求 10 秒，禁自动重定向，区分根失败与单项 unknown。
- [X] T040 [US3] 在 `crates/duckice-core/src/assets.rs` 识别直接 `application/x-icechunk` HTTPS href，保留尾斜杠并去重，拒绝不同文档同 ID 及多仓库歧义，仅在执行内按目录 URL 和 ID 隔离缓存。
- [X] T041 [US3] 在 `crates/duckice-core/src/variables.rs` 解析 `cube:variables` 的键、dimensions、unit，构造 candidate、unsupported、unknown 和原因，缺失描述保留提示行，避免把集合版本当作快照。
- [X] T042 [US3] 在 `src/catalog_scan.cpp`、`src/duckice_extension.cpp` 和 `crates/duckice-ffi/src/execution.rs` 注册两个发现函数并输出契约列，执行 T038，验证浏览不打开数据仓库。此步骤等待 T035 完成共享文件接线。
- [X] T043 [US3] 在 `crates/duckice-core/src/request.rs` 和 `crates/duckice-core/src/session.rs` 接入集合 ID 加 catalog_url 解析，拒绝其他 URI scheme 冒充 ID，点与区域共用选定仓库，直连跳过目录，先验证来源与权限再联网。
- [X] T044 [US3] 在 `test/integration/catalog_isolation.py` 执行 A → B → A 查询，核对点、矩形、区域与对应直连快照的全列一致性。断言直连零目录请求、无目录或禁网零请求、歧义零仓库请求，记录至 `specs/001-read-icechunk/evidence/m3.md`。对四个函数逐个验证授权正例及预处理后禁网。用慢子项占满目录并发后取消，核对 t0–t3、未启动子项零请求、无后续状态行、任务清空与原连接复用。目录隔离、读函数对照、全函数权限/预处理和排队请求取消已通过；目录子项取消 t0–t3 计数与原连接复用已记录。

**检查点** 首版所有数据源都由调用者指定。目录或集合名改变时不能沿用其他来源的元数据或值。

## Phase 6 — Polish · 跨场景与发布验收

- [X] T045 [P] 在 `test/integration/resource_limits.py` 验证并发连接、慢消费者、超预算和截止时间，覆盖仓库打开、Range 等待、解码及满队列取消，核对底层请求上限、任务回收和同连接复用。按计划的受控阈值逐阶段断言，含 T044 的目录场景。重复中断十次，记录准入关闭、查询退出、任务及许可归零、进程退出。并发上限、WKB 预检、阻塞读取取消与连接复用已由 resource_limits/storage 验证；FFI 测试重复十轮确认取消后任务/许可归零，并验证慢消费者满队列取消；core 测试以受控 30ms deadline 验证 pending task 退出与计数归零。组合证据覆盖任务要求的受控边界。
- [X] T046 [P] 在 `README.md` 和 `specs/001-read-icechunk/quickstart.md` 按实测构建及命令更新前置条件、直连与显式目录示例、区域语义、错误处理、支持边界和数据署名。
- [X] T047 在 `.github/workflows/duckice.yml` 接入匹配宿主的构建与离线回归，将公网基准放入单独手动触发的作业，保留失败日志、依赖版本和测量结果。
- [X] T048 在 `specs/001-read-icechunk/evidence/acceptance.md` 汇总干净构建、离线与联网回归、版本、许可、请求数、实际字节、解码块、首批延迟和峰值内存。逐项核对 M0–M3 及五个成功条件，明确失败或未运行项；无法采集的字节、解码、首批延迟和峰值内存明确标为未验证。

## Dependencies & Execution Order

```text
T001–T004 → T005–T014 (M0)
T014 → T015–T026 (US1) → T027–T035 (US2 接线) → T036 (US2 验收)
T014 → T037–T041 (US3 目录核心)
T035 + T041 → T042 → T043
T036 + T043 → T044 → T045 与 T046 → T047 → T048
```

- 常规顺序按六个阶段推进。US2 复用 US1 的只读会话和块任务。US3 的 T037–T041 仅依赖 M0，提前开发时仅写各自文件，模块导出与公共入口统一在 T042 合并。T036 运行 T035 的固定构建与独立测试目录，不与 T042、T043 共用构建输出。无法隔离时先完成 T036 再开始 T042。T042 需要 T035 和 T041，T043 等待 T042，T044 需要 T036 和 T043。
- 各阶段新增源码时同步加入所属模块或构建清单。并行组的共享清单修改由合并方在下一串行任务统一处理，避免多个任务同时写同一文件。

### Parallel Examples

| 故事 | 前置 | 可同时执行 | 合并与验证 |
|---|---|---|---|
| US1 | T014 | T015、T016、T017 分别准备仓库、SQL 和独立基准 | T018 联合夹具，T026 验收 |
| US2 | T026 | T027、T028、T029 分别验证空间、字节和公开样本 | 测试就绪后 T030、T031 并行，T032 起集成 |
| US3 | T014 | T037 与 T038 分别准备双目录和发现契约 | T039–T041 完成独立解析，等待扫描接线 |

## Implementation Strategy

先交付 T001–T026 的直连单点 MVP，再交付两个 P1 故事组成的区域分析能力。P2 目录发现属于 v0.1.0 发布范围。T048 汇总之前不能将 MVP 标为完整首版。宪章仍为未批准模板，本清单按 001 规格和计划验收。

| 覆盖项 | 实施与验收任务 |
|---|---|
| FR-001、FR-004、FR-005、FR-009、FR-010、SC-001 | T015–T026 |
| FR-006、FR-007、FR-008、SC-002 | T016、T019、T022、T027–T036 |
| FR-002、FR-003、SC-003 | T013、T019、T037–T044 |
| FR-011、SC-004 | T005–T014、T018、T020、T024、T036、T044–T045 |
| SC-005 | T005、T023–T024、T028、T033–T036、T048 |
