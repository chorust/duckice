# DuckIce 001 · C++ 与 Rust 的内部 C ABI v1

本契约用于同一扩展内的 `src/include/duckice_ffi.h` 和 `crates/duckice-ffi`。C++ 持有 DuckDB 对象，Rust 持有运行时、读取器和 GEOS。两侧共同遵守 [SQL 契约](sql-interface.md) 与 [执行预算](../plan.md#执行预算与取消验收)。这些内部符号不进入扩展的公共导出表。

## 数据布局

以目标平台原生字节序、自然对齐、C 字段顺序和 Rust `repr(C)` 交换下列记录。禁止打包结构、C++ 容器、Rust 引用和跨边界异常。整数后缀表示位宽，`f32`、`f64` 为 IEEE 754。指针指向连续、正确对齐的内存。长度和偏移为 `u64`，转换为宿主长度、求和及乘法都检查溢出。空切片允许空指针，非空切片必须有地址。空切片与 SQL NULL 分开表示。

```text
Bytes   = { ptr: *const u8, len: u64 }
Region  = { id: Bytes, wkb: Bytes }
Request = { abi: u32, size: u32, op: u32, flags: u32,
            source: Bytes, catalog_url: Bytes, snapshot_id: Bytes, variable: Bytes,
            init_us: i64, min_sec: i64, max_sec: i64,
            xy: [f64; 4], regions: *const Region, region_count: u64 }
Column  = { kind: u32, reserved: u32, count: u64, validity: *const u8,
            data: *const u8, data_bytes: u64, offsets: *const u64, child: *const Column }
Batch   = { rows: u64, column_count: u64, columns: *const Column }
Error   = { code: u32, reserved: u32, message: Bytes }
```

- `abi=1`，`size=sizeof(Request)`。不匹配时在解释后续字段前失败。保留字段和未用字段清零。文本为 UTF-8，长度按字节计，无需终止符。WKB 是任意二进制，保留嵌入零字节。
- `op` 的 1、2、3、4、5 分别表示目录、变量、点、矩形、区域。目录仅填 `catalog_url`。变量填集合 ID 到 `source` 并提供目录。扫描时 `flags & 1` 表示按集合 ID 解析，否则 `source` 为直连 URI。变量操作也置此位。`flags & 2` 表示显式快照，仅扫描可用。未知位拒绝。仅测试构建另保留 op 6（HTTPS 探针，source 为测试端点）和 7（GEOS 探针，regions 传单面）。两者使用相同运行时和所有权规则，分别返回单列 VARCHAR 的响应标记和版本加判定结果。发布构建拒绝这两个操作码。
- C++ 在绑定时拒绝非法 NULL、校验 `method`、`region_crs` 和原始数值类型。小时经检查换算为秒，起报为 UTC epoch 微秒。点的 `xy` 前两项为经纬度，矩形四项为西、南、东、北。区域输入由宿主展开为有序 `Region[]`，父列表、元素和字段均不可为空值。按 [几何预算](sql-interface.md#几何输入预算) 预检后再复制。Rust 入口复核长度与标志，在启动返回前复制所有借用输入，几何通过验证后才能联网。
- 批次列顺序跟随对应表函数的 SQL 结果。顶层各列 `count=rows`，成功批次 `rows>0`。`validity` 为空指针表示全有效，否则长度为 `ceil(count/8)` 字节，行 i 由第 `i/8` 字节的低位起第 `i%8` 位标记，1 表示有效。
- `kind` 1–4 依次为 BIGINT、TIMESTAMPTZ、DOUBLE、FLOAT。数据为对齐的 `i64`、`i64` 微秒、`f64`、`f32` 数组，`data_bytes=count×元素宽度`，NULL 也占位置。无偏移或子列。
- `kind=5` 表示 VARCHAR，字节缓冲和 `count+1` 个偏移，最后一项等于 `data_bytes`。`kind=6` 表示 VARCHAR[]，无本列数据缓冲，唯一子列为 VARCHAR，偏移以子元素个数计，末项等于 `child.count`。偏移从 0 开始且单调不减。NULL 和空值均使用相等的相邻偏移，由有效位区分。禁用更深嵌套。遇到畸形批次先释放再报告内部错误。

## 调用与所有权

所有函数名加 `duckice_` 前缀，采用 `extern "C"`。`Runtime` 和 `Scan` 为不透明句柄。返回状态为 `u32`，值 0、1、2、3、4 依次为 OK、PENDING、BATCH、END、ERROR。调用方提供输出指针槽，被调用方先清空。仅 ERROR 交付一个 `Error*`，仅 BATCH 交付一个 `const Batch*`。

绑定时使用 `duckice_validate_source(Bytes source, Bytes catalog)` 复用 Rust 的离线 URL 校验。目录浏览将 URL 作为 `source` 传入。`catalog={nullptr,0}` 表示省略，非空指针配合零长度表示显式空值。函数成功返回 0，失败返回错误码，不创建句柄、不访问网络。

| 操作 | 输入及输出 | 规则 |
|---|---|---|
| runtime_create / runtime_destroy | `Runtime** out, Error** err` → 状态 / `Runtime*` → void | 每数据库实例创建一次。销毁前拒绝新执行，等待所有句柄关闭及剩余受管任务回收 |
| start | `Runtime*, const Request*, Scan** out, Error** err` → 状态 | 每次 `init_global` 复核权限后调用一次。同步失败无句柄。异步打开失败由 next 返回。`init_local` 不重复启动 |
| next | `Scan*, u32 wait_ms, const Batch** out, Error** err` → 状态 | 单消费者。等待到期返回 PENDING，宿主检查中断。遇错或 END 不再调用 next。不得同时借出两个批次 |
| release_batch | `Scan*, const Batch*` → void | Rust 分配并释放。C++ 仅借用，在最后一段复制后或错误退出时释放一次 |
| cancel | `Scan*` → void | 可从其他线程与 next 并发，幂等且不等待网络。关闭调度入口并唤醒等待者。已借出的批次在显式释放前仍有效 |
| close | `Scan*` → void | 唯一所有者调用一次，禁止与其他 ABI 调用并发。先停用外部取消回调并等其退出，结束 next，归还批次。提前结束时先 cancel。释放句柄后禁止再次访问 |
| free_error | `Error*` → void | C++ 先复制脱敏文本，再由 Rust 释放一次。错误对象不依赖 Scan 存活 |

C++ 用 RAII 维护句柄和当前批次。按宿主向量容量从游标分段复制，按原行号读有效位，为每段重新计算列表偏移，字符串和子列复制到 DuckDB 自有内存。不得提前释放整批。Rust 的工作线程不保存宿主指针。可展开 panic 在 Rust 导出边界捕获，C++ 异常只在宿主传播。无返回值的释放函数必须不抛出、不 panic。

## 错误与取消

`code` 1–10 依次为 `source`、`catalog`、`access`、`transport`、`snapshot`、`layout`、`selection`、`region_input`、`resource`、`cancelled`，11 为 `internal`。宿主绑定或中断错误可直接使用 DuckDB 原生异常。错误 Range、截断、超时和远端失败归入 transport，超预算归入 resource，ABI 不匹配归入 internal。保留首个终止原因，错误不能转成 END 或缺测。

正常路径为启动、批次消费、END、关闭。失败或中断时停止派发并关闭队列，阻塞解码或已发请求若尚未退出，其自有资源转交实例级任务跟踪器。关闭句柄无需等待不可中断工作，后台工作不得引用已释放句柄、返回新批次或启动新请求。实例销毁前必须排空跟踪器，具体计时见 [计划](../plan.md#执行预算与取消验收)。

## M0 验收

对照 C++ `sizeof/alignof/offsetof` 和 Rust 布局。注入错误版本、长度溢出、越界偏移和错误类型。用超过两倍宿主向量容量的批次覆盖跨段 NULL、UTF-8、空串、空列表、NULL 列表与子元素。用含零字节 WKB 验证借用输入返回后立即释放仍安全。分别在同步失败、异步失败、复制一半、满队列、重复取消、LIMIT 和下游异常时检查句柄、批次与错误分配释放计数平衡。
