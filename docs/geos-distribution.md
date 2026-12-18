# GEOS 分发与符号可见性（T014）

本文记录 DuckIce 扩展如何链接、隐藏并验收 GEOS 3.14.1。它只描述技术与构建事实，不构成法律意见；再分发前的许可审查仍需由发布负责人完成。

## 采用方案：静态链接 GEOS 3.14.1

| 项 | 值 | 来源 |
|---|---|---|
| GEOS 版本 | `3.14.1-CAPI-1.20.5` | `geos-src 0.2.4` 内嵌源码的 `Version.txt`；运行时由 `duckice_test_geos` 探针经 `GEOSversion()` 实际报告 |
| Rust 绑定 | `geos 11.1.1`（features `static`、`v3_14_0`）→ `geos-sys 2.0.9` → `geos-src 0.2.4` | 根 `Cargo.lock` 锁定；`geos-src 0.2.5` 内嵌的是 3.15.1 开发快照，锁文件不得越过这两个版本（见 research.md） |
| GEOS 许可 | LGPL-2.1 | `geos-src 0.2.4/source/COPYING` |
| 链接方式 | `libgeos_c.a` + `libgeos.a` 并入 `libduckice_ffi.a`，再由 DuckDB 的扩展构建脚本链接进 `duckice.duckdb_extension` | `geos-sys/build.rs` 的 `static` 分支 |
| 构建开关 | `BUILD_SHARED_LIBS=OFF` | `geos-src/build.rs` |

### 为什么静态方案满足条件

DuckDB 的 Linux 扩展构建脚本（`duckdb/extension/extension_build_tools.cmake`）对扩展目标使用 `-fvisibility=hidden`，并以 `-Wl,--gc-sections -Wl,--exclude-libs,ALL` 链接；本项目另外加了一个版本脚本（`CMakeLists.txt` 中的 `duckice_export.map`），把导出动态符号限定为唯一入口 `duckice_duckdb_cpp_init`。因此：

- 最终产物中没有任何 GEOS 动态导出符号，也没有对 `libgeos*.so` 的 `DT_NEEDED` 依赖；GEOS 以 `LOCAL` 符号形式存在于扩展内部。
- DuckDB 以 `RTLD_NOW | RTLD_LOCAL` 加载扩展，DuckDB Spatial 自带的 GEOS 同样不导出动态符号，两侧不会发生符号冲突；T007 在两种加载顺序下都验证了 `ST_Covers` 与 Rust prepared covers 一致（`true, true, false`）。
- 研究记录要求的"静态分发条件"由构建产物本身满足：只暴露所需入口。

### LGPL 2.1 的再分发材料（重新链接条件）

静态链接 LGPL 库的分发者必须让接收者能够用修改后的 GEOS 重新链接。发布时需要同时提供：

1. **GEOS 对应源码与许可**：`geos-src 0.2.4` 内嵌的 GEOS 3.14.1 源码及其 `COPYING`（可通过 `cargo vendor` 或 crates.io 归档取得，版本由 `Cargo.lock` 固定）。
2. **扩展自身的源码与构建脚本**：本仓库（Apache-2.0）以及 DuckDB v1.5.5 对应的静态输入。
3. **可重现的重新链接步骤**：
   ```sh
   cargo build --release --locked --target aarch64-unknown-linux-gnu --features test-probes=false
   cmake -B build/release -DCMAKE_BUILD_TYPE=Release -DCARGO_TARGET_DIR="$PWD/target"
   cmake --build build/release --target duckice_loadable_extension
   ```
   修改 `geos-src` 源码后重新执行即可得到替换了 GEOS 的扩展。
4. **`libduckice_ffi.a`（可选）**：该归档已包含 GEOS 目标文件，单独提供它不足以证明可替换，必须与第 3 条的构建脚本一起提供。

若最终分发形态无法提供以上材料（例如只分发合并后的 `.duckdb_extension`），则应改用下文的动态方案。

### 备选：动态 GEOS（未采用，但已评估）

`geos-sys` 的动态路径依赖 `pkg-config`/`geos-config` 或 `GEOS_LIB_DIR` + `GEOS_VERSION`；本机没有可发现的 GEOS pkg-config 包，且 `geos-src 0.2.4` 强制静态构建，所以动态方案需要单独的 GEOS CMake 共享库构建（`libgeos.so.3.14.1`、`libgeos_c.so.1`）与运行时搜索路径打包。当前环境不满足，故不作为首版方案。

## 验收命令

```sh
EXT=build/release/duckice.duckdb_extension
RUSTLIB=target/aarch64-unknown-linux-gnu/release/libduckice_ffi.a

# 1. 扩展只导出一个入口
nm -D --defined-only "$EXT" | c++filt
readelf -d "$EXT" | grep -E 'NEEDED|SONAME|RPATH|RUNPATH'   # 不应出现 libgeos

# 2. Rust 静态库确实包含 GEOS 目标与符号
ar t "$RUSTLIB" | grep -E 'geos(_c|_ts_c)?\.cpp\.o'
nm -A --defined-only "$RUSTLIB" | grep -E ' GEOS(version|PreparedCovers_r)$'

# 3. 运行时：探针报告 3.14.1，两种加载顺序下与 Spatial 结果一致
DUCKICE_TEST_EXTENSION=build/test/duckice.duckdb_extension python3 test/integration/packaging_check.py
```

`make test-offline` 会执行第 3 步（T007）；第 1、2 步由 `packaging_check.py` 的导出表检查覆盖第 1 步。

## M0 结果记录

| 检查 | 结果 |
|---|---|
| 版本 | `duckice_test_geos` 实际报告 `3.14.1-CAPI-1.20.5` |
| 符号 | release 产物动态导出仅 `duckice_duckdb_cpp_init`；无 GEOS `DT_NEEDED` |
| 双向加载 | `spatial → duckice` 与 `duckice → spatial` 两种顺序下 `ST_Covers` 与 Rust prepared covers 均为 `true,true,false` |
| T006 / T007 / T013 | 全部通过（`make test-offline`） |
| 采用方案 | 静态 GEOS 3.14.1 + 版本脚本隐藏符号 |
