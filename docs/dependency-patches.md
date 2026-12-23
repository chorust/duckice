# 本地依赖补丁（T010）

锁定版本的 `icechunk 2.4.2` 与 `object_store 0.14.3` 通过根 `Cargo.toml` 的 `[patch.crates-io]` 指向 `vendor/` 下的原样副本。两处改动都是为了满足[计划中的执行预算与取消验收](../specs/001-read-icechunk/plan.md#执行预算与取消验收)和"诊断不输出 URL 用户信息或查询参数"的契约；除此之外源码与 crates.io 发布内容逐字节一致，升级依赖时必须重新评估并保留这两处改动。

| 补丁 | 位置 | 原因 |
|---|---|---|
| Icechunk 块读取重试次数 | `vendor/icechunk-2.4.2/src/asset_manager.rs`（`AssetManager::fetch_chunk`） | 上游把 `RetriesSettings::max_tries()` 直接传给 backon 的 `with_max_times`，而 backon 只计重试次数，导致 `max_tries = 1` 仍产生一次重试，没有任何公开设置可以关闭。补丁改为 `max_tries.saturating_sub(1)`，使测试模式真正零重试；默认配置下重试次数不变（`max_tries = 10` 时上游实际重试 10 次，补丁后为 9 次，与 `object_store` 适配器自身的 `max_retries = max_tries - 1` 一致）。 |
| 重试错误脱敏 | `vendor/object_store-0.14.3/src/client/{retry.rs,http/client.rs}` | `RetryableRequest` 默认把完整 URI（含查询参数）放进 `RetryError`。存储请求经 HttpStore 发出时统一调用 `.sensitive(true)`，避免签名或令牌查询串出现在错误文本中。 |
| Icechunk v2 单次 GET 打开与 `RepoInfo` 复用 | `vendor/icechunk-2.4.2/src/repository/{builder.rs,../repository.rs}` | 上游 `open()` 并发探测 V1 的 `refs/branch.main/ref.json` 与 `config.yaml`（在 V2 仓库上固定产生 2 次 404），随后丢弃已解析的 `RepoInfo`，导致紧接着的 `readonly_session()` 再次下载并解码 `repo`。补丁改为先拉取 `repo`（仅在不存在时回退至 V1 探测），并把首次打开取得的 `RepoInfo` 缓存到 `Repository::initial_repo_info`（`#[serde(skip)]`），由首次 `readonly_session()` 消费一次（后续会话仍会重新拉取以观察分支推进）。 |
| Icechunk 批量块引用解析 | `vendor/icechunk-2.4.2/src/session.rs`（`Session::get_chunk_refs_batch`） | 新增只读批量方法：单次 `get_node`、按 manifest 分组并并发 `fetch_manifest`，一次解析整段 WN3 时效的虚拟/原生块引用（消除 `layer_sizes` 与 `fetch` 之间的重复 manifest 查询和 `zarrs`/`Store` 包装开销）。 |

`Cargo.lock` 仍然锁定相同的上游版本号；`[patch.crates-io]` 只替换源码位置。`make release` 使用 `--locked` 构建，因此修改 `vendor/` 后需重新运行 `cargo update --offline -p <crate>` 让校验和保持一致（路径补丁不记录校验和，通常无需变更）。
