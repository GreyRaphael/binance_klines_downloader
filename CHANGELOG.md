# Changelog

本项目的所有重要变更都会记录在此文件中。

## [1.2.0] - 2026-12-15

### 变更与新特性
- **通知重构为结束汇总推送**：移除 `tracing` Layer 实时转发机制，改为每次运行结束时发送 1 条摘要通知（全部成功为 `INFO`、包含 404 跳过为 `WARN`、执行失败为 `ERROR`），避免历史回填或重试时刷屏。
- **配置体验增强**：支持全局参数 `-c` / `--config <PATH>` 显式指定配置文件；`proxy`、`gotify_*`、`ntfy_*`、`log_dir` 等可选配置项支持缺省。
- **严格日期校验**：`download` 与 `backfill` 提前校验 `YYYY-MM-DD` / `YYYY-MM` 日期格式及 `start <= end` 范围。

### 修复
- 修复通知推送失败触发无限递归、未校验 HTTP 错误状态码，以及 Gotify Token 通过 URL query 泄露到日志的问题（改用 `X-Gotify-Key` 请求头）。
- 修复失败路径直接 `std::process::exit(1)` 导致错误通知与文件日志缓冲区丢失的问题。
- 修复 `--help` / `--version` 强依赖 `config.toml` 的启动顺序问题。
- 修复 HTTP 客户端缺少超时、读取响应体中断绕过 5 次重试、非原子写盘可能残留损坏 `.ipc` 文件，以及同步解压/转存阻塞 Tokio 异步线程的问题。
- 修复 `backfill` 同月非 1 日至月末（如 15 日至月末）误下整月数据的边界问题。

### 优化与工程改进
- **依赖按需裁剪**：将 `polars` 替换为 `polars-core` + `polars-io` 最小特性组合，并裁剪 `zip`、`tokio`、`reqwest`、`chrono`、`toml`、`tracing-subscriber` 冗余特性，`Cargo.lock` 依赖包从 436 个降至 326 个。
- 优化 CSV 转 Arrow IPC 链路：免整文件复制判断表头、直接投影跳过 `ignore` 列、零堆分配生成 `symbol` 列，并开启 Release Profile（`lto = "thin"`、`strip = true`）。
- 统一 `dump` 与 `backfill` 调度实现，移除冗余且破坏交叉编译的 `build.rs`，为 Release 工作流补充 Rust 编译缓存并新增单元测试。
