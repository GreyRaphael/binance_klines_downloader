# Binance Klines Downloader

从 Binance 下载 U 本位合约（USD-M Futures）K 线数据，保存为 IPC 格式（Polars / Pandas 可直接读取）。

## 配置

`config.toml` 已加入 `.gitignore`，不会被提交到仓库。

复制 `config.toml.example` 为 `config.toml`，按需修改（可通过全局参数 `-c` / `--config <PATH>` 显式指定配置文件；默认按可执行文件同级目录、当前工作目录顺序查找 `config.toml`）：

| 字段 | 必填 | 说明 |
|------|------|------|
| `output_dir` | 是 | 数据输出目录 |
| `intervals` | 是 | K 线间隔，如 `["5m", "15m", "30m", "1h"]` |
| `symbols` | 是 | 交易对列表 |
| `proxy` | 否 | HTTP 代理地址（可省略或留空） |
| `gotify_url` | 否 | Gotify 服务器地址（为空则不推送） |
| `gotify_token` | 否 | Gotify 应用 Token（与 url 同时非空才推送） |
| `ntfy_url` | 否 | Ntfy 主题地址，如 `https://ntfy.sh/mytopic`（为空则不推送） |
| `ntfy_token` | 否 | Ntfy 访问令牌（可选，公开主题留空） |
| `log_dir` | 否 | 日志文件输出目录（为空则不写文件，按天轮转） |

## 用法

### 每日调度（推荐 UTC 13:15 运行）

```bash
binance_klines_downloader daily-scheduler
```

### 每月调度（推荐每月 3 日 UTC 00:00 运行）

```bash
binance_klines_downloader monthly-scheduler
```

### 手动下载

```bash
binance_klines_downloader download -f daily -d 2026-06-25
binance_klines_downloader download -f monthly -d 2026-05
```

下载 `config.toml` 中 `intervals` 配置的所有间隔。

### 回填历史数据

```bash
binance_klines_downloader backfill -s 2022-10-03 -e 2026-06-25
```

回填 `config.toml` 中 `intervals` 配置的所有间隔。
完整月份下载为月度数据，末尾不完整月份按天下载。最大并发 16。
起止日期在同一个月时，若覆盖完整整月（1 日至月末）则下载月度数据，否则仅下载该日期范围内的日度数据。

## 构建

```bash
cargo build --release
```

## 通知

支持 [Gotify](https://gotify.net/) 和 [Ntfy](https://ntfy.sh/) 推送通知。

- 推送策略：每次运行结束时发送一条汇总通知（全部成功为 `INFO`、包含 404 跳过为 `WARN`、执行失败为 `ERROR`），避免回填或重试时刷屏
- 任一服务的 URL 为空则自动跳过该服务（Gotify 需同时配置 Token）

## Release

通过 GitHub Actions 自动构建多平台二进制。

每次发布时，`config.toml.example` 会随二进制一同打包，方便用户直接使用。
