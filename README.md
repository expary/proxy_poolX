# proxy_pool (Go)

本项目实现一个本地代理池系统：

- 定时从 GitHub 公开代理源拉取代理 JSON 并入库（SQLite）
- 异步健康检测（并发可控）+ 打分 + 连续失败自动物理删除
- 单端口本地代理入口：`127.0.0.1:7890`（HTTP Proxy + SOCKS5）
- 用户名/密码认证（HTTP Basic / SOCKS5 User+Pass）
- 代理池轮播（按 score 加权随机）+ 简单域名规则（low_latency / proxy_type / direct）
  - 轮换粒度：HTTP 转发≈每个请求；HTTPS(HTTP CONNECT)/SOCKS≈每条隧道连接
  - 可用 `proxy.min_reuse_interval_seconds` 避免短时间重复选中同一个上游（更“快”轮换）
  - 可用 `proxy.max_tunnel_duration_seconds` 强制断开长隧道（让 HTTPS/SOCKS 也能更快换 IP）

## 近期改进（可靠性/可观测性）

- 代理选择重试更智能：当“剩余可用代理数”小于“剩余重试次数”时，自动收缩重试次数，减少小代理池下的空转
- 数据库更新更安全：`MarkUsed/OnSuccess/OnFailure` 使用带超时的 context（默认 2s），避免卡住转发/建隧道
- 忽略错误也可追踪：上述数据库更新失败会尝试写入 `ProxyServer.Logger`（best-effort，不影响当前请求/隧道）
- 指标收集（内置轻量计数）：记录 `MarkUsed/OnSuccess/OnFailure` 成功/失败次数，可通过 `ProxyServer.PoolUpdateMetricsSnapshot()` 读取快照
- 错误信息更清晰：多次失败场景使用 `errors.Join` 合并错误，便于排查

## 代理来源（默认数据源）

默认会从 `config/config.yaml` 的 `fetcher.urls` 拉取代理列表并入库；当前默认配置使用了以下开源代理源（感谢作者/维护者）：

- proxifly/free-proxy-list：<https://github.com/proxifly/free-proxy-list>
  - raw：<https://raw.githubusercontent.com/proxifly/free-proxy-list/main/proxies/all/data.json>
- CharlesPikachu/freeproxy：<https://github.com/CharlesPikachu/freeproxy/tree/master>
  - raw：<https://raw.githubusercontent.com/CharlesPikachu/freeproxy/master/proxies.json>

你也可以在 `fetcher.urls` 里新增/替换更多来源；如果填的是 GitHub 的 `.../blob/...` 页面链接，程序会自动改写成 `raw` 地址再下载。
注意：公开代理通常不稳定且存在安全风险（流量可被观察/篡改等），请仅在你能接受的场景使用并自行评估。

## 运行

1. 修改 `config/config.yaml`（用户名密码、监听端口、拉取 URL、检测参数）
2. 修改 `rules/rules.yaml`（可选）
3. 启动：

```bash
go run ./cmd/proxy_pool -config config/config.yaml
```

浏览器/程序配置代理：

- HTTP Proxy：`127.0.0.1:7890`（带 Basic Auth）
- SOCKS5：`127.0.0.1:7890`（用户名/密码）

日志默认写入 `logs/proxy_pool.log`（可在 `config/config.yaml` 的 `log.path` 修改）。

## 常用模式

- 只跑一次（拉取→入库→健康检查→退出）：`go run ./cmd/proxy_pool -mode oneshot`
- 只维护代理池（不启动本地端口）：`go run ./cmd/proxy_pool -mode pool`

## 健康检测与剔除

- 慢节点阈值：默认 `> 6s` 会被物理删除，可在 `config/config.yaml` 的 `health.max_allowed_latency_seconds` 调整；设为 `0` 可关闭慢节点删除（见 `pool/scorer.go` 的 `MaxAllowedLatency`）
- 建议把 `health.timeout_seconds` 设为 `>= 10`，否则超时会先走失败计数（满 3 次才删除）
- `health.check_mode: "tcp"` 只测代理能否建立 TCP 隧道（HTTP CONNECT / SOCKS5 CONNECT），速度快且不会受 HTTPS 证书影响
- 注意：当 `health.check_mode: "tcp"` 时，`health.check_url` 的 scheme/path 不影响检测逻辑（只看 host:port 是否可达）
- `health.check_mode: "http"` 会发起真实 HTTP 请求（更严格）；当检测 URL 是 `https://<IP>/...`（例如 Google IP）时，通常需要开启 `health.insecure_skip_verify: true`

## 离线/受限环境

如果不能访问 GitHub raw，可以把 `fetcher.url` 改成本地文件路径，例如：

- `fetcher.url: "fixtures/sample_proxies.json"` 或 `fetcher.url: "file://fixtures/sample_proxies.json"`

## 规则说明

`rules/rules.yaml` 里的 `match.domain` 支持精确域名和后缀匹配（例如 `google.com` 会匹配 `www.google.com`），也支持通配 `*` 作为兜底规则（建议放在最后）。
