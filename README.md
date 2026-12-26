# wk3s

面向 macOS 原生环境的轻量级、**Kubernetes / k3s 风格声明式 WASI HTTP 0.2 本地集群控制面与 Caddy Ingress 网关控制器**。通过标准多文档 YAML 清单（`Namespace`、`ConfigMap`、`Secret`、`StatefulSet`、`Deployment`、`Service`、`Ingress`、`CronJob`），在零 Linux 虚拟机、零容器守护进程、零 `/etc/hosts` 修改的前提下，让多个 WASI 组件与本地数据库侧车按本地域名（如 `demo.wasi.localhost`、`api.wasi.localhost`）在单一 Caddy 网关上协同运行，并内置三栏式 Web 管理控制台。

> **隐私与配置分离原则**：`wk3s` 仓库本身只提供通用控制面、网关渲染器与 Web 控制台实现，**不包含任何具体业务或个人服务配置**。所有实际运行的服务清单、密钥、本地域名和扫描目录均在用户本机私有目录（默认 `~/services`，可通过 `WK3S_SERVICES_DIR` 指定）中独立维护。

## 文档导航（新项目接入必读）

- **[新项目接入指南（`docs/project-onboarding.md`）](docs/project-onboarding.md)**：新项目完成开发后的接入自检清单（`.wasm` 探活、`CALCIT_HTTP_UPSTREAMS` 上游注入、`unionid`/`exec`/`calcit-realtime` 运行时、`CronJob` 密钥头）、三种标准收纳路径、可直接复制的 YAML 模板以及常见故障排查表。
- **[WASI 社区标准 WIT 存储与可移植组件插件指南（`docs/wasi-wit-storage-and-plugins.md`）](docs/wasi-wit-storage-and-plugins.md)**：说明如何通过 `calcit-bindgen import-wit` 接入 `wasi:keyvalue` / Spin SQLite / PostgreSQL，通过 `deps.cirru` `:wasi-components`（`:sha256` 完整性锁定）静态组合 Rust/C/Zig 纯计算插件并在 `calcit test` 零配置运行，以及使用 `unionid.calcit`（`UnidBackend :wasi` vs `:mock`）对接本地 `unionid` `StatefulSet`。
- **[YAML 资源字段与配置参考（`docs/manifest-reference.md`）](docs/manifest-reference.md)**：`~/services/cluster.yaml` 全局配置、环境变量、回环端口分配区间（`8080` / `22080` / `30000..=30999` / `31000..=31999`）与全部 8 类资源字段定义（含 `Secret.envFile`、`Ingress` `staticDir` 与 `runtime: calcit-realtime`）。
- **[Linux `k3s` / SpinKube 双端连续性指南（`docs/linux-k3s-compatibility.md`）](docs/linux-k3s-compatibility.md)**：说明同一份 Calcit WASI `.wasm` 组件如何在 macOS 个人工作站 `wk3s` 与 Linux 生产环境 `k3s`（SpinKube / `containerd-shim-spin` / wasmCloud）之间无缝运行，并通过 `wk3s export-k8s` 一键导出生产清单。
- **可直接复制的清单示例**：
  - [`examples/sample-app.yaml`](examples/sample-app.yaml)：最小无状态 WASI HTTP 服务 + Caddy 本地域名模板。
  - [`examples/fullstack-with-db-and-cron.yaml`](examples/fullstack-with-db-and-cron.yaml)：含 `Secret`、`ConfigMap`、`StatefulSet (unionid)`、`Deployment (spin + upstreams)`、`Ingress` 与 `CronJob` 的完整全栈模板。

## 模块状态与职责边界

- **状态**：`experimental`（`0.2.0`，macOS 个人工作站长期运行控制面、双向声明式同步、实时资源遥测、Caddy Ingress 控制器与 Linux `k3s` / SpinKube 清单导出器）。
- **职责**：
  - 维护基于 Unix Domain Socket（`~/.wk3s/wk3s.sock`）与 macOS `launchd` 登录自启（`wk3s system install`）的控制面守护进程，以严格 `0700` / `0600` 权限持久化 `~/.wk3s/state.json` 与生成的 `spin.toml`，并内置 20 MiB 自动日志轮转（`.log.1..3` `copy/truncate`）。
  - 解析 Kubernetes 风格多文档 `---` YAML 清单，支持 `Secret.envFile` 引用外部 `.env` 密钥文件（导出时不泄露密钥明文），并将相对路径按清单文件所在目录规范化为绝对路径。
  - 为 `StatefulSet`（`31000..=31999`，支持 `runtime: unionid` 迁移前 `.redb` 自动备份与 `/v1/health` 鉴权探活、`runtime: calcit-realtime` WebSocket 有状态运行时，以及 `runtime: exec` 本地侧车）与 `Deployment`（`30000..=30999`，支持 `runtime: spin`、`runtime: wasmtime` 与 `runtime: calcit-realtime`）分配稳定无冲突的回环端口。
  - 对运行中的 `Deployment` 执行**零停机蓝绿热重载**：先在新回环端口拉起新 `.wasm` 实例并通过 `readinessProbe` 探活，再通过 Caddy 原子切流、排空 150ms 在途请求后终止旧进程；若新实例探活失败则自动保留原健康进程不中断服务。
  - 聚合所有命名空间的 `networking.k8s.io/v1` `Ingress` 规则，生成仅绑定双栈回环（`bind 127.0.0.1 ::1`）的 `~/.wk3s/gateway/Caddyfile`，支持 `staticDir` 前端静态目录由 Caddy 直出（`zstd`/`gzip`）、`flush_interval -1` 零缓冲 SSE 流式响应与原生 WebSocket `Upgrade` 透传，并对内置 Web 控制台（`127.0.0.1:22080`）实施严格回环/`*.localhost` `Origin` & `Host` CSRF 防护。
  - 支持 `Deployment` 与 `StatefulSet` 的声明式按需启停（`spec.replicas: 0 | 1`）以及进程异常退出时的 `CrashLoopBackOff` 指数退避保护（`1s, 2s, 4s, ..., 300s`，连续健康运行满 60 秒自动重置，手动 `apply`/`scale`/控制台重启立即清除退避）。
  - 提供内置三栏式 Web 管理控制台（`127.0.0.1:22080`），实时采集工作负载与 Caddy 网关的 RSS 内存与 CPU% 指标，支持一键触发 `unionid` `.redb` 快照备份与历史浏览、一键切换 macOS `LaunchAgent` 登录开机自启，以及将工作站资源通过 `wk3s export-k8s` 无缝转换为标准 Linux `k3s` + SpinKube（`SpinApp` + 集群内 DNS `CALCIT_HTTP_UPSTREAMS`）多文档 YAML。
- **非职责**：
  - 不管理 Linux 容器镜像、cgroups/namespace 或跨物理机 Overlay 网络。
  - 不在仓库内存储任何具体业务服务清单、密钥或本机目录路径。
  - 不在公网网卡暴露端口，也不内置公网 ACME TLS 签发。

## 架构概览

```mermaid
flowchart LR
  Browser["Browser / curl (*.wasi.localhost:8080)"] -->|"127.0.0.1 & [::1] Dual-Stack Loopback"| Caddy["Caddy Ingress Gateway (:8080)"]
  CLI["wk3s CLI / Web Console (:22080)"] -->|"Unix Socket ~/.wk3s/wk3s.sock"| Daemon["wk3s daemon (Reconciler + Supervisor + Cron)"]
  LocalDir["Local Private ~/services/manifests/*.yaml"] <-->|"wk3s sync apply / export"| Daemon
  Daemon -->|"caddy validate & reload (:22019)"| Caddy
  Caddy -->|"Host: demo.wasi.localhost"| SpinApp["Deployment demo/demo-app (Spin :30000)"]
  Caddy -->|"Host: api.wasi.localhost"| SpinApi["Deployment api/rest-api (Spin :30001)"]
  SpinApp -->|"Resolved Service Upstream"| StatefulDb["StatefulSet demo/db (unionid / exec :31000)"]
  Daemon -->|"CronJob @every 5m"| SpinApp
```

## 兼容矩阵

| 组件 | 验证版本 | 默认发现路径 | 用途 |
| --- | --- | --- | --- |
| Caddy | `v2.7+` | `PATH` / `/opt/homebrew/bin/caddy`（`WK3S_CADDY_BIN`） | 双栈回环 Ingress 网关与热重载 |
| CNCF Spin | `4.4+` | `PATH` / `~/.local/bin/spin`（`WK3S_SPIN_BIN`） | `Deployment` 默认 WASI HTTP 0.2 运行时 |
| Wasmtime | `50+` | `PATH` / `/opt/homebrew/bin/wasmtime`（`WK3S_WASMTIME_BIN`） | `Deployment` 可选 `wasmtime serve` 运行时 |
| Unionid | `0.14+` | `PATH` / `~/.local/bin/unionid`（`WK3S_UNIONID_BIN`） | `StatefulSet` 可选 `runtime: unionid` 数据库侧车 |

## 安装与本地私有工作区配置

```bash
# 1. 编译并安装 wk3s
cargo install --path . --locked

# 2. 在本机创建私有声明式服务目录（切勿提交到公开仓库）
mkdir -p ~/services/manifests

cat > ~/services/cluster.yaml <<'YAML'
gatewayPort: 8080
consoleHost: console.wasi.localhost
managementPort: 22080
scanDirs: []
excludeScanPatterns: []
YAML

# 3. 启动控制面与 Caddy 网关并同步本地清单（或使用 wk3s system install 开启 macOS 登录自启）
wk3s cluster up
wk3s sync apply
# 可选：注册为 macOS LaunchAgent 登录自动常驻后台
# wk3s system install --gateway-port 8080

# 4. 打开内置三栏式 Web 管理控制台
#    http://console.wasi.localhost:8080
wk3s status
```

也可直接应用单文件模板验证（参见 [`examples/sample-app.yaml`](examples/sample-app.yaml)）：

```bash
wk3s apply -f examples/sample-app.yaml
wk3s get all -A
wk3s get ingress -A
wk3s hosts
wk3s cluster down
```

## 声明式 YAML 资源模型

`wk3s` 支持以 `---` 分隔的多文档 YAML 清单，未显式声明 `metadata.namespace` 时默认归入 `default` 命名空间：

1. **`Namespace`**（`apiVersion: v1`）：隔离不同项目的配置、服务名与工作负载运行目录。
2. **`ConfigMap` / `Secret`**（`apiVersion: v1`）：支持 `data` 与 `stringData` 键值映射，可通过 `envFrom`、`valueFrom` 或 `CronJob` 请求头 `secretKeyRef` 引用。
3. **`StatefulSet`**（`apiVersion: apps/v1`）：
   - `runtime: unionid`：自动按序执行数据库迁移并拉起回环 HTTP 服务，携带 Bearer Token 校验 `GET /v1/health`。
   - `runtime: exec`：支持通用本地进程侧车（参数中可使用 `{PORT}` 占位符或读取注入的 `PORT` 环境变量）。
4. **`Deployment`**（`apiVersion: apps/v1`）：
   - 支持 `runtime: spin`（默认）或 `runtime: wasmtime`，以及 `spec.replicas: 0 | 1` 按需启停。
   - 根据 `upstreams: [{ name, service }]` 自动解析目标 `Service` 回环端口，生成隔离的 `spin.toml` 与 `allowed_outbound_hosts`，并轮询 `readinessProbe.httpGet.path` 直至返回 `2xx`。
5. **`Service`**（`apiVersion: v1`）：通过 `spec.workload` 或 `spec.selector.app` 绑定同命名空间下的 `Deployment` 或 `StatefulSet`。
6. **`Ingress`**（`apiVersion: networking.k8s.io/v1`）：支持按 `host` 聚合多条 `Exact` 与 `Prefix` 路径规则；未匹配任何 `Host` 的请求由回环网关返回 `404` JSON 已注册域名目录。
7. **`CronJob`**（`apiVersion: batch/v1`）：支持 `@every 5s` / `@every 1m` / `@every 1h` 与标准 5 段式 Cron（如 `*/5 * * * *`），由守护进程向目标 `Service` 发送定时 HTTP 请求并记录最近状态码。

## 免 `:8080` 端口的系统级 `:80` Caddy 接入

每次协调 `Ingress` 时，`wk3s` 会同步写出 `~/.wk3s/gateway/port80-system-caddy.snippet`。若本机已在 `:80` 端口运行系统级 Caddy，可在其主配置中引入：

```caddyfile
import ~/.wk3s/gateway/port80-system-caddy.snippet
```

即可直接通过 `http://console.wasi.localhost/` 与 `http://demo.wasi.localhost/` 免端口访问控制台与集群服务。

## CLI 命令一览

| 命令 | 说明 |
| --- | --- |
| `wk3s system install [--gateway-port 8080]` | 生成并加载 `~/Library/LaunchAgents/org.calcit-lang.wk3s.plist`，配置 macOS 登录自动启动 |
| `wk3s system uninstall` | 卸载 macOS `LaunchAgent` 并清理 `.plist` 文件 |
| `wk3s system status` | 查看 `LaunchAgent` 安装/加载状态以及控制面与网关全局状态 |
| `wk3s cluster up [--gateway-port 8080]` | 幂等启动控制面守护进程与 Caddy Ingress 网关 |
| `wk3s cluster down` | 优雅终止所有 `Deployment`、`StatefulSet`、Caddy 与守护进程 |
| `wk3s cluster status` / `wk3s status` | 查看控制面 PID、网关状态、Web 控制台地址、资源统计与 Ingress 路由 |
| `wk3s apply -f <file\|dir> [--build] [--restart]` | 应用声明式 YAML 清单（运行中 `Deployment` 自动执行蓝绿无损切换并清除退避） |
| `wk3s scale <deploy\|sts>/<name> --replicas <0\|1> [-n <ns>] [--no-sync]` | 声明式按需启停工作负载，默认同步写回 `~/services/manifests/*.yaml` |
| `wk3s sync status [--json]` | 检查运行态、`~/services/manifests/*.yaml`、上游仓库配置更新与可选扫描目录 |
| `wk3s sync diff [-n <ns>]` | 查看运行态与磁盘 YAML 或上游清单的具体字段差异 |
| `wk3s sync export [-n <ns> \| --all]` | 将当前运行命名空间写回 `~/services/manifests/*.yaml`（保留 `Secret.envFile` 不泄露键值） |
| `wk3s sync apply [--prune] [--build] [--restart]` | 按文件名顺序应用 `~/services/manifests/*.yaml` 中的全部声明式服务 |
| `wk3s backup [-n <ns>]` | 立即为已注册的 `unionid` `.redb` 数据库创建快照备份至 `<db_parent>/backups/` |
| `wk3s export-k8s [-f <file>] [-n <ns>] [--image-prefix <oci>] [-o <out.yaml>]` | 将 `wk3s` 清单或命名空间导出为标准 Linux `k3s` + SpinKube（`SpinApp`）多文档 YAML |
| `wk3s delete -f <file\|dir>` / `wk3s delete <kind> <name> [-n <ns>]` | 按清单、资源名称或命名空间停止并移除资源，实时热重载 Caddy |
| `wk3s get <kind> [name] [-n <ns> \| -A] [-o json]` | 以 `kubectl` 风格表格或 JSON 查看资源（含 `CrashLoopBackOff` 状态标记） |
| `wk3s logs <workload\|caddy\|daemon> [-n <ns>] [--tail N]` | 查看工作负载日志、Caddy 网关日志或控制面日志 |
| `wk3s hosts` | 查看所有已注册域名在 macOS 下的自动解析状态及自定义域名的 `/etc/hosts` 提示 |

## 开发与验证命令

```bash
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
```

## 限制

- `wk3s` 面向 macOS 单机本地多应用开发与联调设计，所有网关、管理控制台（`127.0.0.1:22080`）与工作负载端口均严格绑定在回环地址（`127.0.0.1` / `::1`），不提供跨主机调度。
- 每个 `Deployment` 与 `StatefulSet` 支持 `spec.replicas: 0`（`0/0 Stopped` 按需停止，不占用进程与数据库锁）或 `spec.replicas: 1`（`1/1 Running` 单实例宿主机子进程），不支持大于 `1` 的本地多副本扩缩容。
- 使用非 `.localhost` 后缀的自定义本地域名（如 `*.dev.local`）时，需按 `wk3s hosts` 输出的提示在 `/etc/hosts` 中配置回环解析；`*.localhost` 域名在 macOS 上开箱即用无需配置。
