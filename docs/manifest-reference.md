# YAML 资源字段与本地工作区配置参考（Manifest & Config Reference）

本文档列出 `wk3s` 支持的本地工作区配置文件、环境变量、端口分配约定及全部 8 类声明式 YAML 资源的完整字段定义。

---

## 1. 本地工作区目录与全局配置

`wk3s` 将运行时状态目录（默认 `~/.wk3s`）与用户的声明式服务配置目录（默认 `~/services`）严格分离：

- **声明式工作区目录解析优先级**：
  1. 环境变量 `WK3S_SERVICES_DIR`
  2. `~/.wk3s/config.json` 中的 `"servicesDir"` 字段
  3. `$HOME/services`
- **工作区目录标准结构**：
  ```text
  ~/services/
  ├── cluster.yaml          # 工作区全局配置（可选）
  ├── manifests/            # 按字典序加载的多文档声明式服务清单（*.yaml / *.yml）
  │   ├── 10-core-app.yaml
  │   └── 20-notes-web.yaml
  ├── data/                 # 本机持久化数据库文件（建议加入本地 .gitignore）
  └── artifacts/            # 独立存放的预编译 .wasm 产物（可选）
  ```

### `~/services/cluster.yaml` 字段说明

```yaml
gatewayPort: 8080
consoleHost: console.wasi.localhost
managementPort: 22080
servicesDir: /path/to/services
# 可选：供“本机项目发现”扫描的一级父目录列表（默认为空，不扫描任何目录）
scanDirs:
  - /path/to/workspace-a
# 可选：扫描时按目录名大小写不敏感跳过关键词（默认总是跳过隐藏目录、target、node_modules、wk3s）
excludeScanPatterns:
  - archived
  - legacy
```

### 环境变量一览

| 环境变量 | 默认值 | 说明 |
| --- | --- | --- |
| `WK3S_HOME` | `~/.wk3s` | 控制面 Unix Socket、`state.json`、生成的 `Caddyfile`、`spin.toml` 与运行日志目录 |
| `WK3S_SERVICES_DIR` | `~/services` | 声明式工作区目录（读取 `cluster.yaml` 与 `manifests/*.yaml`） |
| `WK3S_SCAN_DIRS` | 空（读取 `cluster.yaml` `scanDirs`） | 以系统 `PATH` 分隔符（`:`）连接的本地项目发现父目录列表 |
| `WK3S_EXCLUDE_SCAN_PATTERNS` | 空（读取 `cluster.yaml` `excludeScanPatterns`） | 以逗号（`,`）分隔的目录名排除子串列表 |
| `WK3S_CADDY_BIN` | 自动搜索 `PATH` / `/opt/homebrew/bin/caddy` | 指定 `caddy` 可执行文件路径 |
| `WK3S_SPIN_BIN` | 自动搜索 `PATH` / `~/.local/bin/spin` | 指定 `spin` 可执行文件路径 |
| `WK3S_WASMTIME_BIN` | 自动搜索 `PATH` / `/opt/homebrew/bin/wasmtime` | 指定 `wasmtime` 可执行文件路径 |
| `WK3S_UNIONID_BIN` | 自动搜索 `PATH` / `~/.local/bin/unionid` | 指定 `unionid` 可执行文件路径 |
| `WK3S_CALCIT_WSS_BIN` | 自动搜索 `PATH` / `~/.local/bin/calcit-wss` | 指定 `runtime: calcit-realtime` 默认宿主 `calcit-wss` 可执行文件路径 |
| `WK3S_CADDY_ADMIN_ADDR` | `127.0.0.1:22019` | `wk3s` 托管 Caddy 实例的本地回环 Admin API 地址 |

### 回环端口分配区间

| 用途 | 绑定地址 | 默认端口 / 范围 |
| --- | --- | --- |
| Caddy Ingress 统一入口网关 | `127.0.0.1` & `[::1]` | `8080`（可通过 `wk3s cluster up --gateway-port` 覆盖） |
| 内置三栏式 Web 管理控制台 | `127.0.0.1`（并由网关代理 `console.wasi.localhost:8080`） | `22080` |
| Caddy 本地热重载管理端口 | `127.0.0.1` | `22019` |
| `Deployment`（WASI HTTP 组件实例） | `127.0.0.1` | `30000..=30999`（按资源持久化稳定复用） |
| `StatefulSet`（`unionid` / `exec` 侧车） | `127.0.0.1` | `31000..=31999`（按资源持久化稳定复用） |

---

## 2. 相对路径解析、文件权限与溯源注解规则

1. **相对路径解析**：清单中的 `Secret.envFile`、`Ingress.spec.rules[].http.paths[].staticDir`、`Deployment.spec.{wasm,workingDir,snapshotPath}`、`StatefulSet.spec.{workingDir,wasm,snapshotPath}`、`StatefulSet.spec.unionid.{dbPath,migrationsDir,queriesDir}` 若为相对路径，均在解析该 YAML 文件时**以该 YAML 文件所在的父目录为基准**规范化为绝对路径（目标文件如 `.redb` 或尚未构建的 `.wasm` 在解析时无需已存在）。
2. **工作站文件权限与自动日志轮转**：`~/.wk3s` 目录固定为 `0700` 权限，`state.json`、生成的 `spin.toml` 及数据库备份均以 `0600` 权限写出；当 `daemon.log`、`caddy.log` 或工作负载日志超过 `20 MiB` 时，守护进程自动以 `copy/truncate` 方式轮转保留 `.log.1` ~ `.log.3`。
3. **`Namespace` 溯源注解（由 `wk3s sync` 自动维护，亦可手动声明）**：
   - `wk3s.calcit.org/project-dir`：关联的上游业务项目根目录绝对路径。
   - `wk3s.calcit.org/origin-manifest`：关联的上游原始清单路径（如 `/path/to/project/k8s/local-cluster.yaml`）。配置后，`wk3s sync status` 会自动检测上游清单是否新增了环境变量、`ConfigMap` 键、健康探针或 `CronJob` 触发路径；执行 `wk3s export-k8s` 导出生产清单时会自动剥离此类本机路径注解。

---

## 3. 声明式资源 Schema 参考

单个 YAML 文件可通过 `---` 包含多个资源文档。`wk3s apply` 无论文档书写顺序如何，都会严格按以下拓扑阶段协调：
`Namespace` / `ConfigMap` / `Secret` -> `Service` 预绑定 -> `StatefulSet` -> `Deployment` -> `Ingress`（校验并热重载 Caddy）-> `CronJob`。

### 3.1 `Namespace`（`apiVersion: v1`）

| 字段 | 类型 | 必填 | 说明 |
| --- | --- | --- | --- |
| `metadata.name` | `string` | 是 | 命名空间名称（未指定 `metadata.namespace` 的同文件其它资源需显式填写 `namespace`，否则归入 `default`） |
| `metadata.labels` | `map<string,string>` | 否 | 键值标签 |
| `metadata.annotations` | `map<string,string>` | 否 | 注解（含 `wk3s.calcit.org/project-dir` 与 `wk3s.calcit.org/origin-manifest`） |

### 3.2 `ConfigMap` & `Secret`（`apiVersion: v1`）

| 字段 | 类型 | 必填 | 说明 |
| --- | --- | --- | --- |
| `metadata.name` | `string` | 是 | 资源名称 |
| `metadata.namespace` | `string` | 否 | 所属命名空间（默认 `default`） |
| `type`（仅 `Secret`） | `string` | 否 | 默认 `"Opaque"` |
| `envFile`（仅 `Secret`） | `string` | 否 | 外部 `.env` 文件路径（忽略空行与 `#` 注释，支持可选单/双引号包裹）；运行时先加载 `envFile`，再依次叠加 `data` 与 `stringData`。通过 `wk3s sync export` 写回时仅保留 `envFile` 路径，绝不将文件中的密钥倾倒至 `stringData` |
| `data` | `map<string,string>` | 否 | 内联明文键值映射（`Secret` 导出写回时内联键值统一序列化为 `stringData`） |
| `stringData` | `map<string,string>` | 否 | 内联明文键值映射（同名键覆盖 `envFile` 与 `data`） |

### 3.3 `StatefulSet`（`apiVersion: apps/v1`）

| 字段 | 类型 | 必填 | 说明 |
| --- | --- | --- | --- |
| `spec.runtime` | `"unionid" \| "exec" \| "calcit-realtime"` | 否 | 默认 `"unionid"` |
| `spec.replicas` | `0 \| 1` | 否 | 默认 `1`；设为 `0` 时停止进程并释放数据库文件锁 |
| `spec.workingDir` | `string` | 否 | 子进程工作目录 |
| `spec.envFrom` | `list` | 否 | 支持 `{ configMapRef: { name } }` 与 `{ secretRef: { name } }` |
| `spec.env` | `list` | 否 | 支持 `{ name, value }` 或 `{ name, valueFrom: { configMapKeyRef \| secretKeyRef: { name, key } } }`；系统额外自动注入 `PORT` |
| `spec.unionid.dbPath` | `string` | `unionid` 必填 | `redb` 数据库文件路径；执行迁移前若该文件已存在，自动在 `<dbParent>/backups/` 生成迁移前快照并保留最近 5 份 |
| `spec.unionid.migrationsDir` | `string` | 否 | 启动前自动执行 `unionid migration apply --db <dbPath> --dir <migrationsDir>` |
| `spec.unionid.queriesDir` | `string` | 否 | 配合 `migrationsDir` 传入 `--queries <queriesDir>` |
| `spec.unionid.authTokenEnv` | `string` | 否 | 传给 `--http-auth-token-env` 的环境变量名，同时用于 `/v1/health` Bearer 探活 |
| `spec.unionid.readOnly` | `bool` | 否 | 默认 `false`；为 `true` 时附加 `--read-only` |
| `spec.wasm` | `string` | `calcit-realtime` 必填 | `calcit wasi --world realtime` 编译出的 `.wasm` 组件路径（自动注入 `WASI_COMPONENT_PATH`） |
| `spec.snapshotPath` | `string` | 否 | `calcit-realtime` 持久化 EDN 快照路径（自动注入 `REALTIME_SNAPSHOT_PATH`） |
| `spec.hostCommand` | `string` | 否 | `calcit-realtime` 自定义宿主启动命令（支持 `{PORT}` 占位符；未配置时默认执行 `calcit-wss`） |
| `spec.buildCommand` / `spec.upstreams` | `string` / `list` | 否 | `calcit-realtime` 模式下可选构建命令与 `CALCIT_HTTP_UPSTREAMS` 上游服务绑定 |
| `spec.exec.command` | `string` | `exec` 必填 | 可执行程序路径或命令名 |
| `spec.exec.args` | `list<string>` | 否 | 命令行参数列表；参数中的 `{PORT}` 会自动替换为分配的回环端口 |
| `spec.readinessProbe.httpGet.path` | `string` | 否 | `exec` / `calcit-realtime` 模式下可选 HTTP GET 探活路径（期望 `2xx`）；未设置时探活回环 TCP 连接；`unionid` 模式固定探活 `/v1/health` |

### 3.4 `Deployment`（`apiVersion: apps/v1`）

| 字段 | 类型 | 必填 | 说明 |
| --- | --- | --- | --- |
| `spec.runtime` | `"spin" \| "wasmtime" \| "calcit-realtime"` | 否 | 默认 `"spin"` |
| `spec.replicas` | `0 \| 1` | 否 | 默认 `1`；设为 `0` 时停止组件并由 Caddy 返回 `503` 启动引导页 |
| `spec.wasm` | `string` | 是 | WASI HTTP 0.2 或 `realtime` `.wasm` 组件路径（运行中变更时自动在新端口蓝绿探活后切换流量） |
| `spec.snapshotPath` / `spec.hostCommand` | `string` | 否 | `runtime: calcit-realtime` 可选快照路径与宿主命令（默认调用 `calcit-wss`，注入 `PORT`、`WASI_COMPONENT_PATH`、`REALTIME_SNAPSHOT_PATH`） |
| `spec.workingDir` | `string` | 否 | 执行 `buildCommand` 或 `calcit-realtime` 宿主的工作目录 |
| `spec.buildCommand` | `string` | 否 | 当传入 `--build` 或目标 `.wasm` 文件尚不存在时由 `sh -c` 执行的构建命令 |
| `spec.envFrom` / `spec.env` | `list` | 否 | 同 `StatefulSet`，注入到 Spin `spin.toml` `[component.*.environment]`、`wasmtime serve --env` 或 `calcit-realtime` 环境变量 |
| `spec.upstreams` | `list<{name, service}>` | 否 | 解析目标 `Service`（支持 `<svc>`、`<ns>/<svc>`、`<svc>.<ns>.svc`），拼装注入 `CALCIT_HTTP_UPSTREAMS` 并自动加入 Spin `allowed_outbound_hosts` |
| `spec.allowedOutboundHosts` | `list<string>` | 否 | `runtime: spin` 额外允许访问的外部主机列表（如 `https://api.example.com:443`） |
| `spec.readinessProbe.httpGet.path` | `string` | 否 | 启动后轮询 `GET http://127.0.0.1:<port><path>` 直至返回 `2xx`（最长等待 15 秒） |

### 3.5 `Service`（`apiVersion: v1`）

| 字段 | 类型 | 必填 | 说明 |
| --- | --- | --- | --- |
| `spec.workload` | `string` | 推荐 | 直接指定同命名空间下的目标 `Deployment` 或 `StatefulSet` 名称 |
| `spec.selector` | `map<string,string>` | 否 | 未设置 `spec.workload` 时，按 `metadata.labels` 子集匹配同命名空间工作负载 |
| `spec.port` / `spec.ports` | `u16` / `list` | 否 | 逻辑服务端口（默认 `80`），实际流量转发至目标工作负载的回环端口 |

### 3.6 `Ingress`（`apiVersion: networking.k8s.io/v1`）

| 字段 | 类型 | 必填 | 说明 |
| --- | --- | --- | --- |
| `spec.ingressClassName` | `string` | 否 | 默认 `"caddy"` |
| `spec.rules[].host` | `string` | 是 | 本地域名（推荐使用 `<name>.wasi.localhost`，macOS 免 `/etc/hosts` 自动回环解析） |
| `spec.rules[].http.paths[].path` | `string` | 否 | 路由路径（默认 `"/"`） |
| `spec.rules[].http.paths[].pathType` | `"Prefix" \| "Exact"` | 否 | 默认 `"Prefix"`；Caddy 渲染时严格按 `Exact` -> 更长 `Prefix` -> 静态资源 -> `"/"` 顺序匹配 |
| `spec.rules[].http.paths[].backend.service.name` | `string` | 与 `staticDir` 二选一 | 同命名空间（或 `<ns>/<svc>`）目标 `Service` 名称；反向代理默认开启 `flush_interval -1`（SSE 流式直通）与 WebSocket `Upgrade` 透传 |
| `spec.rules[].http.paths[].staticDir` | `string` | 与 `backend` 二选一 | 由 Caddy 直接开启 `encode zstd gzip` + `file_server` 托管的本地静态资源目录（相对清单父目录解析） |

### 3.7 `CronJob`（`apiVersion: batch/v1`）

| 字段 | 类型 | 必填 | 说明 |
| --- | --- | --- | --- |
| `spec.schedule` | `string` | 是 | 支持 `@every <N>s\|m\|h`（如 `@every 30s`、`@every 5m`）或标准 5 段式 Cron（`分 时 日 月 周`，支持 `*`、`*/n`、`a-b`、`a,b`） |
| `spec.suspend` | `bool` | 否 | 默认 `false`；设为 `true` 时暂停定时触发（仍支持在控制台点击“立即执行”） |
| `spec.httpTrigger.service` | `string` | 是 | 目标 `Service`（亦兼容嵌套在 `spec.jobTemplate.spec.httpTrigger` 下） |
| `spec.httpTrigger.method` | `string` | 否 | HTTP 方法，默认 `"POST"` |
| `spec.httpTrigger.path` | `string` | 否 | 请求路径，默认 `"/"` |
| `spec.httpTrigger.headers` | `map \| list` | 否 | 请求头，值可为字面量字符串、`{ secretKeyRef: { name, key } }` 或 `{ configMapKeyRef: { name, key } }` |
| `spec.httpTrigger.body` | `string` | 否 | 可选请求体字符串 |

---

## 限制

- `StatefulSet` 与 `Deployment` 不支持容器镜像字段（`image`），仅调度本机 WASI 组件（`spin` / `wasmtime`）与受控本地进程侧车（`unionid` / `exec`）。
- 单个 `CronJob` 每次HTTP触发超时时间为 10 秒；若目标工作负载处于 `replicas: 0` 停止状态，定时调度会自动跳过本次触发而不拉起进程。
