# 新项目接入指南（Project Onboarding Guide）

本文档面向已完成业务开发的 WASI HTTP 0.2 应用（Calcit WASI、Spin 组件、Wasmtime HTTP 组件）及其本地数据侧车（`unionid` 或通用宿主机进程），说明如何将项目标准化接入 `wk3s` 本地集群、Caddy 本地域名网关与 `~/services` 声明式工作区。

> **隐私与配置边界**：业务项目仓库内仅保留**通用相对路径与占位配置**（如 `k8s/local-cluster.yaml`）；真实的本机绝对路径、持久化 `.redb` 数据文件路径、私有 Token 与端口规划统一存放在本机私有目录 `~/services/manifests/*.yaml` 中，切勿提交到公开代码仓库。

---

## 1. 接入前自检清单（应用侧契约）

在编写或导入 `wk3s` 清单前，确认目标项目满足以下 4 项最小运行契约：

1. **WASI HTTP 0.2 组件产物**：
   - 项目可编译生成标准 `wasi:http/proxy@0.2.0` `.wasm` 组件（例如 `calcit calcit.cirru wasi --world http -o build/app.wasm` 或 `spin build`）。
   - 建议暴露无鉴权的健康检查路由（如 `GET /health` 返回 `200 OK`），供 `readinessProbe.httpGet.path` 探活；未配置 `readinessProbe` 时，`wk3s` 默认以回环 TCP 端口连通作为就绪条件。
2. **环境变量与上游服务发现（`CALCIT_HTTP_UPSTREAMS`）**：
   - 业务配置与密钥通过环境变量读取（由 `ConfigMap` / `Secret` 的 `envFrom` 或 `env` 注入）。
   - 若组件需要访问数据库侧车或其它内部微服务，在 `Deployment.spec.upstreams` 中声明 `{ name: "<别名>", service: "<Service名称>" }`。`wk3s` 会在启动前自动解析目标 `Service` 分配到的实际回环端口（如 `31000`），向组件注入环境变量：
     ```text
     CALCIT_HTTP_UPSTREAMS=<别名>=http://127.0.0.1:<实际端口>[,<别名2>=http://127.0.0.1:<端口2>]
     ```
     对于 `runtime: spin`，`wk3s` 同时会自动把对应 `http://127.0.0.1:<实际端口>` 写入生成的 `spin.toml` `allowed_outbound_hosts` 白名单，无需手动硬编码端口号。
3. **有状态数据库、WIT 存储或可移植组件插件（可选）**：
   - **`runtime: unionid`**：提供 `migrationsDir`（可选）、`queriesDir`（可选）与鉴权 Token 环境变量名（如 `UNIONID_AUTH_TOKEN`）。`wk3s` 会在启动进程前自动执行 `unionid migration apply`，再以 `--no-tcp --http-addr 127.0.0.1:<port>` 启动服务并携带 Bearer Token 校验 `GET /v1/health`；控制台右侧详情栏支持一键创建 `.redb` 快照备份并查看备份历史。
   - **社区标准 WIT 存储与 Rust/C/Zig WIT 插件组件**：若应用需通过 `calcit-bindgen import-wit` 接入 `wasi:keyvalue` / Spin SQLite / PostgreSQL，或通过 `deps.cirru` `:wasi-components` 静态组合第三方 `.wasm` 纯计算插件，以及在 `unionid.calcit` 中设计 `:wasi` / `:mock` 双模式单元测试，请参见 **[WASI 社区标准 WIT 存储与可移植组件插件指南（`docs/wasi-wit-storage-and-plugins.md`）](wasi-wit-storage-and-plugins.md)**。
   - **`runtime: exec`**：任意需要伴随运行的本地二进制或脚本侧车，支持通过环境变量 `PORT` 或命令行参数占位符 `{PORT}` 接收 `wk3s` 分配的回环端口（`31000..=31999`）。
4. **定时任务触发接口（可选）**：
   - `wk3s` 的 `CronJob` 通过向集群内 `Service` 发送回环 HTTP 请求触发任务（默认 `POST`）。建议应用在内部路径（如 `/_internal/cron/<task>`）校验来自 `Secret` 的专用请求头（如 `X-Cron-Secret`）。

---

## 2. 三种接入路径

根据项目是否需要在源码仓库内附带部署模板，选择以下任一路径接入：

### 路径 A：项目自带 `k8s/local-cluster.yaml` + 导入本机 `~/services`（推荐）

适合正式维护的项目：在项目仓库内保留脱敏模板，在本机 `~/services` 内维护本机覆盖配置，同时获得上游清单演进提醒。

1. **在业务项目仓库创建 `k8s/local-cluster.yaml`**（或根目录 `wk3s.yaml`）：
   - 所有路径使用相对于该 YAML 文件的相对路径（如 `workingDir: ..`、`wasm: ../build/app.wasm`、`migrationsDir: ../db/migrations`）。
   - `Secret` 中仅写本地开发占位值（如 `dev-placeholder-change-in-local-services`）。
2. **收纳到本机 `~/services/manifests/`**（任选其一）：
   - **Web 控制台一键导入**：若项目父目录已配置在 `~/services/cluster.yaml` 的 `scanDirs` 中，打开 `http://console.wasi.localhost:8080` -> **配置同步与发现**，在“发现的本地 WASI 项目”卡片中点击 **导入并应用**。
   - **命令行应用并导出**：
     ```bash
     # 先在项目目录构建并试运行
     wk3s apply -f k8s/local-cluster.yaml --build

     # 按终端黄色提示一键导出到 ~/services/manifests/<namespace>.yaml
     wk3s sync export -n <namespace>
     ```
3. **在本机私有清单中定制本机参数**：
   - 如需调整加载顺序，可将导出的文件重命名为 `~/services/manifests/<两位序号>-<名称>.yaml`（例如 `60-my-app.yaml`）。
   - 在本机 `~/services/manifests/60-my-app.yaml` 中将 `Secret` 改为本机真实随机密钥，并将 `dbPath` 指向 `~/services/data/<my-app>.redb`（`wk3s` 的上游对比器专门允许本地覆盖 `dbPath` 与 `replicas` 而不误报漂移）。
   - 执行 `wk3s sync apply` 并确认 `wk3s sync status` 显示 `✓ IN SYNC`。

### 路径 B：仅在本机 `~/services/manifests/` 新建清单（零仓库改动）

适合实验服务、第三方 `.wasm` 组件或不希望改动上游仓库的场景：

1. 直接在 `~/services/manifests/` 下新建 `<序号>-<名称>.yaml`（如 `70-experiment.yaml`），复制下方第 3 节对应模板并填入构建产物路径与本地域名（如 `exp.wasi.localhost`）。
2. 应用并验证：
   ```bash
   wk3s sync apply --build
   wk3s sync status
   curl -i http://exp.wasi.localhost:8080/health
   ```

### 路径 C：已有 `spin.toml` 项目零配置自动合成

若项目根目录已有标准 `spin.toml`（含 `source = "...wasm"` 与可选 `[component.*.build] command = "..."`）：

1. 确保项目父目录在 `~/services/cluster.yaml` 的 `scanDirs` 中（且未被 `excludeScanPatterns` 排除）。
2. 打开 `http://console.wasi.localhost:8080` -> **配置同步与发现**，点击该项目右侧的 **导入配置**。
3. `wk3s` 会自动合成包含溯源注解的 `Namespace`、`Deployment`（默认 `replicas: 0` 按需停止）、`Service` 与 `Ingress`（域名默认 `<项目名>.wasi.localhost`）并写入 `~/services/manifests/`。

---

## 3. 标准接入配置模板

### 模板 1：无状态 WASI HTTP 服务 / SSR / REST API

适用于不需要本地数据库的纯前端 SSR、API 网关或工具服务（`runtime` 可选 `spin` 或 `wasmtime`）：

```yaml
apiVersion: v1
kind: Namespace
metadata:
  name: my-api
---
apiVersion: v1
kind: ConfigMap
metadata:
  name: my-api-config
  namespace: my-api
data:
  APP_ENV: local
  LOG_LEVEL: info
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: my-api-server
  namespace: my-api
  labels:
    app: my-api-server
spec:
  # 可选 "spin"（默认，支持自动生成 spin.toml 与外呼白名单）或 "wasmtime"（wasmtime serve -Scli=y）
  runtime: spin
  # 1 = 随集群常驻运行；0 = 默认停止不占内存，需要时在 Web 控制台一键启动
  replicas: 1
  workingDir: ..
  wasm: ../build/my-api.wasm
  buildCommand: calcit calcit.cirru wasi --world http -o ./build/my-api.wasm
  envFrom:
    - configMapRef:
        name: my-api-config
  # 若组件需访问外部公网 HTTPS API（仅 runtime: spin 需要显式放行）
  allowedOutboundHosts: []
  readinessProbe:
    httpGet:
      path: /health
---
apiVersion: v1
kind: Service
metadata:
  name: my-api-server
  namespace: my-api
spec:
  workload: my-api-server
  port: 80
---
apiVersion: networking.k8s.io/v1
kind: Ingress
metadata:
  name: my-api-ingress
  namespace: my-api
spec:
  ingressClassName: caddy
  rules:
    - host: my-api.wasi.localhost
      http:
        paths:
          - path: /
            pathType: Prefix
            backend:
              service:
                name: my-api-server
                port:
                  number: 80
```

### 模板 2：WASI 全栈应用 + `unionid` 数据库 + `CronJob` 定时任务

适用于前后端同构 Web 应用（完整可运行示例亦见仓库 [`examples/fullstack-with-db-and-cron.yaml`](../examples/fullstack-with-db-and-cron.yaml)）：

```yaml
apiVersion: v1
kind: Namespace
metadata:
  name: my-app
---
apiVersion: v1
kind: Secret
metadata:
  name: my-app-secrets
  namespace: my-app
stringData:
  # 在项目仓库模板中仅放占位值；导入 ~/services/manifests/ 后替换为本机私有随机密钥
  UNIONID_AUTH_TOKEN: replace-with-local-random-token
  APP_SESSION_SECRET: replace-with-local-session-secret
  APP_CRON_SECRET: replace-with-local-cron-secret
---
apiVersion: v1
kind: ConfigMap
metadata:
  name: my-app-config
  namespace: my-app
data:
  APP_ENV: local
---
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: app-db
  namespace: my-app
spec:
  runtime: unionid
  replicas: 1
  envFrom:
    - secretRef:
        name: my-app-secrets
  unionid:
    # 导入 ~/services/manifests/ 后可改为本机统一数据目录（如 ~/services/data/my-app.redb 的绝对路径）
    dbPath: ../data/my-app.redb
    migrationsDir: ../db/migrations
    queriesDir: ../db/queries
    authTokenEnv: UNIONID_AUTH_TOKEN
---
apiVersion: v1
kind: Service
metadata:
  name: app-db
  namespace: my-app
spec:
  workload: app-db
  port: 7879
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: app-web
  namespace: my-app
spec:
  runtime: spin
  replicas: 1
  workingDir: ..
  wasm: ../build/app.wasm
  buildCommand: bash scripts/build.sh
  envFrom:
    - configMapRef:
        name: my-app-config
    - secretRef:
        name: my-app-secrets
  # 自动注入 CALCIT_HTTP_UPSTREAMS="unionid=http://127.0.0.1:<app-db端口>" 并放行 Spin 外呼白名单
  upstreams:
    - name: unionid
      service: app-db
  readinessProbe:
    httpGet:
      path: /health
---
apiVersion: v1
kind: Service
metadata:
  name: app-web
  namespace: my-app
spec:
  workload: app-web
  port: 80
---
apiVersion: networking.k8s.io/v1
kind: Ingress
metadata:
  name: app-ingress
  namespace: my-app
spec:
  ingressClassName: caddy
  rules:
    - host: my-app.wasi.localhost
      http:
        paths:
          - path: /
            pathType: Prefix
            backend:
              service:
                name: app-web
                port:
                  number: 80
---
apiVersion: batch/v1
kind: CronJob
metadata:
  name: cleanup-expired-sessions
  namespace: my-app
spec:
  # 支持 "@every 30s" / "@every 5m" / "@every 1h" 或标准 5 段式 Cron（如 "*/10 * * * *"）
  schedule: "@every 15m"
  suspend: false
  httpTrigger:
    service: app-web
    method: POST
    path: /_internal/cron/cleanup
    headers:
      X-Cron-Secret:
        secretKeyRef:
          name: my-app-secrets
          key: APP_CRON_SECRET
```

### 模板 3：接入自定义本地进程侧车（`StatefulSet runtime: exec`）

当应用需要对接非 `unionid` 的本地服务（例如自定义 Rust/Go 搜索索引进程、本地键值存储或模型推理侧车）时，使用 `runtime: exec`：

```yaml
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: search-sidecar
  namespace: my-app
spec:
  runtime: exec
  replicas: 1
  workingDir: /path/to/sidecar
  exec:
    command: ./bin/local-search-server
    # {PORT} 会在启动时替换为 wk3s 分配的 31000..=31999 回环端口（同时也会注入 PORT 环境变量）
    args:
      - "--listen"
      - "127.0.0.1:{PORT}"
  readinessProbe:
    httpGet:
      path: /healthz
---
apiVersion: v1
kind: Service
metadata:
  name: search-sidecar
  namespace: my-app
spec:
  workload: search-sidecar
  port: 9000
```

随后在同一命名空间下的 `Deployment.spec.upstreams` 中添加 `{ name: search, service: search-sidecar }`，或从其它命名空间通过 `{ name: search, service: my-app/search-sidecar }` 跨命名空间引用。

### 模板 4：同域名静态资源直出（`staticDir`）+ 多路径 API / SSE 路由

同一个本地域名可将 `/assets` 交由 Caddy `file_server`（带 `zstd` / `gzip` 压缩）零开销直出，同时将 `/api`（含 SSE `text/event-stream` 无缓冲流式输出）与 `/` 页面分发到不同 `Service`：

```yaml
apiVersion: networking.k8s.io/v1
kind: Ingress
metadata:
  name: portal-ingress
  namespace: portal
spec:
  rules:
    - host: portal.wasi.localhost
      http:
        paths:
          - path: /healthz
            pathType: Exact
            backend:
              service:
                name: portal-api
          - path: /assets
            pathType: Prefix
            staticDir: ../public/assets
          - path: /api
            pathType: Prefix
            backend:
              service:
                name: portal-api
          - path: /
            pathType: Prefix
            backend:
              service:
                name: portal-web
```

### 模板 5：WebSocket 实时协同应用（`runtime: calcit-realtime` + `Secret.envFile`）

当应用使用 `calcit wasi --world realtime` 构建实时状态组件时，可使用 `runtime: calcit-realtime`（Caddy 自动支持 `ws://realtime.wasi.localhost:8080` WebSocket 升级）：

```yaml
apiVersion: v1
kind: Secret
metadata:
  name: realtime-secrets
  namespace: realtime-app
# 从本机私有 .env 文件加载密钥；wk3s sync export 写回时仅保留 envFile 路径而不导出密钥明文
envFile: ../secrets.local.env
---
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: realtime-hub
  namespace: realtime-app
spec:
  runtime: calcit-realtime
  replicas: 1
  workingDir: ..
  wasm: ../build/realtime.wasm
  snapshotPath: ../data/realtime-snapshot.edn
  buildCommand: calcit calcit.cirru wasi --world realtime -o ./build/realtime.wasm
  envFrom:
    - secretRef:
        name: realtime-secrets
---
apiVersion: v1
kind: Service
metadata:
  name: realtime-hub
  namespace: realtime-app
spec:
  workload: realtime-hub
  port: 8080
---
apiVersion: networking.k8s.io/v1
kind: Ingress
metadata:
  name: realtime-ingress
  namespace: realtime-app
spec:
  rules:
    - host: realtime.wasi.localhost
      http:
        paths:
          - path: /
            pathType: Prefix
            backend:
              service:
                name: realtime-hub
```

---

## 4. 日常迭代、按需启停与同步运维

1. **业务代码修改后重新构建并平滑热更新**：
   ```bash
   wk3s sync apply --build
   # 或只针对单个清单触发构建与更新：
   wk3s apply -f ~/services/manifests/60-my-app.yaml --build
   ```
   `wk3s` 会计算 `.wasm` 文件的 SHA-256 与解析后环境变量指纹：只有实际发生变化的组件才会重启，其余运行中服务保持 `unchanged` 零中断。
2. **低频服务按需停止（`replicas: 0`）**：
   - 本机接入十几个项目后，可将不常用的服务设为 `replicas: 0`（在 Web 控制台点 **停止**，或执行 `wk3s scale deploy/<name> -n <ns> --replicas 0`）。
   - 停止后不占用宿主机进程，且立即释放 `unionid` `.redb` 独占文件锁；此时浏览器访问该域名会收到带有一键跳转控制台链接的 `503 Service Stopped` 提示页。
   - 再次启动 `Deployment`（`replicas: 1`）时，若其 `upstreams` 依赖同命名空间下处于 `0/0 Stopped` 的 `StatefulSet` 数据库，`wk3s` 会**自动先拉起该 `StatefulSet` 并等待探活通过**，再启动前端 `Deployment`。
3. **保持运行态与 `~/services` 声明式文件同步，并衔接 Linux `k3s` 生产部署**：
   - Web 控制台左下角默认开启 **操作自动写回配置文件**，界面上的启停、改域名、暂停定时任务都会直接写回 `~/services/manifests/*.yaml`。
   - 随时可通过 `wk3s sync status` 与 `wk3s sync diff` 检查是否存在未收纳的临时命名空间、运行态漂移或上游项目 `k8s/local-cluster.yaml` 新增的环境变量/探针变更。
   - 需要将同一份 `.wasm` 部署至 Linux 服务器时，执行 `wk3s export-k8s -n <ns> --image-prefix ghcr.io/example/apps -o k3s-prod.yaml`（或在控制台右侧点击 **导出 k8s 清单**），详见 [`docs/linux-k3s-compatibility.md`](linux-k3s-compatibility.md)。
4. **macOS 登录自动常驻与数据库备份**：
   - 执行 `wk3s system install` 注册 macOS `LaunchAgent` 登录自动拉起集群；`wk3s system status` 查看运行状态。
   - `unionid` 数据库在执行迁移前会自动备份至 `<dbParent>/backups/`（保留最近 5 份）；日常亦可随时执行 `wk3s backup -n <ns>` 手动生成快照备份。

---

## 5. 常见接入问题排错

| 现象 | 常见原因 | 排查与解决命令 |
| --- | --- | --- |
| `Deployment '...' wasm component '...' does not exist` | 首次应用未编译 `.wasm` 或相对路径基准写错（相对路径均以**该 YAML 文件所在目录**为基准） | 运行 `wk3s apply -f <manifest.yaml> --build`，或检查 `spec.wasm` 与 `spec.workingDir` |
| Spin 组件访问数据库或上游报 `OutboundHttpError` / 拒绝连接 | 未在 `Deployment.spec.upstreams` 声明该 `Service`，或外呼第三方域名未列入 `allowedOutboundHosts` | 在 `spec.upstreams` 中声明内部 `Service`（自动放行），外部域名加入 `spec.allowedOutboundHosts` |
| `StatefulSet` `unionid` 启动报 `/v1/health returned HTTP 401` | `spec.unionid.authTokenEnv` 指定的环境变量未通过 `env` / `envFrom` 注入到该 `StatefulSet` | 确保 `StatefulSet.spec.envFrom` 包含定义了该 Token 的 `secretRef` |
| 访问 `http://<app>.wasi.localhost:8080` 返回 `503 Service Stopped` | 目标 `Deployment` 或 `StatefulSet` 当前为 `replicas: 0` 按需停止状态 | 在 `http://console.wasi.localhost:8080` 点击对应卡片的 **启动**，或执行 `wk3s scale deploy/<name> -n <ns> --replicas 1` |
| 组件启动后很快退出或探活超时 | `readinessProbe.httpGet.path` 路由返回了非 `2xx`（例如被鉴权中间件拦截返回 `401`/`404`） | 执行 `wk3s logs <workload> -n <ns> --tail 100` 查看工作负载标准输出与 Spin 组件日志 |
| 想免去 `:8080` 直接用 `http://<app>.wasi.localhost/` 访问 | 非特权守护进程默认绑定 `:8080` | 在本机监听 `:80` 的系统级 Caddy 配置中添加 `import ~/.wk3s/gateway/port80-system-caddy.snippet` 并重载系统 Caddy |

---

## 限制

- `wk3s` 仅面向单机本地开发与多服务联调，所有网关、控制台与工作负载端口均绑定在 `127.0.0.1` / `::1` 回环接口。
- `Deployment` 与 `StatefulSet` 的 `spec.replicas` 仅支持 `0`（按需停止）或 `1`（单进程实例运行）。
- `*.localhost`（如 `*.wasi.localhost`）在 macOS 上自动解析回环无需配置；若使用 `.local` / `.test` 等自定义后缀域名，需按 `wk3s hosts` 提示自行写入 `/etc/hosts`。
