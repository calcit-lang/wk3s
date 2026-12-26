# macOS `wk3s` 与 Linux `k3s`（SpinKube）双端连续性指南

`wk3s` 与社区标准 **Linux `k3s` + SpinKube（`containerd-shim-spin`）** 分别承担个人工作站常驻运行与 Linux 服务器生产集群编排职责，两者直接运行**完全相同的 WASI `.wasm` 组件产物**：

| 维度 | macOS 个人工作站（`wk3s`） | Linux 生产 / 云端服务器（`k3s` + SpinKube） |
| --- | --- | --- |
| **定位** | 零虚拟机、零容器守护进程的 macOS 原生长期运行控制面与 Caddy 本地域名网关 | 社区标准轻量 Kubernetes（`k3s`）+ WebAssembly 运行时垫片 |
| **WASI 组件产物** | 同一份 `wasi:http/proxy@0.2.0` `.wasm` 文件 | **完全相同的 `.wasm` 文件**（通过 `spin registry push` 推送至 OCI 仓库） |
| **HTTP 执行引擎** | 宿主机原生 `spin up` / `wasmtime serve`（`127.0.0.1:30000..=30999` 蓝绿热切换） | `SpinApp`（`core.spinkube.dev/v1alpha1`）+ `containerd-shim-spin`（或 `wasmCloud`） |
| **上游服务发现** | 自动注入 `CALCIT_HTTP_UPSTREAMS=<别名>=http://127.0.0.1:<回环端口>` | `wk3s export-k8s` 自动转换为 `CALCIT_HTTP_UPSTREAMS=<别名>=http://<svc>.<ns>.svc.cluster.local:<port>` |
| **有状态数据库** | 原生 `unionid` 子进程 + 迁移前 `.redb` 自动备份（`replicas: 0` 立即释放文件锁） | 标准 `apps/v1` `StatefulSet` + `PersistentVolumeClaim`（`/data/<db>.redb`） |
| **入口网关** | 单一双栈回环 Caddy（`*.wasi.localhost:8080`、静态目录直出、SSE `flush_interval -1`） | `networking.k8s.io/v1` `Ingress`（`k3s` 内置 Traefik / NGINX / Caddy Ingress Controller） |
| **定时任务** | 守护进程内置毫秒级开销 HTTP 触发器 | 标准 `batch/v1` `CronJob`（`curl` 容器携带 `secretKeyRef` 环境变量请求集群 DNS） |

---

## 1. 同一份 Calcit WASI `.wasm` 的端到端流转

应用业务代码只读取标准环境变量（包括 `CALCIT_HTTP_UPSTREAMS`），无需感知底层运行在 macOS `wk3s` 还是 Linux `k3s`：

```mermaid
flowchart LR
  Calcit["Calcit 源码 (calcit.cirru)"] -->|"calcit wasi --world http"| Wasm["app.wasm (WASI HTTP 0.2 组件)"]
  Wasm -->|"本机直接加载 + 蓝绿热重载"| MacWk3s["macOS wk3s (spin / wasmtime + Caddy)"]
  Wasm -->|"spin registry push <oci>"| Oci["OCI Registry (ghcr.io/example/apps/app:latest)"]
  MacWk3s -->|"wk3s export-k8s"| K8sYaml["k3s + SpinKube 多文档 YAML"]
  Oci --> LinuxK3s["Linux k3s + SpinKube (containerd-shim-spin)"]
  K8sYaml -->|"kubectl apply -f"| LinuxK3s
```

---

## 2. 使用 `wk3s export-k8s` 导出生产清单

`wk3s` 内置离线与在线双模式清单转换器（亦可在 Web 控制台右侧详情栏点击 **导出 k8s 清单** 标签页一键预览和复制）：

```bash
# 方式 A：直接从项目内的 YAML 模板离线导出（无需启动守护进程）
wk3s export-k8s \
  -f examples/fullstack-with-db-and-cron.yaml \
  --image-prefix ghcr.io/example/apps \
  -o dist/k3s-production.yaml

# 方式 B：从当前本机运行命名空间导出并直接通过管道预览或应用到远程 k3s
wk3s export-k8s -n demo-fullstack --image-prefix ghcr.io/example/apps
```

导出器在生成 YAML 时会自动完成以下生产级规范化与脱敏：

1. **剥离本机路径注解**：自动移除 `wk3s.calcit.org/project-dir` 与 `wk3s.calcit.org/origin-manifest` 等工作站本地路径注解，且绝不把 `Secret.envFile` 中的本地密钥明文导出到 YAML。
2. **`Deployment` -> `SpinApp`**：将 `runtime: spin | wasmtime` 的工作负载转换为 `core.spinkube.dev/v1alpha1` `SpinApp`（`executor: containerd-shim-spin`），将 `envFrom` 中的已知键展开为 Kubernetes `valueFrom` 引用，并把 `upstreams` 重写为集群内 DNS（`http://<service>.<namespace>.svc.cluster.local:<port>`）。
3. **`StatefulSet (unionid)` -> `PersistentVolumeClaim` + `StatefulSet`**：生成 `ReadWriteOnce` 持久化卷声明、可选的 `unionid-migrate` `initContainer` 以及监听 `0.0.0.0:7879` 的 `unionid server` 容器。
4. **`Service` & `Ingress`**：将 `wk3s` 的 `spec.workload` 简写展开为标准 `ClusterIP` `selector: { app: <name> }`，并将 `ingressClassName: caddy` 映射为 `k3s` 默认的 `traefik`（若某条路由使用了本地 `staticDir`，自动在注解中生成静态资源服务部署提示）。
5. **`CronJob`**：将 `@every 10m` 等间隔语法规范化为标准 5 段式 Cron（`*/10 * * * *`），生成 `batch/v1` `CronJob`，并通过 `secretKeyRef` 环境变量向 `curl` 注入鉴权请求头，避免在命令行参数中硬编码密钥。
6. **`runtime: calcit-realtime`（WebSocket 实时服务）**：导出为运行 `calcit-wss` 宿主容器的标准 `Deployment` 或带 `PersistentVolumeClaim` 快照卷的 `StatefulSet`，注入 `PORT`、`WASI_COMPONENT_PATH` 与 `REALTIME_SNAPSHOT_PATH`。

---

## 3. 打包推送同一份 `.wasm` 到 OCI 仓库并在 Linux `k3s` 部署

1. **在 macOS 上编译并验证 `.wasm` 组件**：
   ```bash
   calcit calcit.cirru wasi --world http -o ./build/app.wasm
   wk3s apply -f k8s/local-cluster.yaml
   curl -fsS http://fullstack.wasi.localhost:8080/health
   ```
2. **使用 `spin registry push` 将同一份 `.wasm` 推送为 OCI Wasm 工件**：
   ```bash
   spin registry push --from ./spin.toml ghcr.io/example/apps/demo-web:latest
   ```
3. **在已安装 SpinKube（`containerd-shim-spin` + Spin Operator）的 Linux `k3s` 集群上部署**：
   ```bash
   wk3s export-k8s -f k8s/local-cluster.yaml --image-prefix ghcr.io/example/apps -o k3s-prod.yaml
   # 在目标 k3s 集群预先创建生产环境 Secret（例如从受控环境文件创建）
   kubectl create namespace demo-fullstack --dry-run=client -o yaml | kubectl apply -f -
   kubectl -n demo-fullstack create secret generic demo-secrets --from-env-file=./prod.env
   # 应用导出的生产拓扑清单
   kubectl apply -f k3s-prod.yaml
   ```

若生产集群采用 **wasmCloud**，同样可直接加载同一份 `wasi:http/proxy@0.2.0` OCI `.wasm` 组件并通过 `CALCIT_HTTP_UPSTREAMS` 访问同一 Kubernetes `Service` DNS。

---

## 限制

- `wk3s export-k8s` 负责生成声明式 Kubernetes / SpinKube YAML 清单，不负责构建容器镜像或向远程 OCI 仓库推送制品。
- 使用 `Secret.envFile` 引用的本地密钥不会写入导出的 YAML 文件，部署至 Linux `k3s` 前需通过 `kubectl create secret` 或集群密钥管理组件注入对应键值。
- 使用 `Ingress` `staticDir` 在本机由 Caddy 直出的静态目录，在 Linux `k3s` 上需由独立静态文件容器 `Service` 或对象存储/CDN 承载。
