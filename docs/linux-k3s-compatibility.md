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

## 3. Linux 主机 `k3s` + SpinKube 节点一次性初始化（Runbook）

在新装的 Linux 主机（如 Ubuntu 24.04 / Debian 12，`x86_64` 或 `arm64`，2 vCPU / 4 GB RAM 即可承载数十个 WASI 组件实例）上，按以下三步完成环境准备。

> **注意 `k3s` 的 `containerd` 模板约定**：`k3s` 重启时会重新生成 `config.toml`，注册 `containerd-shim-spin` 时必须写入同目录下的 **`config.toml.tmpl`** 模板文件，才能在节点重启后持久生效。

```bash
# 1. 安装单节点 k3s（内置 Traefik Ingress 与 local-path 本地持久化卷）
curl -sfL https://get.k3s.io | INSTALL_K3S_EXEC="server --write-kubeconfig-mode 600" sh -
export KUBECONFIG=/etc/rancher/k3s/k3s.yaml

# 2. 安装 containerd-shim-spin-v2 并注册到 k3s 的 config.toml.tmpl
ARCH=$(uname -m)
curl -fsSL "https://github.com/spinframework/containerd-shim-spin/releases/download/v0.17.0/containerd-shim-spin-v2-linux-${ARCH}.tar.gz" \
  | sudo tar -xz -C /usr/local/bin
sudo chmod +x /usr/local/bin/containerd-shim-spin-v2

sudo cp /var/lib/rancher/k3s/agent/etc/containerd/config.toml \
        /var/lib/rancher/k3s/agent/etc/containerd/config.toml.tmpl
cat <<'TOML' | sudo tee -a /var/lib/rancher/k3s/agent/etc/containerd/config.toml.tmpl
[plugins."io.containerd.grpc.v1.cri".containerd.runtimes.spin]
  runtime_type = "io.containerd.spin.v2"
TOML
sudo systemctl restart k3s

# 3. 安装 cert-manager 与 SpinKube（RuntimeClass + CRD + Shim Executor + Spin Operator）
kubectl apply -f https://github.com/cert-manager/cert-manager/releases/download/v1.16.2/cert-manager.yaml
kubectl wait --for=condition=Available --timeout=180s -n cert-manager deployment --all

kubectl apply -f https://github.com/spinframework/spin-operator/releases/download/v0.5.0/spin-operator.runtime-class.yaml
kubectl apply -f https://github.com/spinframework/spin-operator/releases/download/v0.5.0/spin-operator.crds.yaml
kubectl apply -f https://github.com/spinframework/spin-operator/releases/download/v0.5.0/spin-operator.shim-executor.yaml
helm install spin-operator --namespace spin-operator --create-namespace --version 0.5.0 --wait \
  oci://ghcr.io/spinframework/charts/spin-operator
```

---

## 4. 打包推送同一份 `.wasm` 到 OCI 仓库并在 Linux `k3s` 部署

1. **在 macOS 上编译并验证 `.wasm` 组件**（`.wasm` 与宿主机操作系统及 CPU 架构无关，Apple Silicon 编译出的组件可直接运行在 `x86_64` 或 `arm64` Linux `k3s` 上）：
   ```bash
   calcit calcit.cirru wasi --world http -o ./build/app.wasm
   wk3s apply -f k8s/local-cluster.yaml
   curl -fsS http://fullstack.wasi.localhost:8080/health
   ```
2. **使用 `spin registry push` 将同一份 `.wasm` 推送为 OCI Wasm 工件**：
   - **出站白名单注意**：打包进生产 OCI 工件的 `spin.toml` 中，`allowed_outbound_hosts` 须包含目标 Kubernetes 集群内 `Service` DNS（例如 `["http://demo-db.demo-fullstack.svc.cluster.local:7879"]`），以便 `containerd-shim-spin` 沙箱放行对集群内 `unionid` 服务的 HTTP 请求：
   ```bash
   spin registry push --from ./spin.prod.toml ghcr.io/example/apps/demo-web:v0.1.0
   ```
3. **在 Linux `k3s` 集群上注入生产密钥并应用清单**：
   - **状态库副本约束**：`unionid` 基于 `redb` 单进程独占文件锁保证事务一致性，在线上 `k3s` 中须保持 `StatefulSet` `replicas: 1`（无状态 `SpinApp` 则可自由多副本水平扩缩容）；
   - **HTTPS 与 SSE 流式透传**：在导出的 `Ingress` 上添加 `cert-manager.io/cluster-issuer: letsencrypt-prod` 与 `tls:` 字段即可自动签发公网证书；`k3s` Traefik 配合 `calcit.web.sse` 的 `no-transform` / `X-Accel-Buffering: no` 响应头可直接无缓冲透传 SSE 流：
   ```bash
   wk3s export-k8s -f k8s/local-cluster.yaml --image-prefix ghcr.io/example/apps -o k3s-prod.yaml
   # 在目标 k3s 集群预先从受控环境文件创建生产 Secret（避免将生产密钥写入 YAML）
   kubectl create namespace demo-fullstack --dry-run=client -o yaml | kubectl apply -f -
   kubectl -n demo-fullstack create secret generic demo-secrets --from-env-file=./prod.env
   # 将 k3s-prod.yaml 中的镜像 tag 固定为 :v0.1.0、APP_ENV 设为 production 后应用
   kubectl apply -f k3s-prod.yaml
   ```

若生产集群采用 **wasmCloud**，同样可直接加载同一份 `wasi:http/proxy@0.2.0` OCI `.wasm` 组件并通过 `CALCIT_HTTP_UPSTREAMS` 访问同一 Kubernetes `Service` DNS。

---

## 限制

- `wk3s export-k8s` 负责生成声明式 Kubernetes / SpinKube YAML 清单，不负责构建容器镜像或向远程 OCI 仓库推送制品。
- 使用 `Secret.envFile` 引用的本地密钥不会写入导出的 YAML 文件，部署至 Linux `k3s` 前需通过 `kubectl create secret` 或集群密钥管理组件注入对应键值。
- 使用 `Ingress` `staticDir` 在本机由 Caddy 直出的静态目录，在 Linux `k3s` 上需由独立静态文件容器 `Service` 或对象存储/CDN 承载。
