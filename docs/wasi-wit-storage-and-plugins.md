# WASI 社区标准 WIT 存储与可移植组件插件接入指南

本文档说明运行在 macOS `wk3s` 本地集群与 Linux `k3s`（SpinKube / `containerd-shim-spin`）生产集群上的 Calcit WASI 组件，如何在保持 **100% 静态类型契约、零 `Dynamic` 泄漏、同一份 `.wasm` 双端运行** 的前提下，接入以下三类存储与扩展插件：

1. **社区标准宿主 WIT 存储接口**：通过 `calcit-bindgen import-wit` 绑定 `wasi:keyvalue`、Spin `fermyon:spin/sqlite` 与 PostgreSQL（`fermyon:spin/postgres`）。
2. **零宿主导入的可移植 WIT 插件组件**：通过 `deps.cirru` `:wasi-components`（含 `:sha256` 完整性锁定）引入 Rust / C / Zig 编译的纯计算 WebAssembly Component，构建时自动静态组合，本地 `calcit test` 通过 `calcit_wasmtime` 零配置执行。
3. **本地 `unionid` 数据库侧车 + `unionid.calcit`**：在 `wk3s` 中托管 `StatefulSet (runtime: unionid)`，应用侧使用 `UnidBackend` 名义枚举在生产环境 `:wasi` 与单元测试 `:mock` 之间无缝切换。

---

## 选型矩阵与架构概览

| 方案 | 典型接口 / 协议 | macOS `wk3s` 运行形态 | Linux `k3s`（SpinKube）运行形态 | 适用场景 |
| --- | --- | --- | --- | --- |
| **宿主 WIT 存储** | `wasi:keyvalue`、`fermyon:spin/sqlite`、`fermyon:spin/postgres` | `spin up` 宿主提供本地 SQLite / KV 或连接外部 PostgreSQL | `SpinApp` `runtimeConfig` 绑定集群 SQLite / Redis / PostgreSQL | 需要直接复用 CNCF Spin / WASI 社区生态托管存储与连接池 |
| **可移植 WIT 插件** | `<ns>:<pkg>/<iface>@<semver>`（零宿主导入） | `wasm-compose` 静态合入单一 `app.wasm`（`calcit test` 动态加载 `calcit_wasmtime`） | **完全相同的单一 `app.wasm`**，无需额外配置 Sidecar | Markdown 渲染、密码学验签、分词、Schema 校验等 CPU 纯计算库 |
| **`unionid` + `unionid.calcit`** | `calcit:http/upstream@0.1.0`（`POST /v1/query`） | `StatefulSet (runtime: unionid)` `.redb` 单文件 + 控制台一键快照备份 | `StatefulSet` + `PersistentVolumeClaim` + 集群 DNS `CALCIT_HTTP_UPSTREAMS` | 强类型 Schema 迁移、64 位整数无损查询、按需 `replicas: 0` 释放锁 |

```mermaid
flowchart TD
  App["Calcit 业务代码 (Static-Core, 零 Dynamic)"]
  Bindgen["calcit-bindgen import-wit"]
  HostWit["宿主 WIT 存储 (wasi:keyvalue / Spin SQLite / PostgreSQL)"]
  PluginWasm["Rust / C / Zig 纯计算插件 (.wasm + :sha256)"]
  UnidClient["unionid.calcit (UnidBackend :wasi | :mock)"]
  FinalWasm["单一自包含 app.wasm"]

  Bindgen -->|"生成 defstruct / defenum / defwasm-import"| App
  App -->|"1. 宿主运行期链接"| HostWit
  App -->|"2. calcit wasi 静态组合 / calcit test 动态桥接"| PluginWasm
  PluginWasm --> FinalWasm
  App -->|"3. CALCIT_HTTP_UPSTREAMS 有界出站"| UnidClient
```

---

## 1. 接入社区标准 WIT 存储（`wasi:keyvalue` / Spin SQLite / PostgreSQL）

当应用使用 `runtime: spin` 运行在 `wk3s` 与 SpinKube 时，可直接通过 `calcit-bindgen import-wit` 从官方 `.wit` 文件生成强类型 Calcit Snapshot，把宿主提供的键值库、SQLite 与 PostgreSQL 暴露为闭合 `Result` 函数。

### 1.1 生成强类型 WIT 绑定

将目标 WIT 定义放入项目的 `wit/` 目录，使用 `calcit-bindgen import-wit` 按接口名生成名义类型（`defstruct`、`defenum`）与 `defwasm-import` 声明：

```bash
# 1. WASI Key-Value 标准键值存储
calcit-bindgen import-wit wit/keyvalue.wit \
  --interface wasi:keyvalue/store@0.2.0 \
  --ns app.wit.kv \
  --out generated/kv

# 2. CNCF Spin 内置 SQLite 接口
calcit-bindgen import-wit wit/spin-sqlite.wit \
  --interface fermyon:spin/sqlite@2.0.0 \
  --ns app.wit.sqlite \
  --out generated/sqlite

# 3. CNCF Spin PostgreSQL 关系型数据库接口
calcit-bindgen import-wit wit/spin-postgres.wit \
  --interface fermyon:spin/postgres@2.0.0 \
  --ns app.wit.pg \
  --out generated/pg
```

生成产物具备完整静态类型签名（`Buffer` 映射为 `list<u8>`，显式宽度整数如 `Int64`/`UInt32` 一一对应 WIT 数值类型，错误分支映射为闭合名义 `Enum`），不会引入任何 `Dynamic`。

### 1.2 在 Calcit 业务层封装存储调用

建议将自动生成的 `app.wit.*` 命名空间包裹在领域仓储函数内，只向上层业务暴露领域 `Struct` 与 `AppError`：

```cirru
ns app.repo.kv-cache $ :require
  app.wit.kv :as kv

defenum CacheError
  :not-found
  :store-error String

defn read-cached-page (bucket-name cache-key)
  match (kv/open bucket-name)
    (:err err)
      Result :err $ CacheError :store-error (str err)
    (:ok bucket)
      match (kv/get bucket cache-key)
        (:err err)
          Result :err $ CacheError :store-error (str err)
        (:ok maybe-bytes)
          match maybe-bytes
            (:none) (Result :err $ CacheError :not-found)
            (:some raw-buf) (Result :ok $ utf8-decode raw-buf)
```

对于 Spin SQLite 与 PostgreSQL，始终使用参数化绑定（`Value` 变体列表）传递用户输入，不拼接 SQL 字符串；PostgreSQL 连接串通过 `wk3s` `Secret`（推荐 `envFile: ../secrets.local.env`）注入环境变量（如 `PG_ADDR`），由应用在组件内部读取并传入 `pg/open`。

### 1.3 `wk3s`（macOS）与 SpinKube（Linux `k3s`）双端配置

- **PostgreSQL / 外部 Redis**：
  - 在 `wk3s` 的 `Deployment` 中配置 `secretRef` 注入连接地址，并在 `spec.allowedOutboundHosts` 中显式放行目标数据库地址（如 `["postgres://127.0.0.1:5432"]`）。
  - 在 Linux `k3s` 上执行 `wk3s export-k8s`，将生产数据库凭据注入同名 Kubernetes `Secret` 即可运行同一份 `.wasm`。
- **Spin 托管 `sqlite_databases` / `key_value_stores`**：
  - 本地开发若需启用 Spin 内置 `default` SQLite / KV store，可在项目根目录保留 `spin.toml`（声明 `key_value_stores = ["default"]` 或 `sqlite_databases = ["default"]`）；部署到 SpinKube 时通过 `SpinApp` 的 `spec.runtimeConfig` 绑定生产级 Redis / SQLite 后端。

---

## 2. 接入可移植零导入 WIT 插件组件（`:wasi-components`）

当业务需要复用 Rust、C 或 Zig 生态的高性能算法库（如 CommonMark/GFM 渲染、Ed25519 验签、全文分词或图像元数据解析）时，将其编译为**零宿主导入（pure）的 WebAssembly Component**，可通过 `deps.cirru` 的 `:wasi-components` 获得可验证的供应链锁定与双端透明执行。

### 2.1 编译 Rust / C / Zig 纯计算插件并生成绑定

以 Rust 组件为例，编译出标准 WebAssembly Component（魔数头为 `\0asm\x0d\0\x01\0`，而非裸 core module）并计算 SHA-256：

```bash
# 1. 构建零宿主导入的 Rust WIT 组件并拷贝到项目 components/ 目录
cargo component build --release
cp target/wasm32-wasip1/release/markdown_render.wasm components/markdown-render.wasm
shasum -a 256 components/markdown-render.wasm

# 2. 从插件 WIT 生成强类型 Calcit 绑定
calcit-bindgen import-wit wit/markdown.wit \
  --interface app:markdown/render@0.1.0 \
  --ns app.plugin.markdown \
  --out generated/markdown
```

### 2.2 在 `deps.cirru` 中声明 `:wasi-components` 与 `:sha256` 锁

在项目 `deps.cirru` 中使用相对于项目根目录的安全相对路径声明组件、WIT 文件、64 位十六进制 `:sha256` 摘要与 `:capabilities` 标签集合：

```cirru
{}
  :calcit-version |0.80.5
  :dependencies $ {}
  :wasi-components $ {}
    |app:markdown/render@0.1.0 $ {}
      :component |components/markdown-render.wasm
      :wit |wit/markdown.wit
      :sha256 |e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855
      :capabilities $ #{} :pure
```

执行 `caps verify` 校验组件完整性：

```bash
caps verify
```

`caps verify` 会严格校验：
- 接口标识符符合 `<ns>:<pkg>/<iface>[@<semver>]` 规范，且依赖图中不存在同一接口的冲突提供方；
- `:component` 与 `:wit` 均为非空相对路径（拒绝绝对路径与 `..` 父目录越界）；
- `.wasm` 文件具备合法的 WebAssembly Component 二进制头（明确拒绝裸 core `.wasm` 模块），且字节内容与 `:sha256` 完全一致。

### 2.3 Native `calcit test` 零配置测试与 `calcit wasi` 静态组合

同一份调用 `app.plugin.markdown/render-html` 的 Calcit 代码在本地单元测试与生产集群构建中无需任何条件分支：

1. **本地 `calcit test` 零配置执行（动态加载 `calcit_wasmtime`）**：
   - `calcit` 主二进制保持零 `wasmtime` 编译期依赖。
   - 运行 `calcit calcit.cirru test` 时，解释器自动扫描当前项目与已安装模块 `deps.cirru` 中的 `:wasi-components`（执行 `:sha256` 一次性校验），并按 `CALCIT_WASM_HOST_DYLIB` -> `<project>/dylibs/` -> `~/.config/calcit/modules/calcit_wasmtime/dylibs/` -> `~/.local/lib/` 自动发现并加载 `libcalcit_wasmtime`，直接在单元测试中实例化并调用真实 `.wasm` 插件。
2. **生产 WASI 构建（`wasm-compose` 静态合入单一 `.wasm`）**：
   ```bash
   calcit calcit.cirru wasi --world http -o ./build/app.wasm
   ```
   编译器自动将 `:wasi-components` 静态链接进 `./build/app.wasm`。生成的产物是一个**零外部组件依赖的单一 `.wasm` 文件**，在 macOS `wk3s`（`spin` / `wasmtime`）与 Linux `k3s`（SpinKube OCI 镜像）上无需挂载任何插件目录即可直接运行。

---

## 3. 本地 `unionid` `StatefulSet` + `unionid.calcit`（生产 `:wasi` vs 单测 `:mock`）

对于需要强类型 Schema 迁移、64 位整数（`i64`）无损精度与单文件 `.redb` 快速快照的应用，推荐在 `wk3s` 中搭配 `StatefulSet (runtime: unionid)` 与纯 Static-Core 客户端 [`calcit-lang/unionid.calcit`](https://github.com/calcit-lang/unionid.calcit)。

### 3.1 使用 `UnidBackend` 隔离生产 `:wasi` 与单测 `:mock`

在应用仓储层定义闭合名义枚举 `UnidBackend`：生产环境走 `unionid.wasi/execute`（底层通过 `calcit:http/upstream@0.1.0` 访问 `wk3s` 注入的 `CALCIT_HTTP_UPSTREAMS`），单元测试直接注入内存 `:mock` 函数，使定义级 `:tests` 在 `native,js,wasm` 三后端零外部进程极速回放：

```cirru
ns app.repo.notes $ :require
  unionid.wire :refer $ unid-int-str unid-text row-int-str row-text
  unionid.protocol :refer $ UnidRequest UnidResponse UnidError query-request with-param decode-response
  unionid.wasi :refer $ UnidClientConfig default-client-config with-bearer-token execute

defstruct NoteItem (:id String) (:title String)

defenum UnidBackend
  :wasi UnidClientConfig
  :mock $ Fn UnidRequest -> (Result UnidResponse UnidError)

defn run-unid-query (backend req)
  match backend
    (:wasi cfg) (execute cfg req)
    (:mock handler) (handler req)

defn find-note-by-id (backend note-id)
  let
      req $ -> (query-request |get-note "|from notes\nfilter id == $id\nselect {id, title}")
        with-param |id (unid-int-str note-id)
    match (run-unid-query backend req)
      (:err err) (Result :err (:code err))
      (:ok resp)
        match (.first (:rows resp))
          (:none) (Result :err |not_found)
          (:some row)
            match (row-text row |title)
              (:err e) (Result :err e)
              (:ok title) (Result :ok $ NoteItem :id note-id :title title)
```

- **WASI HTTP 生产入口**：从环境变量读取 `UNIONID_AUTH_TOKEN`，构造 `UnidBackend :wasi (with-bearer-token (default-client-config) token)` 传入 `find-note-by-id`。
- **定义级 `:tests` 单元测试**：使用 `decode-response` 构造确定性 JSON 响应并通过 `UnidBackend :mock (fn (req) ...)` 验证查询参数编码、超过 53-bit 安全整数的 `i64` ID 解码与 `:not_found` 错误分支，无需启动 `unionid` 进程。

### 3.2 `wk3s` `StatefulSet` 声明、按需启停与控制台一键快照备份

在 `wk3s` YAML 清单中将 `StatefulSet` 与 `Deployment.spec.upstreams` 配对声明：

```yaml
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: notes-db
  namespace: notes-app
spec:
  runtime: unionid
  replicas: 1
  envFrom:
    - secretRef:
        name: notes-secrets
  unionid:
    dbPath: ../data/notes.redb
    migrationsDir: ../db/migrations
    queriesDir: ../db/queries
    authTokenEnv: UNIONID_AUTH_TOKEN
---
apiVersion: v1
kind: Service
metadata:
  name: notes-db
  namespace: notes-app
spec:
  workload: notes-db
  port: 7879
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: notes-web
  namespace: notes-app
spec:
  runtime: spin
  replicas: 1
  workingDir: ..
  wasm: ../build/notes-web.wasm
  envFrom:
    - secretRef:
        name: notes-secrets
  # wk3s 自动注入 CALCIT_HTTP_UPSTREAMS="unionid=http://127.0.0.1:<分配端口>" 并写入 Spin 外呼白名单
  upstreams:
    - name: unionid
      service: notes-db
  readinessProbe:
    httpGet:
      path: /health
```

日常开发与生产导出闭环：

1. **自动迁移与迁移前保护**：`wk3s` 启动 `notes-db` 前若检测到已有 `.redb` 文件且配置了 `migrationsDir`，会自动在 `<dbParent>/backups/` 生成 `pre-migrate` 备份（保留最近 5 份），再执行 `unionid migration apply` 与 `/v1/health` 鉴权探活。
2. **Web 控制台一键快照与备份历史**：在 `http://console.wasi.localhost:8080` 选中包含 `unionid` 的命名空间或 `StatefulSet`，右侧详情栏会显示 **数据库快照备份 (Unionid Redb)** 卡片，点击 **立即创建快照备份**（或执行 CLI `wk3s backup -n notes-app`）即可立即生成带时间戳的 `.redb` 快照并查看历史备份大小与时间。
3. **Linux `k3s` 无缝导出**：执行 `wk3s export-k8s -n notes-app --image-prefix ghcr.io/example/apps -o k3s-prod.yaml`，`notes-db` 会自动转换为带 `PersistentVolumeClaim` 与 `unionid-migrate` `initContainer` 的标准 Kubernetes `StatefulSet`，同时 `notes-web` 的 `CALCIT_HTTP_UPSTREAMS` 自动切换为集群内 DNS `http://notes-db.notes-app.svc.cluster.local:7879`。

---

## 限制

- `:wasi-components` 静态组合路径面向零宿主资源导入的纯计算 WebAssembly Component，需要网络或文件系统权限的外部服务应通过 `upstreams` HTTP 边界或宿主 WIT 接口接入。
- Native `calcit test` 直接执行 `defwasm-import` 插件需本机存在可选的 `libcalcit_wasmtime` 动态宿主库，未安装该库时调用组件导入会返回 `E_WASM_IMPORT_UNBOUND`。
- `unionid` `.redb` 文件在进程运行期间持有独占文件锁，外部离线工具直接读写 `.redb` 前需先在控制台或通过 `wk3s scale` 将对应 `StatefulSet` 设为 `replicas: 0`。
