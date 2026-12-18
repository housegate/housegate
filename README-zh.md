# House Gate

一个轻量级的 ClickHouse native TCP 协议代理。它透明地坐落在客户端和 ClickHouse 之间，提供 **查询审计**、**JWS 鉴权**、**SQL 重写**、**动态 upstream 路由** 以及 **Prometheus 监控** 能力。

---

## 目录

- [前置依赖](#前置依赖)
- [快速开始](#快速开始)
- [构建](#构建)
- [用户指南（agent 用户）](docs/user-guide.md)
- **Part 1 — 配置**
  - [配置文件](#配置文件)
  - [完整参数参考](#完整参数参考)
- **Part 2 — 运行 House Gate**
  - [1. Standalone 模式](#1-standalone-模式)
    - [1.1 Relay 模式](#11-relay-模式)
    - [1.2 Agent 模式](#12-agent-模式)
    - [1.3 Router-Only Server（路由型 Server）](#13-router-only-server路由型-server)
  - [2. Library 模式](#2-library-模式)
  - [3. 自己的发行版](#3-自己的发行版)
- **Part 3 — 多 Proxy 路由原理**
  - [拓扑总览](#拓扑总览)
  - [Server 的双监听端口（external / internal）](#server-的双监听端口external--internal)
  - [forward-decision 插件](#forward-decision-插件)
  - [Agent 自动发现 upstream](#agent-自动发现-upstream)
  - [跨分片 `remote()` 信封](#跨分片-remote-信封)

---

## 前置依赖

| 依赖 | 版本 | 备注 |
|-----|------|------|
| Bazel | 9.1.0 | 必须 — 基于 Bzlmod 的构建系统 |
| Docker | 20.10+ | 可选，用于容器化部署 |

> **只走 Bazel。** 不要用 `go build` / `go test` / `go install`。vendored 的 protobuf 依赖一个由 Bazel 固定的运行时版本；普通 Go 工具链解析到的 `google.golang.org/protobuf` 不一致，进程一启动就会在 `init()` panic。

## 快速开始

```bash
# 构建
bazel build //cmd:housegate

# 运行（最简场景用环境变量即可，不需要配置文件）
HOUSEGATE_LISTEN=":9001" HOUSEGATE_UPSTREAM="localhost:9000" \
  bazel-bin/cmd/housegate_/housegate
```

如果需要单 upstream 之外的功能（鉴权、SQL 重写、分片路由、agent 模式等），用配置文件 — 见 [Part 1 — 配置](#配置文件)。

## 构建

```bash
bazel build //cmd:housegate                                    # 二进制
bazel test //...                                               # 全量测试
bazel test //pkg/proxy:proxy_test --test_filter='Validate'     # 过滤
make build / make test                                         # 委派给 Bazel
bazel mod tidy && bazel run //:gazelle                         # 修改 .proto / go.mod 后
```

构建产物：`bazel-bin/cmd/housegate_/housegate`，或 `bazel run //cmd:housegate -- -config config.json`。

> **为什么 `go build` 不行：** vendored 的 gRPC/protobuf 代码假设了某个特定的 `google.golang.org/protobuf` 运行时。Bazel 把版本固定住；`go build` 会从 `go.mod` 解析到不同版本，`protos/rewriter.pb.go` 的 `init()` 会以版本不一致 panic。

---

# Part 1 — 配置

## 配置文件

JSON 或 YAML，按扩展名选择（`.yaml` / `.yml` → YAML；其它 → JSON）。加载顺序：

1. CLI flag `-config /path/to/config.{json,yaml}`
2. 环境变量 `HOUSEGATE_CONFIG`
3. 当前工作目录下的 `config.json`（自动检测）
4. 内置默认值 + `HOUSEGATE_*` 环境变量覆写

文件可以是 **age 加密** 的 — proxy 在内存中解密（Linux 上落在 `memfd`，不写盘）。二进制内置 `secret-keygen` / `secret-encrypt` / `secret-decrypt` / `secret-edit` 子命令。详见 [docs/secrets.md](docs/secrets.md)。

```bash
# 生成 identity，加密配置，用密文启动
bazel-bin/cmd/housegate_/housegate secret-keygen > ~/.housegate.age
HOUSEGATE_AGE_IDENTITY_FILE=~/.housegate.age \
  bazel-bin/cmd/housegate_/housegate secret-encrypt config.json config.json.age
HOUSEGATE_AGE_IDENTITY_FILE=~/.housegate.age \
  bazel-bin/cmd/housegate_/housegate -config config.json.age
```

> **配置项分层。** 每个 plugin 拥有自己的 section：`auth`、`rewriter`、`agent`、`usage`、`concurrency_limit`、`state`、`logging`、`network_state`。旧的扁平 key（`auth_enabled`、`log_queries`、`agent_mode`、`network_state_redis`，以及 `dbrewriter` block 等）已不再被识别。

> **Duration 格式：** 所有 `duration` 字段接受人类可读字符串（`"5s"`、`"1m"`、`"24h"`）或裸纳秒整数。小于 1s 的值会触发 warning — 运维经常把秒和纳秒搞混。

## 完整参数参考

### 顶层 — 网络与生命周期

| Key | 类型 | 必填 | 默认值 | 说明 |
|-----|------|------|--------|------|
| `listen` | string | 是 | `:9001` | native ClickHouse 协议的 TCP 监听地址（**external 端口** — agent 和本地 CH 的 `remote()` 回环都打在这里） |
| `internal_listen` | string | 否 | `` (空) | 可选的第二个 TCP 监听端口，仅供其他 housegate 节点拨入。打在这里的 session 会被标记 `IsInternalPort=true`，且必须用合法的 `__peer__` 信封登录（普通 hello 直接拒绝）；登录校验通过后 auth 和 rewrite 才会跳过。`__route__` 信封直接拒绝。请通过防火墙 / SG 把它绑定到 peer-only 子网。详见 [Part 3](#part-3--多-proxy-路由原理)。|
| `upstream` | string | 否 | `` (空) | 单 upstream 地址。设置 `shard` 时被忽略。空 + 没有 `shard` + 不是 agent ⇒ router-only server（每个 session 都通过 NetworkState 转发到 peer — 见 [§1.3](#13-router-only-server路由型-server)）。 |
| `metrics_listen` | string | 否 | `:9091` | Prometheus metrics HTTP 地址。提供 `/metrics`（代理自身的计数器与 [`observability`](#observability) collector 采集的指标合并在同一次 scrape 中），并在启用时挂载带鉴权的 `/debug/pprof`。 |
| `dial_timeout` | duration | 否 | `5s` | 连 upstream 的 dial 超时 |
| `idle_timeout` | duration | 否 | `5m` | 没有查询在执行、且收发都已静默这么久的客户端连接会被关闭（执行中的查询不算空闲）。每个连接另有 `dial_timeout` + 30s 用于完成 hello 和 addendum |
| `max_connection_lifetime` | duration | 否 | `24h` | 单个客户端连接的硬性生命周期上限，到点即关闭，执行中的查询也不例外 |
| `shutdown_timeout` | duration | 否 | `30s` | SIGINT/SIGTERM 时的 graceful drain 时间预算 |
| `stats_interval` | duration | 否 | `10s` | 周期性包统计日志间隔 |
| `streaming_buf_size` | int | 否 | `131072` | 流式协议解析器 bufio 大小（字节） |
| `validate_checksum` | bool | 否 | `false` | 校验压缩 Data 块的 CityHash128 校验和 |
| `log_level` | string | 否 | `info` | housegate 自身日志的默认 level。接受 `debug`/`info`/`warn`/`error`/`fatal`（大小写不敏感）以及 slog 的偏移语法（`DEBUG+1`）。CLI 覆盖：`-log-level`；环境变量：`HOUSEGATE_LOG_LEVEL`。 |
| `log_file` | string | 否 | `` (stderr) | 将 housegate 自身日志重定向到该文件（`O_APPEND \| O_CREATE`，关闭 ANSI 颜色）。轮转交给外部工具（`logrotate`）。环境变量：`HOUSEGATE_LOG_FILE`，优先于此配置项。 |

### 顶层 — 跨切面凭证

| Key | 类型 | 必填 | 默认值 | 说明 |
|-----|------|------|--------|------|
| `relay_private_key_hex` | string | 否 | `` | 用于签 proxy-to-proxy（`__route__`）JWS token 的以太坊私钥。接收端须显式信任签名者。RPC 节点发现不会授予 peer 权限。 |
| `ckh_manager_config_path` | string | 是（relay） | `` | 旧版 ClickHouseManager 配置路径；SQL rewriter 解析 table mapping 时需要 |
| `credential_replace_enabled` | bool | 否 | `true` | 转发到 upstream 前用运维管理的凭证替换客户端 ClickHouse 凭证 |
| `redis_default_addr` | string | 否 | `` | 当某个特性 section 自己的 `redis_addr` 留空时使用的 Redis 兜底地址 |

### `auth` — JWS / 以太坊签名

| Key | 类型 | 必填 | 默认值 | 说明 |
|-----|------|------|--------|------|
| `auth.enabled` | bool | 否 | `false` | 对每条 query 启用 JWS 校验 |
| `auth.allowed_addresses` | []string | 否 | `[]` | 允许查询的小写 `0x…` 签名地址。空 = 任意通过签名校验的签名者都可以查询。使用 RPC 拓扑时拒绝全部特权 peer 登录。客户端白名单不能授予 peer 权限。请向托管节点直接发送带有用户签名的查询。 |
| `auth.max_token_age` | duration | 否 | `1m` | JWS `iat` claim 的最大年龄 |
| `auth.allow_no_auth` | bool | 否 | `false` | 放行未签名的 query（用于灰度切换） |
| `auth.writer_predicate` | string | 否 | `contract` | INSERT/CREATE/DROP 及其他 Write 位语句如何鉴权：`contract` 使用宿主的 `isDatabaseWriter`（没有 address(0) 的 Write 通配；indexer signer 算 writer）；`bitmap` 检查账户自己存储的 bitmap；两种模式下 address(0) 的授权都只贡献它所隐含的 Read（housegate/housegate#346）。对不支持 `WriterAccess` 的 registry，启动时会拒绝 `contract`。 |

`auth.writer_predicate: contract` 需要 registry 能回答合约的 `isDatabaseWriter`：嵌入宿主的链状态 registry，或内存（YAML）network state。RPC network-state source（`network_state.source` 为 `http(s)://` URL）不实现它，因此 server 模式下 `auth.enabled: true` 且使用 RPC source 的配置，在默认值下会拒绝启动，并在错误里点名这个 key。此时请设置 `auth.writer_predicate: bitmap`，沿用存储 bitmap 检查（含 address(0) 并集）。

### `rewriter` — SQL Rewriter（gRPC 服务或进程内引擎）

rewriter 是物理/逻辑数据库映射的唯一权威。连接上的每条 SQL 都会过它一遍。后端由 `rewriter.engine` 选择：`grpc`（默认）调用外部 `sql-rewriter` 服务；`native` 通过 FFI 在进程内运行 rewriter-go 引擎。要点：

- **每条语句调一次引擎。** 每条语句只发给后端一次，附带一个由 network state 构造的 `RewriteTableDynamicArgs`（鉴权过滤后的 `database_map`、`known_physical_databases`，以及绑定到其它 indexer 的 logical 对应的 `remote_upstreams`）；由后端解析表名并对语句分类。开启 storage integrity 且读模式为 `unsafe_latest` 时，会再调第二次，带上已 promote 的 part 排除列表。
- **权限敏感的 `database_map`。** 只包含连接 account 拥有读/写/admin 权限的数据库；不可访问的数据库下的表不可寻址。
- **每次拒绝都 fail-closed。** rewriter 的任何非 `Success` 应答（包括 `UnsupportedStatement`），以及 rewriter 收到语句之后发生的任何失败，都会以 Exception 返回给客户端，不向 upstream 转发任何内容；是否开启 storage integrity 都一样。启动时无法构建 rewriter，或请求无法送达 rewriter，同样分别是启动失败 / 返回 Exception，除非在关闭 storage integrity 的前提下设置了 `rewriter.fail_open_on_unavailable: true`：此时启动会在没有 rewrite 插件的情况下继续，或把该 query 的原始 SQL 转发出去，并打 warn 日志。Router-only server（没有 `shard`、没有 `upstream`、也没有宿主注入的 cluster）从不构建 rewriter，不受影响。开启 storage integrity 时，启动要求后端支持 contract V2（native 需 rewriter-go v0.22.0+，gRPC 需 rewriter-grpc v0.19.0+）。详见 [docs/rewriter-fail-closed.md](docs/rewriter-fail-closed.md)。
- **错误反向映射。** 当 upstream 返回的 `Exception` 引用了被重写的库表名时，同一个每连接 Rewriter 通过 `RewriteErrorMessage` 把消息映射回客户端实际使用的名字。
- **wire-level `hello.Database` 重写。** `OnHello` 把 `hello.Database` 替换成 `rewriter.physical_database`；用户输入值保留在 `SessionState.LogicalDatabase`。如果 hello 中的数据库本身就等于 `rewriter.physical_database`（Sentio indexer driver 经由其 sidecar 就是这样连接的），它不算 logical database：该 session 没有 logical 上下文，因此语句必须用限定的 logical 名（`db1.t`）指明表，未限定的表名会被拒绝。详见 [docs/table-reference-hardening.md](docs/table-reference-hardening.md)。

| Key | 类型 | 必填 | 默认值 | 说明 |
|-----|------|------|--------|------|
| `rewriter.service_addr` | string | 否 | `localhost:50051` | `sql-rewriter` gRPC 地址 |
| `rewriter.engine` | string | 否 | `grpc` | `grpc` — 外部 sql-rewriter 服务（默认）；`native` — 进程内 rewriter-go 引擎（忽略 `service_addr`）；`auto` — 启动时若 gRPC 服务在 `rewriter.auto.grpc_wait` 内可达则用它，否则用固定版本的 native 引擎；进程生命周期内不再切换（见 [docs/rewriter-fail-closed.md](docs/rewriter-fail-closed.md#engine-auto)） |
| `rewriter.auto.grpc_wait` | duration | 否 | `30s` | `engine: auto` 回落到 native 引擎前等待 gRPC 服务的时长 |
| `rewriter.native_library_path` | string | 否 | `` | `libpolyglot_sql_ffi.{so,dylib}` 的路径（仅 native 引擎；为空时依次取 `POLYGLOT_SQL_FFI_PATH` 环境变量、系统路径） |
| `rewriter.native_library_release` | string | 否 | `` | 自动下载 FFI 库所用的 rewriter-go release tag（仅 native；缓存在用户 cache 目录下；`native_library_path` 优先；镜像可通过 `rewriter.native_library_release_base_url` 覆盖） |
| `rewriter.native_library_sha256` | string | 否 | `` | 可选，对下载库的 sha256 固定（64 位 hex）；不设置时，若 release 带有 `SHA256SUMS` 资产则按它校验 |
| `rewriter.timeout` | duration | 否 | `5s` | 单次 gRPC 超时 |
| `rewriter.physical_database` | string | 否 | `` | 本部署中承载所有 logical database 的那个唯一物理 ClickHouse 数据库。空 = 同时关闭 `database_map` 和 `hello.Database` 替换 |
| `rewriter.delimiter` | string | 否 | `_` | `<logical>` 与 `<original_table>` 之间的分隔符 |
| `rewriter.fail_open_on_unavailable` | bool | 否 | `false` | 启动时无法构建 rewriter，或某条 query 的请求无法送达 rewriter 时，不拒绝，而是在没有 rewriter 的情况下运行 / 转发原始 SQL，并打 warn 日志。对引擎的拒绝、以及引擎收到语句之后的失败一律不生效；与 `storage_integrity.enabled` 同时设置会被判为非法配置 |

### `storage_integrity` — 受保护表的读写策略

完整参数、动态表状态与读模式见英文版 [README.md](README.md#storage_integrity--protected-table-read-policy)。这里只列出 SI 表写入权限的要点。

**谁可以写。** 签名 ingress 接受目标数据库的所有 writer：indexer signer，或在该库上持有 Owner 或 Write 的账户（只有 Admin、以及 address(0) 的授权都不算）。`storage_integrity.ingress.denied_addresses`（小写地址；改动需重启）会拒绝列表中的 signer 或解析出的 owner；`allowed_addresses` 可选，设置后仍然限制 signer。拒绝使用 497 错误码（`ACCESS_DENIED`）：`storage_integrity: signer 0x… is not permitted to write storage-integrity tables`、`storage_integrity: owner 0x… is not permitted to write storage-integrity tables`、`storage_integrity: 0x… is not an operator of 0x…`、`storage_integrity: 0x… is not a writer of database <db>`。如果拒绝明确没有消耗该语句的 `client_seq`，错误消息以 ` [client_seq unspent]` 结尾，agent 随后会复用这个 seq。peer-trusted 的读取如果指向受治理表的普通物理表，会被拒绝，错误码 392：`storage_integrity: table <db>.<t> is governed by storage integrity and must be read through its host indexer; connect with --database <db> or USE <db>`。

**按账户的写入配额。** `storage_integrity.ingress.account_quota` 用两个 token bucket 限制单个账户经本 ingress 的签名写入，按 principal（校验过的 owner，否则 signer）计：语句数（`statements_per_second`、`statement_burst`，默认 20 和 200）和 payload 字节数（`bytes_per_second`、`byte_burst`，默认 8 MiB 和 256 MiB，`byte_burst` 不得小于 `max_payload_bytes`）。只有字节桶没有欠账时才接纳语句；接纳时扣一个语句 token，并从字节桶预留 `max_payload_bytes`，输入结束时按实际 payload 长度结算，语句提前结束则退回预留。所以同一账户的并发会话不能凭同一份余额全部通过：一个账户同时提交的量不超过 `byte_burst + max_payload_bytes`，同时在接收输入的语句约不超过 `byte_burst / max_payload_bytes + 1` 条。`mode` 为 `off`（默认）、`dry_run`（全部放行，只在 `storage_integrity_ingress_account_quota_total{decision="would_refuse"}` 计数）或 `enforce`（在读 payload 之前以 201 `QUOTA_EXCEEDED` 拒绝：`storage_integrity: account 0x… exceeded its write quota (statements|bytes); retry in <n>s (retryable)`，会话保留，`client_seq` 不消耗）。计数只在本 ingress 内存里，重启清零，indexer 之间不共享。上线时先用 `dry_run`，指标确认预算合适后再切 `enforce`。

**全网写入预算。** Arbiter 还可以在共识层执行一份任何 ingress 都绕不过去的预算：每个 signer 一个漏桶，全网再一个，按 Arbiter table-registry cursor 的 L2 块回补（Arbiter 的 `account_budget` 参数）。超出任一个桶的语句在输入暂存之后被 Arbiter 以 `ACCOUNT_BUDGET_EXCEEDED` 拒绝；ingress 清掉已准备的 part，以 201 `QUOTA_EXCEEDED` 回复 `storage_integrity: account 0x… exceeded its network write budget (statements|bytes); retry in <n>s (retryable)`，全网总量耗尽时回复 `storage_integrity: the network write budget is exhausted (statements|bytes); retry in <n>s (retryable)`。会话保留（relay 只认这两种格式），`client_seq` 不消耗。Arbiter 按 L2 块计数，所以重试提示是固定值：`storage_integrity.ingress.account_budget_retry_after`（默认 `60s`）。拒绝数见 `storage_integrity_account_budget_refusals_total{scope="account|total",dimension}`。Arbiter 开启 enforce 之前，所有 indexer 都要先换上这个版本：旧版 ingress 会把这个错误码当作结果未知处理。

```yaml
storage_integrity:
  ingress:
    enabled: true
    network_id: devnet2-si
    allowed_addresses: []          # 可选；为空则接受所有数据库 writer
    denied_addresses: []           # 在 SI 通道上被拒绝的小写 signer/owner 地址
    account_quota:
      mode: off                    # off | dry_run | enforce
```

### `agent` — Agent 模式设置

| Key | 类型 | 必填 | 默认值 | 说明 |
|-----|------|------|--------|------|
| `agent.mode` | bool | 否 | `false` | 启用 agent 模式 |
| `agent.upstream` | string | 条件必填 | `` | 固定的 server-side proxy 地址（如 `10.0.0.8:9001`）。**该字段** 与顶层 `network_state.source` **二者必填其一**。留空时 agent 会基于 NetworkState 在每个 session 自动选一个 server-mode peer（详见 [§Agent 自动发现 upstream](#agent-自动发现-upstream)）。 |
| `agent.upstream_tls` | bool | 否 | `false` | 用 TLS 连接固定的 `agent.upstream`，按 upstream 的主机名校验证书（设置了 `network_state.tls_ca_file` 时用它，否则用系统根证书）。只能和固定 upstream 一起用；自动发现的 upstream 看 `network_state.endpoint_tls`。环境变量：`HOUSEGATE_AGENT_UPSTREAM_TLS=true`。 |
| `agent.private_key_hex` | string | 是（agent） | `` | agent 的以太坊私钥，用于 JWS 签名。优先用 `HOUSEGATE_AGENT_KEY` 环境变量或 age 加密配置文件，不要明文写在配置里。 |

### `usage` — 计费 / 用量上报

| Key | 类型 | 必填 | 默认值 | 说明 |
|-----|------|------|--------|------|
| `usage.enabled` | bool | 否 | `false` | 启用对 `sentio-node` 的余额检查 + 用量上报 |
| `usage.sentio_node_addr` | string | 启用时 | `` | sentio-node 服务的 gRPC 地址 |
| `usage.redis_addr` | string | 启用时 | `` → `redis_default_addr` | query-check 缓存使用的 Redis |

### `concurrency_limit` — 用户级并发

| Key | 类型 | 必填 | 默认值 | 说明 |
|-----|------|------|--------|------|
| `concurrency_limit.enabled` | bool | 否 | `false` | 启用每用户的并发执行上限 |
| `concurrency_limit.per_user` | int | 否 | `0` | 每个识别身份的最大并发 query 数。`0` = 跟踪但不强制 |
| `concurrency_limit.timeout` | duration | 否 | `60s` | 残留 permit 的回收窗口 |
| `concurrency_limit.fail_open` | bool | 否 | `true` | Redis 故障时：`true` 放行并打 warn 日志，`false` 拒绝 |
| `concurrency_limit.redis_addr` | string | 启用时 | `` → `redis_default_addr` | 限流器有序集合所用的 Redis |

### `state` — Session 跟踪器（仅 OnHello）

rewriter 化迁移之后，state plugin 仅剩 OnHello 一件事：把 `ClientHello.Database` 拷贝到 `SessionState.LogicalDatabase`，让随后在 OnQuery 阶段跑的 rewriter 能读到。这个 section 当前没有运维可调字段。

### `logging`

| Key | 类型 | 必填 | 默认值 | 说明 |
|-----|------|------|--------|------|
| `logging.queries` | bool | 否 | `true` | 记录 SQL query 内容 |
| `logging.data` | bool | 否 | `false` | 记录 Data 包内容（仅调试） |
| `logging.max_query_bytes` | int | 否 | `300` | 日志中 query 的截断长度（字节） |
| `logging.max_data_bytes` | int | 否 | `200` | 日志中 Data 包的截断长度（字节） |

### `observability`

仅 Server 模式。新增一个后台 **metrics Collector**，周期性轮询下游 ClickHouse、主机以及 Go runtime，并可选地暴露一个带鉴权的 **pprof** 端点。两者都挂在 `metrics_listen` 上：`/metrics` 把代理自身的计数器与采集到的指标合并到同一次 scrape 中，`/debug/pprof` 仅在启用时挂载。Agent 模式不运行 collector。

Collector 访问 ClickHouse 的凭证来自 `ckh_manager_config_path`，没有独立的 collector 凭证字段。Collector 是 **fail-open** 的：单次轮询失败只打 warn 日志并保留上一份快照，绝不会阻塞 query 或让代理崩溃。

| Key | 类型 | 必填 | 默认值 | 说明 |
|-----|------|------|--------|------|
| `observability.collector.enabled` | bool | 否 | `true` | 是否运行后台 metrics collector。环境变量：`HOUSEGATE_COLLECTOR_ENABLED`（设为 `false` 关闭）。 |
| `observability.collector.interval` | duration | 否 | `15s` | ClickHouse / 主机 / runtime 各数据源的轮询周期。collector 启用时必须 `> 0`。 |
| `observability.collector.poll_timeout` | duration | 否 | `5s` | 单次 ClickHouse 轮询的超时。collector 启用时必须 `> 0`。 |
| `observability.collector.ch_addr` | string | 否 | ``（分片副本 / upstream） | ClickHouse 轮询目标的高级覆盖项；通常自动推导，留空即可。环境变量：`HOUSEGATE_COLLECTOR_CH_ADDR`。 |
| `observability.pprof.enabled` | bool | 否 | `false` | 是否在 `metrics_listen` 上挂载 `/debug/pprof`。环境变量：`HOUSEGATE_PPROF_ENABLED`（设为 `true` 开启）。 |
| `observability.pprof.token` | string | pprof 启用时必填 | `` | 守护 `/debug/pprof` 的 bearer token（常量时间比较）。只要启用 pprof 就 **必填**——请放在 age 加密配置里，切勿明文。环境变量：`HOUSEGATE_PPROF_TOKEN`。 |

```yaml
observability:
  collector: { enabled: true,  interval: "15s", poll_timeout: "5s" }
  pprof:     { enabled: false, token: "" }   # 启用时 token 必填
```

**暴露的指标**（统一前缀 `clickhouse_proxy_`，从 `metrics_listen` 抓取）：

- **ClickHouse**（label `replica`）：`ch_up`、`ch_query_total`、`ch_insert_total`、`ch_memory_tracking_bytes`、`ch_parts_active`、`ch_replication_queue`、`ch_os_cpu_seconds`。
- **主机**：`host_cpu_percent`、`host_mem_available_bytes`、`host_mem_total_bytes`、`host_disk_read_bytes_total{device}`、`host_disk_write_bytes_total{device}`、`host_net_rx_bytes_total`、`host_net_tx_bytes_total`。
- **Go runtime**：`runtime_goroutines`、`runtime_heap_alloc_bytes`、`runtime_gc_pause_seconds`。
- **Collector 健康度**：`collector_up`、`collector_last_success_timestamp_seconds{source}`。

`/debug/pprof`（启用后）需要 `Authorization: Bearer <token>` 头：

```bash
curl -s -H "Authorization: Bearer $HOUSEGATE_PPROF_TOKEN" \
  http://<host>:9091/debug/pprof/heap -o heap.pprof
go tool pprof heap.pprof
```

完整示例见 [configs/local.server.yaml](configs/local.server.yaml)。

### `network_state`

`network_state.source` 是多态字段，按写法自动识别：

- 以 `.yaml` / `.yml` 结尾 → 启动时作为静态 fixture 加载到 `InMemoryNetworkState`。schema 见 [pkg/network/yaml.go](pkg/network/yaml.go)；示例在 [configs/local.network_state.yaml](configs/local.network_state.yaml)。
- 以 `http://` 或 `https://` 开头 → 提供 network state 的存储节点的 JSON-RPC 端点。
- 其它 → 视为给 statemirror 消费者用的 Redis 地址。空时回落到 `redis_default_addr`。独立二进制启动时会拒绝这种写法：只有嵌入 House Gate 并自行提供 network state 的程序才能用。

```yaml
network_state: { source: "configs/local.network_state.yaml" }   # YAML 模式
network_state: { source: "http://node:10003" }                  # RPC 模式
network_state: { source: "redis.internal:6379" }                # Redis 模式（仅嵌入方）
```

环境变量回落：`HOUSEGATE_NETWORK_STATE_SOURCE`（现代）和 `HOUSEGATE_NETWORK_STATE_REDIS`（旧字段，仅 Redis）。

**Endpoint TLS。** `network_state.endpoint_tls` 表示各 indexer 公布的端点（indexer url 加 housegate 端口、加 storage RPC 端口）是否走 TLS。它是网络的属性，与 source 自己的 scheme 无关：

| `endpoint_tls` | 拨公布的 housegate 地址 | 公布的 storage RPC 端点 |
|---|---|---|
| 不设（默认） | 明文 | 沿用 `network_state.source` 的 scheme（引入该设置之前的行为） |
| `true` | TLS 客户端，按公布的主机名校验证书并作为 SNI 发送 | `https://` |
| `false` | 明文 | `http://` |

"拨公布的 housegate 地址"包括 agent 选 upstream 和副本读 failover，以及 server 的 forward pivot、route target 和 router-only 选点。本地 ClickHouse upstream 或 shard 从不走 TLS。`network_state.tls_ca_file` 用一个 PEM bundle 取代系统根证书，作用于所有 TLS 拨号和 https storage RPC 调用。证书校验不能关闭。环境变量：`HOUSEGATE_NETWORK_STATE_ENDPOINT_TLS`（`true`/`false`）、`HOUSEGATE_NETWORK_STATE_TLS_CA_FILE`；flag：`-endpoint-tls`、`-tls-ca-file`。

**Signer 校验。** 设置 `network_state.endpoint_verify: signer`（默认 `hostname`）后，拨公布端点的 TLS 连接不校验证书链和主机名，而是接受 indexer 的自签证书，前提是证书绑定到 network state 为该 indexer 登记的 `signer`（按拨号的主机和端口找 indexer：housegate、storage RPC 或 compute RPC 端口）。indexer 启动时生成临时 P-256 key，用 signer key 对 `keccak256("housegate endpoint signer v1\0" || uint64be(chain id) || sha256(SubjectPublicKeyInfo))` 签名，签名放在 URI SAN `urn:housegate:endpoint-signer:v1:<chain id>:<0x 签名>` 里（`endpointtls.NewSignerCertificate`）。所以 indexer 不需要域名，也不需要 CA 签发的证书。必须设置 `network_state.endpoint_chain_id`，且要和证书一致。绑定到别的 signer 或 chain 的证书、没有登记 signer 的 indexer、没有 indexer 公布的地址，都会被拒绝。`source` 本身（bootstrap 入口）和固定的 `agent.upstream` 仍按主机名校验；RPC source 下对各 indexer 的 storage RPC 调用走 signer 校验。环境变量：`HOUSEGATE_NETWORK_STATE_ENDPOINT_VERIFY`、`HOUSEGATE_NETWORK_STATE_ENDPOINT_CHAIN_ID`；flag：`-endpoint-verify`、`-endpoint-chain-id`。

### `shard`、`health_check`、`pool`、`routing` — 分片与副本

可选；存在时优先于扁平的 `upstream` 字段。每个 proxy 实例管理一个 shard。

| Key | 类型 | 必填 | 默认值 | 说明 |
|-----|------|------|--------|------|
| `shard.name` | string | 否 | `` | 可读的 shard 名 |
| `shard.replicas` | []Replica | 是（出现 `shard` 时） | `[]` | 每副本的 `{host, port, weight, is_backup}` |
| `shard.settings` | map[string]string | 否 | `{}` | 该 shard 默认合入 query 的 ClickHouse settings |
| `health_check.interval` | duration | 否 | `5s` | 主动健康检查间隔 |
| `health_check.timeout` | duration | 否 | `3s` | 单次探测超时 |
| `health_check.failure_threshold` | int | 否 | `3` | 标记不健康前的连续失败次数 |
| `health_check.recovery_threshold` | int | 否 | `2` | 重新标记健康前的连续成功次数 |
| `pool.max_idle` | int | 否 | `5` | 每副本的空闲连接数 |
| `pool.max_open` | int | 否 | `50` | 每副本的最大连接数 |
| `pool.max_lifetime` | duration | 否 | `1h` | 池中连接的最大寿命 |
| `pool.max_idle_time` | duration | 否 | `10m` | 关闭前的最大空闲时间 |
| `pool.dial_timeout` | duration | 否 | `5s` | 每副本的 dial 超时 |
| `routing.strategy` | string | 否 | `round-robin` | 取值：`round-robin`、`random`、`least-conn`、`weighted` 之一 |

---

# Part 2 — 运行 House Gate

有两种方式运行 House Gate：

- **Standalone** — 用 `housegate` 二进制配合配置文件（或环境变量 / CLI flag）。三种运行时模式从配置中推导。
- **Library** — 在自己的 Go 进程中 import `housegate`，调用 `housegate.New(opts).Run(ctx)`。同一套 plugin chain；依赖注入和生命周期由你掌握。

## 1. Standalone 模式

```bash
bazel-bin/cmd/housegate_/housegate -config config.json
# 或通过 Bazel（必要时会重新构建）
bazel run //cmd:housegate -- -config config.json
```

模式 **从配置推导**，不是 flag：

| 触发条件 | 模式 |
|----------|------|
| `agent.mode: true` | Agent |
| 配置了 `upstream` 或 `shard`（且不是 agent） | Server（带本地 CH） |
| 都没配 | Server（router-only — 通过 NetworkState 转发到 peer） |

按 `Ctrl+C` 进入 graceful shutdown；退出前会打印最终统计。启动时 proxy 会输出解析出来的模式与关键设置：

```
housegate listening  addr=:9001  mode=server  indexer_id=42
metrics listening    addr=:9091
```

### 1.1 Relay 模式

Server-mode proxy。终结客户端 TCP，校验 JWS 鉴权，通过 `sql-rewriter` gRPC 重写 SQL，并转发到本地的 ClickHouse 副本。**必须** 配置 `network_state.source` 和 `ckh_manager_config_path`。

最简配置（不开鉴权，单 upstream）：

```json
{
  "listen": ":9001",
  "upstream": "127.0.0.1:9000",
  "metrics_listen": ":9091",

  "ckh_manager_config_path": "/etc/housegate/ckh-manager.yaml",
  "redis_default_addr": "localhost:6379",

  "rewriter":      { "service_addr": "localhost:50051", "timeout": "5s" },
  "network_state": { "source":       "localhost:6379" },
  "logging":       { "queries":      true, "data": false }
}
```

带 JWS 鉴权：

```json
{
  "listen": ":9001",
  "upstream": "127.0.0.1:9000",

  "ckh_manager_config_path": "/etc/housegate/ckh-manager.yaml",
  "redis_default_addr": "localhost:6379",
  "relay_private_key_hex": "0xYOUR_RELAY_PRIVATE_KEY_HERE",

  "auth": {
    "enabled": true,
    "allowed_addresses": ["0x1234567890123456789012345678901234567890"],
    "max_token_age": "1m",
    "allow_no_auth": false
  },

  "rewriter":      { "service_addr": "localhost:50051" },
  "network_state": { "source":       "localhost:6379" }
}
```

Shard 感知（每副本连接池 + 路由）：

```json
{
  "listen": ":9001",
  "ckh_manager_config_path": "/etc/housegate/ckh-manager.yaml",
  "redis_default_addr": "redis.internal:6379",

  "shard": {
    "name": "shard-01",
    "replicas": [
      { "host": "ch-shard01-r1.internal", "port": 9000, "weight": 1 },
      { "host": "ch-shard01-r2.internal", "port": 9000, "weight": 1 }
    ]
  },
  "health_check": { "interval": "5s", "timeout": "3s", "failure_threshold": 3, "recovery_threshold": 2 },
  "pool":         { "max_idle": 5, "max_open": 50, "max_lifetime": "1h", "max_idle_time": "10m", "dial_timeout": "5s" },
  "routing":      { "strategy": "round-robin" },

  "network_state": { "source": "redis.internal:6379" }
}
```

### 1.2 Agent 模式

#### 快速开始（用户 agent）

新用户请先看 [用户指南](docs/user-guide.md)（英文）：从新建私钥到 safe 读的完整流程，包括安装、给账户的 Billing 余额充值、允许的列类型、读模式和 operator 私钥。

```bash
export HOUSEGATE_AGENT_KEY=0xYOUR_PRIVATE_KEY
housegate                                # agent 模式，devnet2，127.0.0.1:9000
clickhouse-client --host 127.0.0.1 --port 9000
```

交互式 `clickhouse-client` 启动时会打印一次 `Cannot load data for command line suggestions`：HouseGate 拒绝 `system.completions`，因为它会列出所有账户的库、表和列。关键字补全不受影响；加 `-A` 可跳过加载（[table-reference-hardening.md](docs/table-reference-hardening.md#metadata-tables)）。

只给私钥、不带配置文件时，agent 会加入 `devnet2`，从承载各数据库的 indexer 发现 network id 与表状态；`client_seq` 计数器保存在 `<base>/si/<network_id>/<signer>/` 下，其中 `<base>` 在 Linux 上是 `$XDG_STATE_HOME/housegate`（`XDG_STATE_HOME` 为绝对路径时），否则是 `~/.local/state/housegate`，在 macOS 上是 `~/Library/Application Support/housegate`；在 linux/amd64 和 darwin/arm64 上自动拉取 inline `VALUES` 所需的 native 引擎；SI INSERT 会把 session 切换到承载该库的 indexer。读取不会被切换：读 SI 表请用 `--database <db>` 连接。计费：每条 INSERT 计 1 个 query 单位（inline `VALUES` 计 2 个），被拒绝时同样计费。自动 native materializer（`-si-inline-values auto` 或 `on`）只在 inline `INSERT ... VALUES` 语句（即签名 inline `VALUES` 通道认领的形状）里把 `now()`、`rand()`、`generateUUIDv4()` 替换为字面常量；其他 query（包括 `SELECT` 和 `INSERT ... SELECT`）原样发往服务端，保留逐行不同的取值。配置文件里显式写 `materialize.enabled: true` 时会改写 agent 上的每一条 query，此时 `SELECT rand() FROM numbers(10)` 会返回十个相同的值。

#### 配置式 agent

无本地 ClickHouse — 每条 query 用 `agent.private_key_hex` 签名后转发给 `agent.upstream` 上的 relay-mode proxy。Server-side 的特性（重写、分片路由）都关闭。

配置文件方式：

```json
{
  "listen": ":9001",
  "metrics_listen": ":9091",

  "agent": {
    "mode": true,
    "upstream": "10.0.0.8:9001",
    "private_key_hex": "0xYOUR_AGENT_PRIVATE_KEY_HERE"
  }
}
```

Agent 也可以不带配置文件启动，用 CLI flag 或环境变量：

```bash
# CLI flag
bazel-bin/cmd/housegate_/housegate \
  -agent -agent-upstream 10.0.0.8:9001 \
  -agent-key 0xYOUR_PRIVATE_KEY_HERE -listen :9001

# 环境变量（推荐用于 secret）
HOUSEGATE_AGENT=true \
HOUSEGATE_AGENT_UPSTREAM=10.0.0.8:9001 \
HOUSEGATE_AGENT_KEY=0xYOUR_PRIVATE_KEY_HERE \
HOUSEGATE_LISTEN=:9001 \
bazel-bin/cmd/housegate_/housegate

# 混合（secret 走环境变量，路由走 flag）
HOUSEGATE_AGENT_KEY=0xYOUR_PRIVATE_KEY_HERE \
bazel-bin/cmd/housegate_/housegate -agent -agent-upstream 10.0.0.8:9001
```

> **安全提示：** CLI flag 在进程列表（`ps`、`/proc`）中是可见的。请优先用 `HOUSEGATE_AGENT_KEY` 或配置文件传私钥。

> **默认值变更。** 不带配置文件、只用 flag 或环境变量的 agent 现在默认监听 `127.0.0.1:9000`（此前是 `:9001`），这样 `clickhouse-client` 用默认端口和回环地址即可连接。上面的「混合」示例没有 `-listen`，因此监听 `127.0.0.1:9000`；如需保持旧地址，传 `-listen :9001`（或设置 `HOUSEGATE_LISTEN`）。使用配置文件时 `listen` 不变。

覆盖优先级（高 → 低）：CLI flag → 环境变量 → 配置文件 → 内置默认值。

所有 CLI flag：

| Flag | 默认值 | 说明 |
|------|--------|------|
| `-agent` | `false` | 启用 agent 模式（覆盖 `agent.mode`） |
| `-agent-upstream` | (空) | server-side proxy 地址 |
| `-agent-upstream-tls` | `false` | 用 TLS 连接 `-agent-upstream`（也可用 `HOUSEGATE_AGENT_UPSTREAM_TLS`，配置 `agent.upstream_tls`） |
| `-endpoint-tls` | (不设) | 网络公布的端点走 TLS（配置 `network_state.endpoint_tls`，见 [§network_state](#network_state)）；优先于 `-network` 预设 |
| `-tls-ca-file` | (空) | 取代系统根证书的 PEM CA bundle（配置 `network_state.tls_ca_file`） |
| `-endpoint-verify` | (空：`hostname`) | `signer` 按 indexer 登记的 signer 校验公布的端点（配置 `network_state.endpoint_verify`） |
| `-endpoint-chain-id` | `0` | indexer 端点证书绑定的 chain id，`-endpoint-verify signer` 时必填（配置 `network_state.endpoint_chain_id`） |
| `-agent-key` | (空) | JWS 签名用的以太坊私钥 |
| `-agent-owner` | (空) | `-agent-key` 是 operator key 时的计费 owner（也可用 `HOUSEGATE_AGENT_OWNER`） |
| `-state` | (空) | network state 来源：YAML 文件或 `http(s)://` RPC URL（也可用 `HOUSEGATE_NETWORK_STATE_SOURCE`，配置 `network_state.source`，见 [§network_state](#network_state)） |
| `-network` | `devnet2`（无配置文件时） | agent 网络预设；`devnet2` = `https://devnet2-network.sentio.xyz`，indexer 端点按注册的 signer 校验（`endpoint_tls: true`、`endpoint_verify: signer`、`endpoint_chain_id: 7892301`）（也可用 `HOUSEGATE_NETWORK`）。预设在 `network_state.endpoint_tls` 未配置时会设置它；TLS 开启且 `endpoint_verify` / `endpoint_chain_id` 都未配置时也会设置这两项。`-state` / `HOUSEGATE_NETWORK_STATE_SOURCE` 与固定的 upstream 优先于它 |
| `-si` | `auto`（无配置文件时） | storage-integrity 签名：`auto` 在 network state 为 RPC source 时启用，另有 `on`、`off`（也可用 `HOUSEGATE_SI`） |
| `-si-state-dir` | 按操作系统 | `client_seq` 状态目录（也可用 `HOUSEGATE_SI_STATE_DIR`） |
| `-si-lanes` | (空) | `client_seq` lane（也可用 `HOUSEGATE_SI_LANES`，配置项 `storage_integrity.agent.lanes`）：`auto`（默认）在网络报告已启用 client lane 后改用 client lane 签名，`off` 保持旧式 statement id（driver sidecar）。`storage_integrity.agent.max_inflight_per_lane`（默认 16）限制单个 client lane 上同时在途的 SI 语句数，旧式 lane 不受限。显式设置 `state_dir` 时，client lane 位于 `<state_dir>/<network_id>/<signer>/lanes/` |
| `-si-read-mode` | (空) | 在 SELECT 上注入 `SQL_x_read_mode`：`safe` 或 `unsafe_latest`（也可用 `HOUSEGATE_SI_READ_MODE`） |
| `-si-inline-values` | `auto`（无配置文件时） | 带签名的 inline `INSERT ... VALUES`：`auto`、`on`、`off`（也可用 `HOUSEGATE_SI_INLINE_VALUES`） |
| `-listen` | agent 模式且无配置文件时为 `127.0.0.1:9000`，否则 `:9001` | proxy 监听地址 |
| `-metrics-listen` | `:9091` | Prometheus metrics 地址 |
| `-dial-timeout` | `5s` | upstream dial 超时 |
| `-idle-timeout` | `5m` | 连接空闲超时 |
| `-log-queries` | `true` | 记录 SQL query 内容 |
| `-config` | (空) | JSON/YAML 配置文件路径（亦可用 `HOUSEGATE_CONFIG`）；接受 age 加密文件 |

### 1.3 Router-Only Server（路由型 Server）

**没有本地 ClickHouse** 的 server-mode housegate（既没配 `shard`，也没配 `upstream`）。所有 session 都通过 `NetworkState` 转发到同伴 relay。它就是过去 "forwarding-only" 模式扮演的角色，现在被收敛进了 server 模式之下的一个子形态。**必须** 配置 `network_state.source`；不需要 rewriter / ckh-manager — 在这个配置下 SQL rewriter 会被自动禁用。

```json
{
  "listen": ":9001",
  "metrics_listen": ":9091",
  "network_state": { "source": "redis.internal:6379" }
}
```

dialer 在没有 plugin 设置 route target 时，会落到一个兜底分支：从 `RetrieveAllIndexerInfos()` 里随机挑一个 `ClickhouseProxyPort` 非零的 peer，并通过 `selfListenPort` + `isLocalAddress` 排除自身。dial 失败时最多重试三个 peer 才向客户端报错。如果 agent 接下来又通过 `USE` 切到了别的 host，接收方的 router-only server 会和任何普通 server-mode proxy 一样，靠 forward-decision 插件把整个 session 转移过去 — 详见 [Part 3](#part-3--多-proxy-路由原理)。

## 2. Library 模式

把 House Gate 嵌入到自己的 Go 进程里。Plugin chain 与 standalone 完全相同 — 二进制只是这个 API 之上的薄壳。

```go
import (
    "context"

    "github.com/housegate/housegate"
    "github.com/housegate/housegate/pkg/config"
    "github.com/housegate/housegate/pkg/simodule"
)

cfg := /* 你的 *config.Config — 从文件加载或代码构造 */

p, err := housegate.New(housegate.Options{
    Config: cfg,

    // 可选：上报本 proxy 代表哪个 indexer。每次 Proxy.IndexerId() 调用
    // 都会重新从 getter 取值，所以启动后才学到 id（例如链上注册）的
    // host 不需要重建 proxy 即可更新。
    GetIndexerId: func() uint64 { return myIndexerRegistry.Id() },

    // 可选：依赖覆盖。任何非 nil 的字段都会被原样使用（生命周期由
    // 调用方掌握）。nil → New 从 Config 自行构造，并在 Run 返回时
    // 销毁。
    //
    //   NetworkState        network.State
    //   CkhManager          ckhmanager.Manager
    //   Validator           auth.Validator
    //   Rewriter            rewriter.Factory
    //   CredProvider        credentials.CredentialProvider
    //   Signer              auth.Signer
    //   UsageClient         billing.UsageClient
    //   Cluster             cluster.Cluster
    //   CommitGateObservers []commitgate.Observer
    //   RedisClients        map[string]*redis.Client
    //   Logger              *slog.Logger  // 任意 slog.Logger；nil → pkg/log 默认

    // proxy 的可选部分。没有 storage-integrity 模块时，只要配置里启用了
    // storage_integrity 的某一部分、lthash 或隐式 materializer，New 就会拒绝启动。
    Modules: []housegate.Module{
        simodule.New(simodule.Options{
            // 可选：host 自己的端口，例如
            //   AdmissionConsumer、Runtime、ReadState、TableSchemas、
            //   TableState、ReplicaReads、ClientLanes、WriteMeter
        }),
    },
})
if err != nil { return err }

// 阻塞直到 ctx 被取消或 listener 出错。
if err := p.Run(ctx); err != nil { return err }

// 或者自己提供 listener（TLS-wrap、":0" 端口绑定、unix socket 等）：
// err := p.RunWith(ctx, ln)
```

`Proxy` 接口：

| 方法 | 说明 |
|------|------|
| `Run(ctx) error` | 绑定 `cfg.Listen`，serve 直到 `ctx` 被取消或 listener 出错。资源销毁在返回前完成。 |
| `RunWith(ctx, ln) error` | 同 `Run`，但 listener 由调用方拥有 |
| `Addr() net.Addr` | 已绑定的 listener 地址；Run/RunWith 绑定前为 nil，绑定后稳定 |
| `IndexerId() uint64` | 每次调用都从 `GetIndexerId` getter 取值（没有 getter 时返回 0） |

**所有权规则。** 你传进 `Options` 的非 nil 字段，由你负责在 `Run` 返回后 close。`New` 自行从配置构造的依赖，由 proxy 在反向构造序中销毁。没有单独的 `Close` 方法 — `Run` / `RunWith` 就是生命周期范围。

**Storage integrity 是一个模块。** `cmd/housegate` 传入 `simodule.New(simodule.Options{})`；library host 需要自己传入这个模块，并在配置需要时提供自己的端口。不带这个模块的 host 不运行任何 storage-integrity 代码，同时也少了模块在 storage integrity 关闭时仍然提供的三件事：上游 housegate 较晚返回 storage-integrity 拒绝后 session 保持打开；已签名的语句在读取数据之前被拒绝时会标记为未消耗，agent 可以重新使用它的序号；没有固定 `agent.upstream` 的 agent 在使用 RPC `network_state.source`，或注入的 registry 知道副本 host 时，把读请求切换到副本 host。这样的进程也没有 `storage_integrity_*` 指标。因此即使关闭 storage integrity 也应传入这个模块，除非该进程与使用它的网络无关。

**模块拥有自己的配置段。** `storage_integrity` 和 `lthash` 的类型在 `pkg/siconfig` 里，`pkg/simodule` 会链接它。用这个包读取和修改 `config.Config` 里的这两段：

```go
cfg := config.Default()
siconfig.Update(&cfg, func(si *siconfig.StorageIntegrityConfig) {
    si.Tables = []string{"tenant.events"}
})
tables := siconfig.Of(&cfg).Tables
```

没有链接 `pkg/siconfig` 的程序会拒绝任何包含这两段之一的配置，即使该段是空的（`{}`）；值为 `null` 的段视为不存在。

适合用 library 模式的场景：
- 把 House Gate 嵌入到一个更大的服务里，复用其中已经存在的 Redis pool、network-state mirror 或 ckh-manager。
- 测试场景需要 `:0` 端口的 proxy，搭配自定义的 `Validator` / `NetworkState` / `Rewriter` fake。
- indexer id 不是静态的（运行时链上注册）— 把 `GetIndexerId` 接到 registry 上。

生命周期与所有权细节见 `2026-04-26-cmd-library-mode-design` (internal design doc)。

## 3. 自己的发行版

`pkg/cli` 是 standalone 二进制的完整命令行：flag、环境变量、配置文件、子命令、日志输出、metrics server 和信号处理。你可以在自己的仓库里写一个 `main` 包，构建带有其他模块、flag、agent 网络和版本文本的 housegate。`cmd/housegate` 本身就是这样一个 `main` 包。

```go
package main

import (
	"errors"
	"flag"
	"os"

	"github.com/housegate/housegate"
	"github.com/housegate/housegate/pkg/cli"
	"github.com/housegate/housegate/pkg/config"
	"github.com/housegate/housegate/pkg/simodule"
	"github.com/housegate/housegate/pkg/version"
)

func main() {
	os.Exit(cli.Main(cli.App{
		Name:       "my-housegate",
		Modules:    []housegate.Module{simodule.New(simodule.Options{})},
		Extensions: []cli.Extension{&simodule.CLI{}, &ownerFlag{}},
		Presets: map[string]config.AgentNetworkPreset{
			"mynet": {Source: "https://network.example.com", EndpointTLS: true},
		},
		DefaultNetwork: "mynet",
		Version:        func() string { return "my-housegate 1.2.0 (" + version.Info() + ")" },
	}))
}

// ownerFlag adds -require-owner.
type ownerFlag struct{ required bool }

func (f *ownerFlag) RegisterFlags(fs *flag.FlagSet) {
	fs.BoolVar(&f.required, "require-owner", false, "refuse an agent without an owner")
}

func (f *ownerFlag) Quickstart(explicit map[string]bool) config.QuickstartExtension {
	return nil // the flag changes no agent option
}

func (f *ownerFlag) ValidateStandalone(cfg *config.Config) error {
	if f.required && cfg.Mode() == config.ModeAgent && cfg.Agent.Owner == "" {
		return errors.New("-require-owner: agent.owner is not set")
	}
	return nil
}
```

`Extension` 可以增加 flag，用它们设置 agent 的选项（`Quickstart`），并拒绝该程序无法运行的配置（`ValidateStandalone`）。`&simodule.CLI{}` 提供 `-si` 系列 flag。如果不需要 storage integrity，把模块和它的 extension 一起去掉。其他包注册在全局 `flag.CommandLine` 上的 flag 不会被解析；需要的 flag 由 extension 注册。

`cli.Main` 返回退出码：正常结束为 0，参数无法解析为 2，其他错误为 1。测试可以调用 `cli.Run(ctx, app, args)`，它会返回 error。它读取进程的环境变量并修改默认 logger，所以一次只能运行一个。如果模块需要某个 flag 的值，让它和 extension 共用一个指针：`App.Modules` 在解析 flag 之前构造，而模块的 `BeginServer` 或 `BeginAgent` 在解析之后运行。

**`cmd/housegate-core`** 是不带 storage integrity 的 housegate：没有模块，没有 `-si` 系列 flag，也没有 `-network` 预设。配置文件包含 `storage_integrity` 或 `lthash` 段，或设置了 `HOUSEGATE_SI*` 环境变量时，它拒绝启动。它用来证明 core 包可以独立构建和运行；release 和镜像只包含 `cmd/housegate`。构建命令：`bazel build //cmd/housegate-core`。

---

# Part 3 — 多 Proxy 路由原理

线上部署里通常会有多个 server-mode housegate 并排跑，每个 indexer 一个。Agent 上的 `clickhouse-client` 可能会发出 `USE tenantB`，但 `tenantB` 实际并不在当前 agent 正在通信的那个 server-mode proxy 上，而在另一个 proxy 上。整个 proxy 网络要透明地解决这个问题。完整设计见 `2026-04-28-two-port-server-mode` (internal design doc)。

## 拓扑总览

```
                     network_state（yaml 文件 或 Redis statemirror）
                              │
                              │  读取：indexer_infos、database_infos、
                              │       database_permissions
                              ▼
   ┌──────────────────────────────────────────────────────────────────────┐
   │                                                                      │
   │  agent（客户端侧）                                                  │
   │   • 用 agent.private_key_hex 给每条 query 签 JWS                   │
   │   • 通过 Selector 在每个 session 自选一个 server-mode peer          │
   │     （或使用固定的 agent.upstream）                                │
   │                                                                      │
   └────────────┬─────────────────────────────────────────────────────────┘
                │  ClientHello + JWS（在 password 字段里）
                ▼
   ┌────────────────────────────────────┐         ┌────────────────────────────┐
   │ server-mode proxy A                │         │ server-mode proxy B        │
   │                                    │         │                            │
   │  external 端口  :9001 ─┐           │         │  external 端口  :9001      │
   │   • Stripper           │           │         │  internal 端口  :9101      │
   │   • credential         │           │         │   （仅 peer）              │
   │   • auth (JWS)         │           │         │                            │
   │   • forward-decision   │           │         │                            │
   │   • rewrite, …         │           │         │                            │
   │                        │           │         │                            │
   │  internal 端口  :9101  │           │         │                            │
   │   （仅 peer，          │           │         │                            │
   │    必须先完成          │           │         │                            │
   │    __peer__ 登录）     │           │         │                            │
   │                        │           │         │                            │
   │   ClickHouse A ◄───────┘           │         │   ClickHouse B             │
   └─────────────────┬──────────────────┘         └────────────────────────────┘
                     │  USE tenantB → forward.Plugin 检测到 tenantB 在 B 上
                     │
                     ▼
                Session.RebindToPeer(B:internal)
                ── 用 __peer__ 信封 + relay JWS 重新做一次 hello ──►
                                                              │
                                                              ▼
                                             B 的 internal 端口校验 __peer__
                                             登录后置 IsPeerTrusted；auth +
                                             rewrite 跳过；其余正常运行。
```

架构层不变量：**ClickHouse 实例只跟自己同位的 housegate 建 TCP，永远不直连其它 shard 的 CH 或别的 housegate。** 跨 shard 的 `remote()` 一律先回环到本地 housegate；网络层 ACL（防火墙 / SG）必须硬性阻止 CH 触达任何其他 housegate 或任何 peer 的 internal 端口。

## Server 的双监听端口（external / internal）

配置了 `internal_listen` 时，[`buildServer`](build.go) 会在该地址绑定第二个 `*proxy.Server`。第二个 listener 注入了一个 `PreflagSession` 回调，会在 OnHello 之前把每个进来的 session 标记成 `IsInternalPort=true`。这个标记本身不授予任何信任：`credential.Plugin` 会拒绝 internal 端口上任何不是合法 `__peer__` 登录的 hello，只有校验通过的登录才会置 `IsPeerTrusted`，之后 peer-trust-aware 的插件（auth、rewrite、commitgate）才会跳过自己。两个 listener 共享同一套插件链，**只有这一处预设标记不同**。

| 维度 | external 端口（`listen`） | internal 端口（`internal_listen`） |
|---|---|---|
| 谁能拨进来 | agent、本地 CH 的 `remote()` 回环 | 仅其它 housegate（靠防火墙强制） |
| Session 预设状态 | 无 | `IsInternalPort = true`（`__peer__` 登录校验通过前不授予信任） |
| `__route__` 信封 | 接受（loopback 路径） | **拒绝**（`routeplugin.Stripper` 直接关闭，避免转发环） |
| `__peer__` 信封 | 出现时接受 | **必须**（验证发起 peer 的 JWS；普通 hello 直接拒绝） |
| `auth` 插件 | 运行（验证 agent JWS） | 跳过（`PeerTrustAware.RunOnPeerTrust=false`） |
| `forward-decision` | 运行 | 不适用（internal 端口不再向外转发） |
| `rewrite`、`commitgate` | 运行 | 跳过（peer-trust 主动 opt-out） |
| `metrics`、`usage`、`concurrency`、`sessionstate` | 运行 | 运行 |

即便网络层理应已经做了隔离，internal 端口仍然要求并校验 `__peer__` JWS：能连上端口不代表任何身份，JWS 是对方为已注册 indexer 的唯一证明，同时也用于审计与 metrics 打标。

## forward-decision 插件

[`pkg/plugins/forward/`](pkg/plugins/forward/) 只在 external 端口的链上运行，会在两个时机触发：

**OnHello。** 通过 `NetworkState.RetrieveDatabaseInfo` 解析 `hello.Database`。如果该数据库属于另一个 indexer，就调用 `Session.RebindToPeer(peer:internal)` — 用全新签出的 `__peer__` handshake 在新 upstream 上重放 hello，并把 peer 返回的 ServerHello 缓存下来由 relay 直接回写给客户端。同时把 session 标记为 `IsForwarding=true`。如果 `hello.Database == ""`，先延迟决策；首条 `USE` 再来决定。如果数据库根本不存在，直接合成一个 `Code: 81 Database doesn't exist` 异常返回。

**OnQuery（USE 检测）。** 一个收紧的正则（`^\s*USE\s+(\S+)\s*;?\s*$`，大小写不敏感）专门捕获独立的 `USE <name>`。如果新的数据库解析到与当前 upstream 不同的 peer，就在转发 USE 包之前再触发一次 `RebindToPeer`。Upstream codec 的原子替换（Session 内的 `atomic.Pointer[chproto.Codec]`）保证 relay 的读写两个 goroutine 不会出现竞态；`clientToUpstream` 与 `upstreamToClient` 都会在每轮迭代里重新取一次 upstream 指针，并能容忍中途切换。

单条语句里出现的跨数据库 SQL（`tenant1.x JOIN tenant2.y`）**不会** 在 session 层重新路由 — 走的是下面要讲的 SQL rewriter `remote()` 子句路径。

`ForwardAware` 标记接口和 `PeerTrustAware` 一样，是默认开启 / 主动 opt-out 的设计。无论是否在转发都应该在源 proxy 上跑的插件（auth、metrics、concurrency、usage、sessionstate、credential）保持运行；属于 *host* proxy 那一侧的插件（rewrite、commitgate）则实现 `RunOnForward()=false`。

## Agent 自动发现 upstream

当 `agent.upstream` 留空时，[`pkg/plugins/agent.Selector`](pkg/plugins/agent/upstream_select.go) 会按 `network_state.source` 在每个 session 挑一个 server-mode peer。

**先看会话的数据库。** 会话打开时选了数据库（`clickhouse-client --database <db>`），agent 直接拨托管它的 indexer。这一步不看账户权限：通过公开授权可读的库同样能到达，宿主要拒绝的会话由宿主拒绝。在服务端不信任任何 indexer signer、因而不接受其他 indexer 转来的会话的网络上，这是到达正确宿主的唯一办法，所以连接时要选好数据库。会话中途的 `USE <db>` 不会迁移会话，引用其他库的表的语句也不会：那个库在别的 indexer 上时两者都会失败，需要选好数据库重新连接。刚创建的库要过几秒 network state 才认识，在那之前选它的会话按下面的两层算法挑，可能落到别处。

没有数据库，或 network state 不托管的名字（`default`、`system`、刚创建或正在删除的库）时，按两层算法。查询失败则不回落：network state 查不到，或库的宿主未知、没有公布 HouseGate 地址时，会话以 `agent select upstream: resolve the indexer hosting database <db>: ...` 被拒，而不是被送到服务不了它的 indexer。

```
account = derive_address(agent.private_key_hex)
perms   = NetworkState.RetrieveDatabasePermissions(account)

permissioned = 至少持有 perms 中某个 DB、且 ClickhouseProxyPort 非零的 indexer
bound        = 任何 ClickhouseProxyPort 非零的 indexer

switch {
case len(permissioned) > 0:  pick = random(permissioned)            // 正常路径
case len(bound) > 0:         pick = random(bound); IsBootstrap=true // 见下
default:                     return error("no bound indexers")
}
```

**Bootstrap 兜底。** 全新账户在所有数据库上都没有权限 — 因为它还没创建过任何数据库。如果在 dial 阶段就拒绝它，会导致新用户连 `CREATE DATABASE` 都跑不起来（先有鸡还是先有蛋）。所以当 `permissioned` 为空但 `bound` 非空时，Selector 仍会随机挑一个 bound indexer；用户的第一条 `CREATE DATABASE` 会落到那台机器上，`commitgate` 把这个新数据库注册回 NetworkState，后续 session 就能正常解析了。

Bootstrap 路径会打 warn 日志，并把 Prometheus counter `clickhouse_proxy_agent_bootstrap_fallback_total` 自增 1，方便运维识别那些不该走 bootstrap 路径的账户。

在选定 tier 内做随机选择既能均衡负载，也免费送一个 fail-over 机制（下一次 session 重新 roll）。固定 `agent.upstream` 仍然有效，作为显式的 override。

## 跨分片 `remote()` 信封

当 SQL rewriter 给某个 logical DB 生成 `remote()` 子句时，本地 CH 通过 housegate 拨回外部时携带的两段信息嵌套地编码在 user / password 字段里：

- **`user`**：`__route__|<peer-addr>|__peer__|<self-address>` — 本地 proxy 的 `routeplugin.Stripper` 会在回环这一跳剥掉 route 信封，把连接转发到 `<peer-addr>`（通常是该 peer 的 internal 端口）。peer 信封继续往下游走，由对端校验。
- **`password`**：用 relay 私钥签的 peer-relay JWS，audience = peer 的 indexer-id。接收方的 `credential.Plugin` 校验 JWS 之后，session 被打上 `IsPeerTrusted=true`，链路上的 auth + rewrite 通过 `PeerTrustAware` 自动跳过。

两个信封共用 `|` 这个分隔符约定（[pkg/route](pkg/route/) 与 [pkg/peer](pkg/peer/)）。两个标记会复合：一个既是 routed 又是 peer-trusted 的 session，先用 route 过滤器过一遍，再把 peer-trust 过滤器作用在剩下的 plugin 上。实现位于 [pkg/rewriter/sentio.go](pkg/rewriter/sentio.go)（`buildSentioTableMappings`、`buildRemoteUpstreams`）。

这是 **per-clause** 的跨分片机制；上文的 forward-decision 插件是 **per-session** 的对应版本，专治那些"整个 session 的 scope 就是某个远端 logical DB"的情况。
