# House Gate

A lightweight ClickHouse native TCP protocol proxy. Sits transparently between clients and ClickHouse, providing **query auditing**, **JWS authentication**, **SQL rewriting**, **dynamic upstream routing**, and **Prometheus monitoring**.

---

## Table of Contents

- [Prerequisites](#prerequisites)
- [Quick Start](#quick-start)
- [Build](#build)
- [Sentio Network user guide (moved)](docs/user-guide.md)
- **Part 1 — Configuration**
  - [Config File](#config-file)
  - [Full Parameter Reference](#full-parameter-reference)
- **Part 2 — Running House Gate**
  - [1. Standalone Mode](#1-standalone-mode)
    - [1.1 Relay Mode](#11-relay-mode)
    - [1.2 Agent Mode](#12-agent-mode)
    - [1.3 Router-Only Server](#13-router-only-server)
  - [2. Library Mode](#2-library-mode)
  - [3. Your Own Distribution](#3-your-own-distribution)
- **Part 3 — How Multi-Proxy Routing Works**
  - [Topology overview](#topology-overview)
  - [Two listeners per server (external / internal)](#two-listeners-per-server-external--internal)
  - [Forward-decision plugin](#forward-decision-plugin)
  - [Agent auto-discovery](#agent-auto-discovery)
  - [Cross-shard `remote()` envelopes](#cross-shard-remote-envelopes)

---

## Prerequisites

| Dependency | Version | Notes |
|-----------|---------|-------|
| Bazel | 9.1.0 | Required — Bzlmod-based build |
| Docker | 20.10+ | Optional, for containerized deploy |

> **Bazel-only.** Don't use `go build` / `go test` / `go install`. The vendored protobuf depends on a runtime version pinned by Bazel; the stock toolchain resolves a different `google.golang.org/protobuf` and panics at `init()`.

## Quick Start

```bash
# Build
bazel build //cmd:housegate

# Run (env vars cover the simplest case — no config file)
HOUSEGATE_LISTEN=":9001" HOUSEGATE_UPSTREAM="localhost:9000" \
  bazel-bin/cmd/housegate_/housegate
```

For anything beyond a single-upstream smoke test (auth, SQL rewriting, shard routing, agent mode), use a config file — see [Part 1 — Configuration](#config-file).

## Build

```bash
bazel build //cmd:housegate                                    # binary
bazel test //...                                               # all tests
bazel test //pkg/proxy:proxy_test --test_filter='Validate'     # filter
make build / make test                                         # delegate to Bazel
bazel mod tidy && bazel run //:gazelle                         # after .proto / go.mod edits
```

Output binary: `bazel-bin/cmd/housegate_/housegate`. Or `bazel run //cmd:housegate -- -config config.json`.

> **Why `go build` doesn't work:** the vendored gRPC/protobuf code assumes a specific `google.golang.org/protobuf` runtime. Bazel pins the right one; `go build` picks a different version from `go.mod` and `protos/rewriter.pb.go`'s `init()` panics with a version-skew message.

---

# Part 1 — Configuration

## Config File

JSON or YAML, selected by extension (`.yaml` / `.yml` → YAML; everything else → JSON). Lookup order:

1. CLI flag `-config /path/to/config.{json,yaml}`
2. `HOUSEGATE_CONFIG` environment variable
3. `config.json` in the current working directory (auto-detected)
4. Built-in defaults + `HOUSEGATE_*` env overrides

Files may be **age-encrypted** — proxy decrypts in memory (Linux: `memfd`, never on disk). The binary ships `secret-keygen` / `secret-encrypt` / `secret-decrypt` / `secret-edit` subcommands. See [docs/secrets.md](docs/secrets.md).

```bash
# Generate identity, encrypt config, run with ciphertext
bazel-bin/cmd/housegate_/housegate secret-keygen > ~/.housegate.age
HOUSEGATE_AGE_IDENTITY_FILE=~/.housegate.age \
  bazel-bin/cmd/housegate_/housegate secret-encrypt config.json config.json.age
HOUSEGATE_AGE_IDENTITY_FILE=~/.housegate.age \
  bazel-bin/cmd/housegate_/housegate -config config.json.age
```

> **Hierarchical keys.** Each plugin owns a section: `auth`, `rewriter`, `agent`, `usage`, `concurrency_limit`, `state`, `logging`, `network_state`. Old flat keys (`auth_enabled`, `log_queries`, `agent_mode`, `network_state_redis`, the `dbrewriter` block, …) are no longer recognized.

> **Duration format:** all `duration` keys accept human-readable strings (`"5s"`, `"1m"`, `"24h"`) or raw nanosecond integers. Values below 1s emit a warning — operators often confuse seconds vs. nanoseconds.

## Full Parameter Reference

### Top-Level — Network & Lifecycle

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `listen` | string | Yes | `:9001` | TCP listen address for the native ClickHouse protocol (the **external port** — agents and local CH `remote()` loopbacks land here) |
| `internal_listen` | string | No | `` (empty) | Optional second TCP listener restricted to peer housegates. Sessions accepted here are marked `IsInternalPort=true` and must log in with a valid `__peer__` envelope (a plain hello is refused); once that login validates, auth and rewrite are skipped. `__route__` envelopes are rejected. Bind to a peer-only subnet via firewall/SG. See [Part 3](#part-3--how-multi-proxy-routing-works). |
| `upstream` | string | No | `` (empty) | Single-upstream address. Ignored when `shard` is set. Empty + no `shard` + not agent ⇒ router-only server (every session is forwarded to a peer via NetworkState — see [§1.3](#13-router-only-server)). |
| `metrics_listen` | string | No | `:9091` | Prometheus metrics HTTP address. Serves `/metrics` (the proxy's own counters merged with the [`observability`](#observability) collector series) and, when enabled, an authenticated `/debug/pprof`. |
| `dial_timeout` | duration | No | `5s` | Upstream dial timeout |
| `idle_timeout` | duration | No | `5m` | Closes a client connection that has sent and received nothing for this long while no query is running (a running query is never idle). Each connection also gets `dial_timeout` + 30s to finish its hello and addendum |
| `max_connection_lifetime` | duration | No | `24h` | Hard cap on a client connection's lifetime; the connection is closed when it is reached, even mid-query |
| `shutdown_timeout` | duration | No | `30s` | Graceful-drain budget on SIGINT/SIGTERM |
| `stats_interval` | duration | No | `10s` | Periodic packet-stat log interval |
| `streaming_buf_size` | int | No | `131072` | Streaming protocol parser bufio size (bytes) |
| `validate_checksum` | bool | No | `false` | Validate CityHash128 checksums on compressed Data blocks |
| `log_level` | string | No | `info` | Default level for housegate's own log output. Accepts `debug`/`info`/`warn`/`error`/`fatal` (case-insensitive) and slog's offset syntax (`DEBUG+1`). CLI override: `-log-level`; env: `HOUSEGATE_LOG_LEVEL`. |
| `log_file` | string | No | `` (stderr) | Redirect housegate's own log output to this file (`O_APPEND \| O_CREATE`, ANSI off). Rotation is external (`logrotate`). Env: `HOUSEGATE_LOG_FILE`, which wins over this key. |

### `replication_proxy` — Optional Replication-Plane Forwarding

`replication_proxy` is server-mode only and disabled by default. It adds a Keeper/ZooKeeper L4 TCP passthrough listener plus an interserver HTTP reverse proxy listener so local ClickHouse can keep replication-plane egress pointed at its co-located HouseGate. This is forwarding for network isolation, not integrity: HouseGate does not parse ZooKeeper requests, does not inspect `ReplicationLogEntry`, does not gate merges, and does not validate part bytes on this path.

ClickHouse should point `<zookeeper>` at the local HouseGate Keeper listener, for example `<host>127.0.0.1</host><port>9181</port>`, while HouseGate `replication_proxy.keeper.upstreams` points at the real ClickHouse Keeper ensemble. This listener is a raw L4 TCP passthrough; one client connection maps to one selected Keeper upstream.

ClickHouse should set `interserver_http_host` and `interserver_http_port` to the local HouseGate interserver listener, for example `127.0.0.1:9010`, while HouseGate `replication_proxy.interserver.local_upstream` points at the local ClickHouse interserver HTTP port and `routes[].upstream` points at peer HouseGate interserver listeners. For ordinary ClickHouse interserver requests, configure exactly one `routes[]` entry on that listener: ClickHouse sends no HouseGate route header, so HouseGate selects the sole route automatically. Multiple routes without a selector fail with HTTP 400 instead of being treated as inbound peer traffic; the internal `X-Housegate-Interserver-Peer` selector exists for tests/future non-ClickHouse callers, not as a ClickHouse operator mechanism. The local ClickHouse interserver upstream must bind a different local-only port, such as `127.0.0.1:9009`, because HouseGate owns the advertised interserver address; do not let ClickHouse and HouseGate bind the same host:port. Unauthenticated local egress is source-bound to loopback callers in code, including no-header single-route egress and explicit route-header egress; peer-reachable remote traffic must use HouseGate peer-auth headers and is forwarded only to the local ClickHouse upstream after validation.

The peer-auth header carries a token of its own kind, signed with the relay key for one request: it names the target indexer, the HTTP method, and the path and query of the request exactly as sent, and is valid for one minute (it is minted for each request and checked when the request arrives, so a long transfer does not outlive it; the sender's clock may be a few seconds ahead of the receiver's at most, as for a peer login, and a minute behind at most). It is not a peer login: the interserver listener refuses a `__peer__` login token, and the native port refuses an interserver token, so a token read off this hop, which is plain HTTP, opens nothing else. **Both sides of an interserver request must run a HouseGate with this token.** An older HouseGate sends and expects a peer login token here, so during a rolling upgrade the interserver requests between an upgraded and a not-yet-upgraded peer are refused with HTTP 401, in both directions, until both are upgraded; ClickHouse retries its fetches, and replication between those two peers catches up once the second one is upgraded. Upgrade the peers of a replica set close together. The hop itself is still unencrypted: keep it on a network only the peers reach.

```yaml
indexer_id: 1000
relay_private_key_hex: "0x..."
peer_token_ttl: "1h"
auth:
  enabled: true
  allowed_addresses:
    - "0x..." # address derived from the trusted peer relay key
replication_proxy:
  keeper:
    enabled: true
    listen: "127.0.0.1:9181"
    upstreams:
      - "keeper-1.internal:9181"
      - "keeper-2.internal:9181"
  interserver:
    enabled: true
    listen: "127.0.0.1:9010"
    local_upstream: "127.0.0.1:9009"
    routes:
      - peer: "1001" # decimal target indexer id, used as the peer-login JWS audience
        upstream: "peer-1001-housegate.internal:9010"
```

### Top-Level — Cross-Cutting Credentials

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `relay_private_key_hex` | string | No | `` | Ethereum private key used to sign proxy-to-proxy (`__route__`) JWS tokens. The receiver must explicitly trust the signer. RPC discovery never grants peer access. |
| `ckh_manager_config_path` | string | Yes (relay) | `` | Legacy ClickHouseManager config path; the SQL rewriter needs it to resolve table mappings |
| `credential_replace_enabled` | bool | No | `true` | Replace client-supplied ClickHouse credentials with operator-managed ones before forwarding upstream |
| `redis_default_addr` | string | No | `` | Fallback Redis address used whenever a feature section leaves its own `redis_addr` blank |

### `auth` — JWS / Ethereum Signature

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `auth.enabled` | bool | No | `false` | Enable JWS verification on every query |
| `auth.allowed_addresses` | []string | No | `[]` | Lowercase `0x…` addresses whose query signatures are accepted. Empty = any authenticated signer may query. RPC-backed deployments deny all privileged peer logins. A client allowlist cannot grant peer access. Use direct authenticated queries to the hosting proxy |
| `auth.max_token_age` | duration | No | `1m` | Maximum age of the JWS `iat` claim |
| `auth.allow_no_auth` | bool | No | `false` | Let unsigned queries through (for soft rollouts) |
| `auth.writer_predicate` | string | No | `contract` | How INSERT/CREATE/DROP and the other Write-bit statements are authorized: `contract` uses the host's `isDatabaseWriter` (no address(0) Write wildcard; the indexer signer counts); `bitmap` checks the account's stored bitmap; an address(0) grant adds only the Read it implies, in either mode (housegate/housegate#346). Startup refuses `contract` on a registry without `WriterAccess`. |

`auth.writer_predicate: contract` needs a registry that answers the contract's `isDatabaseWriter`: the embedding host's chain-state registry or the in-memory (YAML) network state. The RPC network-state source (`network_state.source` set to an `http(s)://` URL) does not implement it, so a server-mode config with `auth.enabled: true` and an RPC source now refuses to start under the default and names the key in the error. Set `auth.writer_predicate: bitmap` there to keep the stored-bitmap check with the address(0) union.

### `rewriter` — SQL Rewriter (gRPC service or in-process engine)

The rewriter is the canonical owner of physical/logical database mapping. Every SQL statement on a connection passes through it. The backend is selected by `rewriter.engine`: `grpc` (default) calls the external `sql-rewriter` service; `native` runs the in-process rewriter-go engine via FFI. Highlights:

- **One engine call per statement.** Each statement is sent to the backend once, with a `RewriteTableDynamicArgs` payload built from the network state (auth-filtered `database_map`, `known_physical_databases`, and `remote_upstreams` for logicals bound to other indexers); the backend resolves table names and classifies the statement. A module can add a second call through the rewrite plugin's query extension (the storage-integrity module does for its `unsafe_latest` reads).
- **Permission-aware `database_map`.** Only databases the connection's account has read/write/admin permission on appear; tables in inaccessible databases are not addressable.
- **Fail-closed on every rejection.** Any non-`Success` rewriter answer (including `UnsupportedStatement`), and any failure after the rewriter received the statement, reaches the client as an Exception and nothing is forwarded, with or without storage integrity. A rewriter that cannot be built at startup, or that the request cannot reach, is also fatal / an Exception, unless `rewriter.fail_open_on_unavailable: true` with storage integrity disabled; then startup continues without the rewrite plugin, or the query's original SQL is forwarded, with a warning. Router-only servers (no `shard`, no `upstream`, no host-injected cluster) never build a rewriter and are unaffected. Every server that has a rewriter requires rewriter-go v0.28.0+ (native) or rewriter-grpc v0.29.0+ and checks it with a startup probe; enabled storage integrity also requires that backend to acknowledge contract V2. See [docs/rewriter-fail-closed.md](docs/rewriter-fail-closed.md) and the deploy-order note in [docs/table-reference-hardening.md](docs/table-reference-hardening.md).
- **Error reverse-mapping.** When upstream returns an `Exception` referring to rewritten table/database names, the same per-connection Rewriter re-maps the message back via `RewriteErrorMessage`.
- **wire-level `hello.Database` rewrite.** `OnHello` substitutes `hello.Database` with `rewriter.physical_database`; the user-typed value is preserved in `SessionState.LogicalDatabase`. A hello database that already equals `rewriter.physical_database` (the Sentio indexer driver connects this way through its sidecar) is not a logical database: the session gets no logical context, so its statements must name tables by qualified logical name (`db1.t`); an unqualified name is refused. See [docs/table-reference-hardening.md](docs/table-reference-hardening.md).

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `rewriter.service_addr` | string | No | `localhost:50051` | `sql-rewriter` gRPC address |
| `rewriter.engine` | string | No | `grpc` | `grpc` — external sql-rewriter service (default); `native` — in-process rewriter-go engine (ignores `service_addr`); `auto` — at startup, the service if it is reachable within `rewriter.auto.grpc_wait`, otherwise the pinned native engine; fixed for the process lifetime ([docs/rewriter-fail-closed.md](docs/rewriter-fail-closed.md#engine-auto)) |
| `rewriter.auto.grpc_wait` | duration | No | `30s` | How long `engine: auto` waits for the gRPC service before falling back to the native engine |
| `rewriter.native_library_path` | string | No | `` | Path to `libpolyglot_sql_ffi.{so,dylib}` (native engine only; empty → `POLYGLOT_SQL_FFI_PATH` env, then system paths) |
| `rewriter.native_library_release` | string | No | `` | rewriter-go release tag to auto-fetch the FFI lib from (native only; cached under the user cache dir; `native_library_path` wins; also overridable via `rewriter.native_library_release_base_url` for mirrors) |
| `rewriter.native_library_sha256` | string | No | `` | Optional sha256 pin for the fetched library (64 hex); the default release uses a built-in platform digest, other tags require a matching release `SHA256SUMS` entry when unpinned, including on cache hits |
| `rewriter.timeout` | duration | No | `5s` | Per-call gRPC timeout |
| `rewriter.physical_database` | string | No | `` | The single physical ClickHouse database that hosts every logical database in this deployment. Empty disables both `database_map` and the `hello.Database` substitution |
| `rewriter.delimiter` | string | No | `_` | Separator inserted between `<logical>` and `<original_table>` |
| `rewriter.fail_open_on_unavailable` | bool | No | `false` | When the rewriter cannot be built at startup, or a query's request cannot reach it, run without it / forward the original SQL with a warning instead of refusing. Never applies to an engine rejection or to a failure after the engine received the statement; rejected when a module turns storage integrity on |

### `storage_integrity`, `lthash` — the Sentio distribution

These two config sections belong to the storage-integrity module. The module is not part of this repository: it is part of the Sentio distribution of House Gate, `sentio-housegate` ([github.com/sentioxyz/sentio-network](https://github.com/sentioxyz/sentio-network)), and both sections are documented there. `housegate` refuses at start a config that has either section, also an empty one (`{}`; a section that is `null` counts as absent), each `-si*` flag and each `HOUSEGATE_SI` / `HOUSEGATE_SI_*` environment variable, with a message that names the distribution. `v0.40.0` is the last `housegate` release that contains the module.

### `agent` — Agent-Mode Settings

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `agent.mode` | bool | No | `false` | Enable agent mode |
| `agent.upstream` | string | Conditional | `` | Pinned server-side proxy address (e.g. `10.0.0.8:9001`). **Either** this **or** a top-level `network_state.source` must be set. When unset, agent auto-discovers a server-mode peer per session via NetworkState (see [§Agent auto-discovery](#agent-auto-discovery)). |
| `agent.upstream_tls` | bool | No | `false` | Dial the pinned `agent.upstream` over TLS, verifying its certificate for the upstream host (against `network_state.tls_ca_file` when set, else the system roots). Only valid with a pinned upstream; discovered upstreams follow `network_state.endpoint_tls`. Env: `HOUSEGATE_AGENT_UPSTREAM_TLS=true`. |
| `agent.private_key_hex` | string | Yes (agent) | `` | Agent's Ethereum private key for JWS signing. Prefer `HOUSEGATE_AGENT_KEY` env or an age-encrypted config over a plaintext file. |
| `agent.owner` | string | No | `` | Optional billed owner represented by the signing key. Auto-discovery uses this owner (lowercased for the registry lookup) when set, while JWS signing continues to use `agent.private_key_hex`; otherwise discovery uses the signer address. |

### `usage` — Billing / Usage Reporting

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `usage.enabled` | bool | No | `false` | Enable balance check + usage reporting against `sentio-node` |
| `usage.sentio_node_addr` | string | When enabled | `` | gRPC address of the sentio-node service |
| `usage.redis_addr` | string | When enabled | `` → `redis_default_addr` | Redis used for the query-check cache |

### `concurrency_limit` — Per-User Concurrency

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `concurrency_limit.enabled` | bool | No | `false` | Enable per-user concurrency enforcement |
| `concurrency_limit.per_user` | int | No | `0` | Max concurrent queries per identity. `0` = track but don't enforce |
| `concurrency_limit.timeout` | duration | No | `60s` | Stale-permit reap window |
| `concurrency_limit.fail_open` | bool | No | `true` | On Redis outage: `true` allows the query with a warn log, `false` rejects |
| `concurrency_limit.redis_addr` | string | When enabled | `` → `redis_default_addr` | Redis backing the limiter sorted-set |

### `state` — Session Tracker (OnHello-only)

After the rewriter migration the state plugin's only job is OnHello: copy `ClientHello.Database` into `SessionState.LogicalDatabase` for the rewriter (which runs in OnQuery) to read. There are no operator-tunable fields here today.

### `logging`

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `logging.queries` | bool | No | `true` | Log SQL query content |
| `logging.data` | bool | No | `false` | Log Data packet content (debug only) |
| `logging.max_query_bytes` | int | No | `300` | Truncation length for logged queries (bytes) |
| `logging.max_data_bytes` | int | No | `200` | Truncation length for logged Data packets (bytes) |

### `observability`

Server-mode only. Adds a background **metrics Collector** that periodically polls the downstream ClickHouse, the host, and the Go runtime, plus an optional authenticated **pprof** endpoint. Both are served on `metrics_listen`: `/metrics` merges the proxy's own counters with the collected series in a single scrape, and `/debug/pprof` is mounted only when enabled. Agent mode does not run the collector.

Collector ClickHouse credentials come from the `ckh_manager_config_path` provider — there are no separate collector credential fields. The collector is **fail-open**: a failed poll logs a warning and keeps the previous snapshot; it never blocks queries or crashes the proxy.

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `observability.collector.enabled` | bool | No | `true` | Run the background metrics collector. Env: `HOUSEGATE_COLLECTOR_ENABLED` (set `false` to disable). |
| `observability.collector.interval` | duration | No | `15s` | Poll period for the ClickHouse / host / runtime sources. Must be `> 0` when the collector is enabled. |
| `observability.collector.poll_timeout` | duration | No | `5s` | Per-poll timeout for the ClickHouse query. Must be `> 0` when the collector is enabled. |
| `observability.collector.ch_addr` | string | No | `` (shard replicas / upstream) | Advanced override for the ClickHouse poll target; normally derived automatically — leave empty. Env: `HOUSEGATE_COLLECTOR_CH_ADDR`. |
| `observability.pprof.enabled` | bool | No | `false` | Mount `/debug/pprof` on `metrics_listen`. Env: `HOUSEGATE_PPROF_ENABLED` (set `true` to enable). |
| `observability.pprof.token` | string | When pprof enabled | `` | Bearer token guarding `/debug/pprof` (constant-time compare). **Required** whenever pprof is enabled — keep it in an age-encrypted config, never plaintext. Env: `HOUSEGATE_PPROF_TOKEN`. |

```yaml
observability:
  collector: { enabled: true,  interval: "15s", poll_timeout: "5s" }
  pprof:     { enabled: false, token: "" }   # token REQUIRED when enabled
```

**Exposed series** (all prefixed `clickhouse_proxy_`, scraped from `metrics_listen`):

- **ClickHouse** (label `replica`): `ch_up`, `ch_query_total`, `ch_insert_total`, `ch_memory_tracking_bytes`, `ch_parts_active`, `ch_replication_queue`, `ch_mutations_pending`, `ch_mutations_running`, `ch_tables`, `ch_os_cpu_seconds`.
- **Host**: `host_cpu_percent`, `host_mem_available_bytes`, `host_mem_total_bytes`, `host_disk_read_bytes_total{device}`, `host_disk_write_bytes_total{device}`, `host_net_rx_bytes_total`, `host_net_tx_bytes_total`.
- **Go runtime**: `runtime_goroutines`, `runtime_heap_alloc_bytes`, `runtime_gc_pause_seconds`.
- **Collector health**: `collector_up`, `collector_last_success_timestamp_seconds{source}`.

`/debug/pprof` (when enabled) requires an `Authorization: Bearer <token>` header:

```bash
curl -s -H "Authorization: Bearer $HOUSEGATE_PPROF_TOKEN" \
  http://<host>:9091/debug/pprof/heap -o heap.pprof
go tool pprof heap.pprof
```

A full example block lives in [configs/local.server.yaml](configs/local.server.yaml).

### `network_state`

`network_state.source` is polymorphic, auto-detected by its form:

- ends with `.yaml` / `.yml` → loaded as a static fixture into `InMemoryNetworkState` at startup. Schema in [pkg/network/yaml.go](pkg/network/yaml.go); example in [configs/local.network_state.yaml](configs/local.network_state.yaml).
- starts with `http://` or `https://` → the JSON-RPC endpoint of a storage node that serves the network state.
- anything else → Redis address for the statemirror consumer. Empty falls back to `redis_default_addr`. The standalone binary refuses this form at startup: only a program that embeds House Gate and passes its own network state can use it.

```yaml
network_state: { source: "configs/local.network_state.yaml" }   # YAML mode
network_state: { source: "http://node:10003" }                  # RPC mode
network_state: { source: "redis.internal:6379" }                # Redis mode (embedders only)
```

Env-var fallback: `HOUSEGATE_NETWORK_STATE_SOURCE` (modern) and `HOUSEGATE_NETWORK_STATE_REDIS` (legacy, Redis-only).

**Endpoint TLS.** `network_state.endpoint_tls` says whether the endpoints indexers advertise (each indexer's url with its housegate port and its storage RPC port) speak TLS. It is a property of the network, independent of the source's own scheme:

| `endpoint_tls` | Dials of advertised housegate addresses | Advertised storage RPC endpoints |
|---|---|---|
| unset (default) | plaintext | scheme of `network_state.source` (the behaviour before this setting) |
| `true` | TLS client, certificate verified for the advertised host, host sent as SNI | `https://` |
| `false` | plaintext | `http://` |

"Dials of advertised housegate addresses" covers the agent's upstream selection, an upstream failover that a module adds, and a server's forward pivots, route targets and router-only picks. A local ClickHouse upstream or shard is never dialed over TLS. `network_state.tls_ca_file` replaces the system roots with a PEM bundle for every TLS dial and https storage RPC call. Certificate verification cannot be turned off. Env: `HOUSEGATE_NETWORK_STATE_ENDPOINT_TLS` (`true`/`false`), `HOUSEGATE_NETWORK_STATE_TLS_CA_FILE`; flags `-endpoint-tls`, `-tls-ca-file`.

```yaml
network_state:
  source: "http://localhost:32003"   # plaintext loopback in an indexer pod
  endpoint_tls: true                 # the network's advertised endpoints are TLS
```

**Signer verification.** With `network_state.endpoint_verify: signer` (default `hostname`) a TLS dial of an advertised endpoint does not check a certificate chain or a host name. It accepts the indexer's self-signed certificate when the certificate is bound to the `signer` the network state registers for the indexer that advertises the dialed host and port (housegate, storage RPC or compute RPC port). The indexer generates an ephemeral P-256 key at start and signs, with its signer key, `keccak256("housegate endpoint signer v1\0" || uint64be(chain id) || sha256(SubjectPublicKeyInfo))`; the signature travels in the URI SAN `urn:housegate:endpoint-signer:v1:<chain id>:<0x signature>` (`endpointtls.NewSignerCertificate`). An indexer therefore needs no domain and no CA-issued certificate. `network_state.endpoint_chain_id` is required and must match the certificate. A certificate bound to another signer or chain, an indexer without a registered signer, or an address no indexer advertises is refused. The `source` itself (the bootstrap entry) and a pinned `agent.upstream` stay on host-name verification; with an RPC source, the storage RPC calls to the indexers use the signer check. Env: `HOUSEGATE_NETWORK_STATE_ENDPOINT_VERIFY`, `HOUSEGATE_NETWORK_STATE_ENDPOINT_CHAIN_ID`; flags `-endpoint-verify`, `-endpoint-chain-id`.

```yaml
network_state:
  source: "https://bootstrap.example.com"   # host-name verified
  endpoint_tls: true
  endpoint_verify: signer                   # indexers verified by their registered signer
  endpoint_chain_id: 7892301
```

### `shard`, `health_check`, `pool`, `routing` — Shard & Replicas

Optional; takes priority over the flat `upstream` field. Each proxy instance manages one shard.

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `shard.name` | string | No | `` | Human-readable shard name |
| `shard.replicas` | []Replica | Yes (when `shard` is present) | `[]` | Per-replica `{host, port, weight, is_backup}` |
| `shard.settings` | map[string]string | No | `{}` | Default ClickHouse settings merged into queries for this shard |
| `health_check.interval` | duration | No | `5s` | Active health probe interval |
| `health_check.timeout` | duration | No | `3s` | Per-probe timeout |
| `health_check.failure_threshold` | int | No | `3` | Consecutive failures before marking unhealthy |
| `health_check.recovery_threshold` | int | No | `2` | Consecutive successes before marking healthy again |
| `pool.max_idle` | int | No | `5` | Idle connections per replica |
| `pool.max_open` | int | No | `50` | Max connections per replica |
| `pool.max_lifetime` | duration | No | `1h` | Max age of a pooled connection |
| `pool.max_idle_time` | duration | No | `10m` | Max idle time before close |
| `pool.dial_timeout` | duration | No | `5s` | Per-replica dial timeout |
| `routing.strategy` | string | No | `round-robin` | One of `round-robin`, `random`, `least-conn`, `weighted` |

---

# Part 2 — Running House Gate

There are two ways to run House Gate:

- **Standalone** — the `housegate` binary with a config file (or env / CLI flags). Three runtime modes are inferred from the config.
- **Library** — import `housegate` from your own Go process and call `housegate.New(opts).Run(ctx)`. Same plugin chain; you control dependency injection and lifecycle.

## 1. Standalone Mode

```bash
bazel-bin/cmd/housegate_/housegate -config config.json
# or via Bazel (rebuilds if needed)
bazel run //cmd:housegate -- -config config.json
```

Mode is **inferred from the config**, not a flag:

| Trigger | Mode |
|---------|------|
| `agent.mode: true` | Agent |
| `upstream` or `shard` set (and not agent) | Server (with local CH) |
| neither set | Server (router-only — forwards to peers via NetworkState) |

Press `Ctrl+C` for a graceful shutdown; final stats are printed before exit. On startup the proxy logs its resolved mode and key settings:

```
housegate listening  addr=:9001  mode=server  indexer_id=42
metrics listening    addr=:9091
```

### 1.1 Relay Mode

Server-mode proxy. Terminates client TCP, validates JWS auth, rewrites SQL via the configured rewriter backend (`sql-rewriter` gRPC service or in-process native engine), and forwards to local ClickHouse replicas. **Requires** `network_state.source` and `ckh_manager_config_path`.

Minimal config (no auth, single upstream):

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

With JWS authentication:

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

Shard-aware (per-replica pool + routing):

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

### 1.2 Agent Mode

#### Quick start (user agent)

With only a key and the address of a server-mode House Gate, the agent needs no config file:

```bash
export HOUSEGATE_AGENT_KEY=0xYOUR_PRIVATE_KEY
housegate -agent-upstream 10.0.0.8:9001  # agent mode, listens on 127.0.0.1:9000
clickhouse-client --host 127.0.0.1 --port 9000
```

A key without a config file implies agent mode. `housegate` joins no network by name: without `-agent-upstream`, give the network state with `-state <yaml file or http(s):// RPC URL>` so that the agent discovers its upstream per session ([§Agent auto-discovery](#agent-auto-discovery)), together with `-endpoint-tls`, `-endpoint-verify signer` and `-endpoint-chain-id <id>` as the network needs them ([§network_state](#network_state)). With neither, and no config file, the agent forwards to a server-mode House Gate on this machine, `127.0.0.1:9001`, and says so at start; [configs/local.server-minimal.yaml](configs/local.server-minimal.yaml) is such a server. This default is for a command line only: a config file without `agent.upstream` and without a network state source is refused (`agent.upstream is required, ...`). Two things are refused instead of answered with this machine: a `-listen` or `-metrics-listen` address that would take the agent's own connection (port 9001 on a loopback address or on every address), and `-endpoint-tls`, `-endpoint-verify`, `-endpoint-chain-id` or `-tls-ca-file` without `-state`, because they say how the endpoints of a network are dialed.

To use the Sentio Network, run `sentio-housegate`, the Sentio distribution of House Gate ([github.com/sentioxyz/sentio-network](https://github.com/sentioxyz/sentio-network)): it joins the network by name and includes the storage-integrity module. [docs/user-guide.md](docs/user-guide.md) says where its user guide is.

An interactive `clickhouse-client` prints `Cannot load data for command line suggestions` once at startup: HouseGate refuses `system.completions`, which would list every account's databases, tables and columns. Keyword completion still works; add `-A` to skip the load ([table-reference-hardening.md](docs/table-reference-hardening.md#metadata-tables)).

#### Signing registry mutations

When the host enforces the EIP-712 Databases contract, an agent login alone cannot authorize a registry mutation: `CREATE DATABASE`, `DROP DATABASE`, `CREATE TABLE` in a user database, and `GRANT` / `REVOKE` on a database each need an authorization for that one action, signed by the account the statement runs as (the agent's account, or the owner it acts for with an operator key). The authorization is a comment in front of the statement.

From a shell, `housegate database-authorize` signs one action and prints the prefix. `housegate` knows no network by name, so every run needs `-chain-id`, `-contract` (the Databases proxy) and a chain RPC URL (`-rpc-url` or `HOUSEGATE_CHAIN_RPC_URL`); the helper below adds them. Take the prefix first and send the statement only when signing succeeded, with nothing between the two; a statement sent without its prefix is refused, and still costs a query:

```bash
export HOUSEGATE_AGENT_KEY="$(cat ~/.config/housegate/agent.key)"   # the account that owns and pays
chain_id=1                                                # the chain of the network's Databases contract
databases=0x1111111111111111111111111111111111111111     # the Databases proxy on that chain
rpc=https://rpc.example.com                               # a chain RPC you trust
# The action comes first, the flags after it.
sign() { housegate database-authorize "$@" -chain-id "$chain_id" -contract "$databases" -rpc-url "$rpc"; }
ch()   { clickhouse-client --host 127.0.0.1 --port 9000 "$@"; }       # reads the statement from stdin

p="$(sign create-database -database demo -max-fee 10000000000000)" &&
  printf '%s' "${p}CREATE DATABASE demo" | ch
# For a database that exists, select it, so that the session is on the indexer that hosts it.
p="$(sign create-table -database demo -table events -max-fee 10000000000000)" &&
  printf '%s' "${p}CREATE TABLE demo.events (id UInt64) ENGINE = MergeTree ORDER BY id" | ch --database demo
# On a network and an indexer that support per-table storage integrity:
p="$(sign create-table -database demo -table verified -table-type user_si -max-fee 10000000000000)" &&
  printf '%s' "${p}CREATE TABLE demo.verified (id UInt64) ENGINE = MergeTree ORDER BY id" | ch --database demo
p="$(sign grant -database demo -grantee 0x2222222222222222222222222222222222222222 -privileges read)" &&
  printf '%s' "${p}GRANT SELECT ON demo.* TO \`0x2222222222222222222222222222222222222222\`" | ch --database demo
p="$(sign revoke -database demo -grantee 0x2222222222222222222222222222222222222222 -privileges read)" &&
  printf '%s' "${p}REVOKE SELECT ON demo.* FROM \`0x2222222222222222222222222222222222222222\`" | ch --database demo
# Everyone may read: -public, and the zero address with all its 40 digits in the statement.
p="$(sign grant -database demo -public -privileges read)" &&
  printf '%s' "${p}GRANT SELECT ON demo.* TO \`0x0000000000000000000000000000000000000000\`" | ch --database demo
p="$(sign drop-database -database demo)" &&
  printf '%s' "${p}DROP DATABASE demo" | ch --database demo
```

- After the network's activation block, omitting `-table-type` or using `-table-type user` creates an ordinary user table. Older clients sign the same `user` authorization. Ordinary tables have no storage-integrity guarantee or replication by SI members. Existing tables keep their original policy.
- Use `-table-type user_si` to request storage integrity. The command signs that exact type and emits a `/*sentio-dba:user_si:0x…*/ ` prefix. Keep the prefix and SQL together. The host rejects a substituted type, an unsupported schema, an unavailable indexer or an inactive network. Wait for the table to become active before submitting signed writes. Changing the type requires dropping and recreating the table.
- `-max-fee` is required for the two creations and is the most the creation may cost, in token base units (10^18 to a token; the example's `10000000000000` is 0.00001). The charge is the network's current price for the creation, taken from the account's Billing balance. A price above the cap refuses the statement; for a new database, a cap below the price of every indexer reads as no indexer being available. It caps nothing else: every statement is also charged as a query, as always.
- Permissions are three bits per database and account, not ClickHouse privileges. `-privileges` is `read`, `write`, `admin` or a comma-separated list, and has to be the union of what the statement's privileges stand for: `SELECT`, `SHOW ...`, `EXISTS` and `dictGet` are read; `INSERT`, `ALTER UPDATE`, `ALTER DELETE`, `OPTIMIZE` and `TRUNCATE` are write; `CREATE TABLE`, `DROP TABLE`, `RENAME TABLE` and the other privileges that begin with `CREATE`, `DROP`, `RENAME` or `ALTER` followed by what they act on are admin; `ALL` is all three. Name a privilege in full: a bare `CREATE`, `DROP` or `ALTER` stands for none of the three and is refused. Write includes reading, and creating and dropping tables, so `GRANT INSERT` gives more than inserts, and revoking read from an account that keeps write takes nothing away. `-public` in place of `-grantee` signs for everyone (read only); the statement then names the zero address as the grantee, written out as in the example.
- A new database name starts with a letter and has letters, digits and single underscores between them, 63 characters at most. The command refuses to sign for another one.
- A prefix is good for one statement and for `-expires` (2 minutes by default, 10 seconds to 10 minutes), and it is a bearer authorization until then: keep it out of logs, and pass the statement on stdin as above, not as an argument, which a process listing shows. It ends with one space, which belongs to it: the shell's `$(...)` keeps it, a tool that trims whitespace does not. The signature covers the database's current nonce, so sign right before sending, one action per database at a time, and after an uncertain outcome look at the state on chain before signing again.
- The key is read from `-key-file`, else `HOUSEGATE_DATABASE_KEY`, else `HOUSEGATE_AGENT_KEY`; never pass it as an argument. With an operator key the agent signs the query and the owner's key signs here: give it with `-key-file`, which keeps it out of the environment of the shell, and the command refuses the agent's key when `HOUSEGATE_AGENT_OWNER` names another account. No flag is given twice.
- `-chain-id` and `-contract` are the chain id and the Databases proxy that are signed for, and `-rpc-url` (also `HOUSEGATE_CHAIN_RPC_URL`) names the chain RPC. All three are required. A `-network` name (also `HOUSEGATE_NETWORK`) can stand for them only in a distribution that pins networks; `housegate` pins none, so a name without `-chain-id` and `-contract` is refused. The RPC cannot change what is signed for, but it supplies the nonce: a wrong one yields a prefix that the host refuses now, and one for the next nonce would become good once another action of the database went through. Use an endpoint you trust.
- The contract behind the proxy has to take signed actions. On a network whose contracts are older the command stops with `read database nonce: execution reverted`.
- `clickhouse-client` sends the comment as it is. Another client has to keep it in front of the statement unchanged; the host refuses the statement otherwise.

An embedding server that accepts these authorizations must register a `commitgate.DatabaseAuthorizer` for each supported action, including legacy actions, and enable rewrite. The observer must verify the exact signed action with the contract. Registration alone cannot verify a signature. Register the authorizer after validation observers. The executing server refuses a prefix without that observer. An authenticated router with no local upstream, shard, injected cluster or injected rewriter forwards the signed SQL intact, including when the client has not selected a database. The execution host authenticates the packet again.

A Go client can use [pkg/databaseauth](pkg/databaseauth/authorization.go) directly to approve one action locally before sending its SQL through the agent. Pin the chain ID and Databases **proxy** address from a trusted deployment. Supply an authenticated Ethereum RPC client, a context with a timeout, and the effective account's secp256k1 key. In operator mode the owner signs the action and the operator signs the query JWS.

```go
req := databaseauth.Request{
    ChainID: chainID, Contract: databasesProxy,
    Action: databaseauth.CreateDatabase, Database: "demo",
    MaxFee: approvedTokenBaseUnits, Deadline: time.Now().Add(time.Minute),
}
prefix, err := req.SignPrefix(ctx, ethClient, ownerKey)
if err != nil {
    return err
}
return conn.Exec(ctx, prefix+"CREATE DATABASE demo")
```

The helper checks the RPC chain ID and reads `databaseNonce(databaseId)`. Choose an explicit fee cap for `CreateDatabase` and `CreateTable` (set `Table` to the logical table name, type `user`). For `DeleteDatabase`, `Grant` and `Revoke`, pass `big.NewInt(0)`. A permission change targets one database and one grantee with combined `Bits` (Read 1, Write 2, Admin 4). To authorize public Read, set `PublicRead: true`, a zero grantee and `Bits: 1`. For existing databases connect to the hosting indexer, for example by opening the connection with the target database selected.

Approve the typed action locally. Never sign parameters provided by an untrusted RPC peer. The EIP-712 signature covers the registry action, including the fee cap, and the agent JWS covers the SQL including the leading comment. Use a client that preserves this prefix verbatim and a verified TLS connection. Treat the prefix as a bearer authorization until confirmed or expired, keep it out of logs and query history, and serialize submissions per database. After an uncertain outcome, check chain state before signing again. The helper allows at most ten minutes to expiry.

#### Configured agent

No local ClickHouse — every query is signed with `agent.private_key_hex` and forwarded to a relay-mode proxy at `agent.upstream`. Server-side features (rewriting, shard routing) are disabled.

Config-file form:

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

Agent can also start without a config file, via CLI flags or env vars:

```bash
# CLI flags
bazel-bin/cmd/housegate_/housegate \
  -agent -agent-upstream 10.0.0.8:9001 \
  -agent-key 0xYOUR_PRIVATE_KEY_HERE -listen :9001

# Env vars (recommended for secrets)
HOUSEGATE_AGENT=true \
HOUSEGATE_AGENT_UPSTREAM=10.0.0.8:9001 \
HOUSEGATE_AGENT_KEY=0xYOUR_PRIVATE_KEY_HERE \
HOUSEGATE_LISTEN=:9001 \
bazel-bin/cmd/housegate_/housegate

# Mixed (env for secret, flags for routing)
HOUSEGATE_AGENT_KEY=0xYOUR_PRIVATE_KEY_HERE \
bazel-bin/cmd/housegate_/housegate -agent -agent-upstream 10.0.0.8:9001
```

> **Changed default.** A flag-only or env-only agent with no config file now listens on `127.0.0.1:9000` (it was `:9001`), because the quickstart keeps `clickhouse-client` on its default port and loopback. The "Mixed" example above therefore listens on `127.0.0.1:9000`; pass `-listen :9001` (or set `HOUSEGATE_LISTEN`) to keep the old address. With a config file, `listen` is unchanged.

> **Security:** CLI flags are visible in process listings (`ps`, `/proc`). Always prefer `HOUSEGATE_AGENT_KEY` or a config file for the private key.

Override priority (highest → lowest): CLI flags → env vars → config file → built-in defaults.

All CLI flags:

| Flag | Default | Description |
|------|---------|-------------|
| `-agent` | `false` | Enable agent mode (overrides `agent.mode`) |
| `-agent-upstream` | (empty; `127.0.0.1:9001` for an agent without a config file, a network and `-state`) | Server-side proxy address |
| `-agent-upstream-tls` | `false` | Dial `-agent-upstream` over TLS (also `HOUSEGATE_AGENT_UPSTREAM_TLS`, config `agent.upstream_tls`) |
| `-endpoint-tls` | (unset) | The network's advertised endpoints speak TLS (config `network_state.endpoint_tls`, see [§network_state](#network_state)); wins over a `-network` preset |
| `-tls-ca-file` | (empty) | PEM CA bundle replacing the system roots for TLS endpoints (config `network_state.tls_ca_file`) |
| `-endpoint-verify` | (empty: `hostname`) | `signer` verifies advertised endpoints by the indexer's registered signer (config `network_state.endpoint_verify`) |
| `-endpoint-chain-id` | `0` | Chain id the indexers' endpoint certificates are bound to, required with `-endpoint-verify signer` (config `network_state.endpoint_chain_id`) |
| `-agent-key` | (empty) | Ethereum private key for JWS signing |
| `-agent-owner` | (empty) | Billed owner when `-agent-key` is an operator key (also `HOUSEGATE_AGENT_OWNER`) |
| `-state` | (empty) | Network-state source: a YAML file or an `http(s)://` RPC URL (also `HOUSEGATE_NETWORK_STATE_SOURCE`, config `network_state.source`, see [§network_state](#network_state)) |
| `-network` | (empty) | Agent network preset (also `HOUSEGATE_NETWORK`). `housegate` knows no network and refuses a name (`unknown -network "<name>": this program knows no network`); a distribution adds presets and a default with `cli.App.Presets` and `cli.App.DefaultNetwork`. A preset sets `network_state.source` unless it is configured (`-state` / `HOUSEGATE_NETWORK_STATE_SOURCE` win over it), `network_state.endpoint_tls` unless it is configured, and `endpoint_verify` / `endpoint_chain_id` when TLS is on and neither is configured |
| `-listen` | `127.0.0.1:9000` in agent mode without a config file, else `:9001` | Proxy listen address |
| `-metrics-listen` | `:9091` | Prometheus metrics address |
| `-dial-timeout` | `5s` | Upstream dial timeout |
| `-idle-timeout` | `5m` | Connection idle timeout |
| `-log-queries` | `true` | Log SQL query content |
| `-config` | (empty) | Path to JSON/YAML config (also `HOUSEGATE_CONFIG`); age-encrypted accepted |

### 1.3 Router-Only Server

A server-mode housegate with **no local ClickHouse** (no `shard`, no `upstream`). Every session is forwarded to a peer relay discovered via `NetworkState`. The role the legacy "forwarding-only" mode used to play, now expressed as a sub-shape of server mode. **Requires** `network_state.source`; rewriter / ckh-manager are not needed and the SQL rewriter is auto-disabled in this configuration.

```json
{
  "listen": ":9001",
  "metrics_listen": ":9091",
  "network_state": { "source": "redis.internal:6379" }
}
```

The dialer falls through to a random peer with a non-zero `ClickhouseProxyPort` from `RetrieveAllIndexerInfos()` and excludes itself (`selfListenPort` + `isLocalAddress` check). On dial failure it retries up to three peers before erroring back to the client. If a agent's USE picks a different host, the receiving router-only server pivots the session via the forward-decision plugin just like any other server-mode proxy — see [Part 3](#part-3--how-multi-proxy-routing-works).

## 2. Library Mode

Embed House Gate inside another Go process. Same plugin chain as standalone — the binary is just a thin shell over this API.

```go
import (
    "context"

    "github.com/housegate/housegate"
    "github.com/housegate/housegate/pkg/config"
)

cfg := /* your *config.Config — load from file or build programmatically */

p, err := housegate.New(housegate.Options{
    Config: cfg,

    // Optional: report which indexer this proxy represents. Resolved
    // lazily on every Proxy.IndexerId() call so a host that learns
    // the id post-startup can update without rebuilding.
    GetIndexerId: func() uint64 { return myIndexerRegistry.Id() },

    // Optional: dependency overrides. Any non-nil value is used
    // verbatim (the caller owns its lifetime). Nil → New builds it
    // from Config and tears it down when Run returns.
    //
    //   NetworkState          registry.Registry
    //   Validator             auth.Validator
    //   Rewriter              rewriter.Factory
    //   CredProvider          credentials.CredentialProvider
    //   Signer                auth.Signer
    //   UsageClient           billing.UsageClient
    //   IndexingUsageReporter billing.IndexingUsageReporter
    //   Cluster               cluster.Cluster
    //   CommitGateObservers   []commitgate.Observer
    //   RedisClients          map[string]*redis.Client
    //   Logger                *slog.Logger  // any slog.Logger; nil → pkg/log default

    // Optional: the modules of this process (pkg/module). Nil → none.
    //
    //   Modules               []housegate.Module
})
if err != nil { return err }

// Blocks until ctx is cancelled or the listener errors.
if err := p.Run(ctx); err != nil { return err }

// Or supply your own listener (TLS-wrap, ":0" port-binding, unix sockets):
// err := p.RunWith(ctx, ln)
```

The `Proxy` interface:

| Method | Description |
|--------|-------------|
| `Run(ctx) error` | Bind `cfg.Listen`, serve until `ctx` cancels or the listener errors. Resource teardown happens before the call returns. |
| `RunWith(ctx, ln) error` | Like `Run` but the caller owns the listener. |
| `Addr() net.Addr` | Bound listener address; nil before Run/RunWith has bound, stable thereafter. |
| `IndexerId() uint64` | Resolves the `GetIndexerId` getter on every call (returns 0 when no getter was supplied). |
| `MetricsRegistry() *prometheus.Registry` | The registry with the proxy's own collector (ClickHouse, host and Go runtime series), or nil when collection is off or in agent mode. A host gathers it together with the default registry to serve `/metrics`, as the standalone binary does. |

**Ownership rules.** Any dep you pass in (non-nil field on `Options`) is yours to close after `Run` returns. Anything `New` built from the config is closed by the proxy itself in reverse construction order. There is no separate `Close` method — `Run` / `RunWith` is the lifecycle scope.

**Modules.** Optional parts of the proxy are modules: a host passes them in `housegate.Options.Modules`, and [pkg/module](pkg/module/module.go) defines the interface. The storage-integrity module is the Go package `github.com/sentioxyz/sentio-network/si/simodule`. Without it `New` refuses a configuration that asks for storage integrity, with an error that names the setting and that package.

Use cases that benefit from library mode:
- Embedding House Gate inside a larger service that already has a Redis pool, network-state mirror, or credential provider you'd like to reuse.
- Tests that need a `:0`-port proxy with bespoke fakes for `Validator` / `NetworkState` / `Rewriter`.
- Hosts with a non-static indexer id (registered on-chain at runtime) — wire `GetIndexerId` to the registry.

See the design spec at `2026-04-26-cmd-library-mode-design` (internal design doc) for lifecycle and ownership details.

## 3. Your Own Distribution

`pkg/cli` is the whole command line of the standalone binary: flags, environment variables, config file, subcommands, log output, metrics server and signals. A `main` package in your own repository can build a housegate with other modules, flags, agent networks and version text. [cmd/](cmd/main.go) is the smallest such program, and `sentio-housegate` is a distribution built this way.

```go
package main

import (
	"errors"
	"flag"
	"os"

	"github.com/housegate/housegate/pkg/cli"
	"github.com/housegate/housegate/pkg/config"
	"github.com/housegate/housegate/pkg/version"
)

func main() {
	os.Exit(cli.Main(cli.App{
		Name:       "my-housegate",
		Extensions: []cli.Extension{&ownerFlag{}},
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

An `Extension` adds flags, can set options of an agent from them (`Quickstart`), and can refuse a configuration that the program cannot run (`ValidateStandalone`). Modules go into `App.Modules` (`[]housegate.Module`), usually each with the extension that has its flags. Flags that another package registers on the global `flag.CommandLine` are not parsed; an extension registers those that you want.

`cli.Main` returns the exit code: 0 after a normal end, 2 for arguments that cannot be parsed, 1 for every other error. Tests can call `cli.Run(ctx, app, args)`, which returns the error instead. It reads the environment of the process and changes the default logger, so run one at a time. A module that needs the value of a flag shares a pointer with the extension: `App.Modules` is built before the flags are parsed, and the module's `BeginServer` or `BeginAgent` runs after that.

---

# Part 3 — How Multi-Proxy Routing Works

A production deployment runs many server-mode housegates side by side, one per indexer. A agent's `clickhouse-client` may issue `USE tenantB` where `tenantB` is hosted on a *different* server-mode proxy than the one the agent is currently talking to. The proxy network resolves this transparently. Full design: `2026-04-28-two-port-server-mode` (internal design doc).

## Topology overview

```
                     network_state (yaml file or Redis statemirror)
                              │
                              │  reads: indexer_infos, database_infos,
                              │         database_permissions
                              ▼
   ┌──────────────────────────────────────────────────────────────────────┐
   │                                                                      │
   │  agent (client side)                                               │
   │   • signs every query JWS with agent.private_key_hex               │
   │   • picks a server-mode peer per session via Selector (auto-disco)   │
   │     OR uses pinned agent.upstream                                  │
   │                                                                      │
   └────────────┬─────────────────────────────────────────────────────────┘
                │  ClientHello + JWS in password
                ▼
   ┌────────────────────────────────────┐         ┌────────────────────────────┐
   │ server-mode proxy A                │         │ server-mode proxy B        │
   │                                    │         │                            │
   │  external port  :9001 ─┐           │         │  external port  :9001      │
   │   • Stripper           │           │         │  internal port  :9101      │
   │   • credential         │           │         │   (peer-only)              │
   │   • auth (JWS)         │           │         │                            │
   │   • forward-decision   │           │         │                            │
   │   • rewrite, …         │           │         │                            │
   │                        │           │         │                            │
   │  internal port  :9101  │           │         │                            │
   │   (peer-only,          │           │         │                            │
   │    __peer__ login      │           │         │                            │
   │    required)           │           │         │                            │
   │                        │           │         │                            │
   │   ClickHouse A ◄───────┘           │         │   ClickHouse B             │
   └─────────────────┬──────────────────┘         └────────────────────────────┘
                     │  USE tenantB  →  forward.Plugin sees tenantB lives on B
                     │
                     ▼
                Session.RebindToPeer(B:internal)
                ── re-handshake with __peer__ envelope + relay JWS ──►
                                                              │
                                                              ▼
                                            B's internal port validates the
                                            __peer__ login → IsPeerTrusted;
                                            auth + rewrite skip; rest runs.
```

The architectural invariant: **a ClickHouse instance only ever opens TCP to its co-located housegate.** Cross-shard `remote()` clauses always loop through the local housegate first; the network-layer ACL (firewall / SG) hard-blocks CH from reaching any other housegate or any peer's internal port.

## Two listeners per server (external / internal)

When `internal_listen` is set, [`buildServer`](build.go) binds a second `*proxy.Server` on that address. The second listener installs a `PreflagSession` callback that stamps every accepted session with `IsInternalPort=true` *before* OnHello fires. That mark grants nothing: `credential.Plugin` refuses any hello on the internal port that is not a valid `__peer__` login, and only that validated login sets `IsPeerTrusted`, after which peer-trust-aware plugins (auth, rewrite, commitgate) skip themselves. Both listeners share the same plugin set; only the pre-flag changes.

| Aspect | external port (`listen`) | internal port (`internal_listen`) |
|---|---|---|
| Accepted dialers | agents, local CH `remote()` loopbacks | peer housegates only (firewall-enforced) |
| Pre-flagged session state | none | `IsInternalPort = true` (no trust until the `__peer__` login validates) |
| `__route__` envelope | accepted (loopback path) | **rejected** by `routeplugin.Stripper` to prevent forwarding loops |
| `__peer__` envelope | accepted when present | **required** (validates the dialing peer's JWS; a plain hello is refused) |
| `auth` plugin | runs (validates agent JWS) | skipped (`PeerTrustAware.RunOnPeerTrust=false`) |
| `forward-decision` | runs | does not apply (internal port never forwards onward) |
| `rewrite`, `commitgate` | run | skipped (peer-trust opt-out) |
| `metrics`, `usage`, `concurrency`, `sessionstate` | run | run |

The internal port requires and validates the `__peer__` JWS even though the network layer should already isolate it: reaching the port proves nothing, and the JWS is the only proof that the caller is a registered indexer. It also names the peer for audit and metrics tagging.

## Forward-decision plugin

[`pkg/plugins/forward/`](pkg/plugins/forward/) runs on the external-port chain only. Two firing points:

**OnHello.** Looks up `hello.Database` in NetworkState. If the database lives on a peer indexer, calls `Session.RebindToPeer(peer:internal)` — replays the hello against the new upstream with a freshly-signed `__peer__` handshake, caches the peer's ServerHello so the relay echoes it to the client. Sets `IsForwarding=true`. If `hello.Database == ""`, defers; the first `USE` re-decides. If the database is unknown, replies with synthetic `Code: 81 Database doesn't exist`.

**OnQuery (USE detection).** A narrow regex (`^\s*USE\s+(\S+)\s*;?\s*$`, case-insensitive) catches standalone `USE <name>`. If the new database resolves to a different peer than the current upstream, fires `RebindToPeer` again before forwarding the USE packet. The atomic upstream-codec swap (`atomic.Pointer[chproto.Codec]` in `Session`) keeps the relay's read/write goroutines race-free; both `clientToUpstream` and `upstreamToClient` re-fetch the upstream pointer on each cycle and tolerate a swap mid-stream.

Cross-DB SQL inside a single statement (`tenant1.x JOIN tenant2.y`) is **not** re-routed at the session level — that flows through the SQL rewriter's per-clause `remote()` path described below.

The `ForwardAware` marker mirrors `PeerTrustAware` (default-on, opt-out). Plugins that should fire on the *originating* proxy regardless of forwarding (auth, metrics, concurrency, usage, sessionstate, credential) keep firing; plugins that belong to the *host* proxy (rewrite, commitgate) implement `RunOnForward()=false`.

## Agent auto-discovery

When `agent.upstream` is empty, [`pkg/plugins/agent.Selector`](pkg/plugins/agent/upstream_select.go) picks a server-mode peer per session against `network_state.source`.

**The session's database decides first.** A session that opens with a database selected (`clickhouse-client --database <db>`) is dialed to the indexer that hosts that database. The account's permissions are not consulted for this: a database it may read through a grant to everyone is reached too, and a session its host will refuse is refused by the host. On a network whose servers trust no indexer signer, and so accept no session relayed by another indexer, this is the only way to the right host: a session that lands elsewhere is not moved by the server. A database created a moment ago is known to the network state a few seconds later; until then a session that selects it is picked by the tiers below and may land elsewhere.

**A later `USE <db>` moves the session** when another indexer hosts the database. The agent connects to that indexer, runs the `USE` there, and moves the session once the indexer has accepted it; the connection to the previous indexer is then closed. When that fails, only the `USE` fails and the session goes on where it was, in the database it was in:

- The host refuses the `USE`, because the account has no access, say: the client gets the host's own error.
- The network state cannot be asked, or the host is unknown, advertises no HouseGate address, cannot be reached, or cannot take the session over because its ClickHouse is older, or in another timezone, than the one the client connected to: code 210, with the reason.
- The session may hold something that only its current server has: a `SET`, a temporary table, a transaction, a `BACKUP` (one `TO Memory(...)` stays in the session), or the effect of a statement the agent does not follow, such as `USE DATABASE <db>`, or does not know. Code 392, with the advice to reconnect with `--database <db>`. A statement that failed counts too when ClickHouse may have kept part of it: the settings of a `SET` before the one that failed, the temporary table of a `CREATE ... AS SELECT` or of a `RESTORE`, or what the other statements of a `PARALLEL WITH` did.

The current indexer answers a `USE` of a database the network state does not host. It also answers, in place of code 210, a `USE` of the database that the session is in already, unless the session may hold such state or the host got the `USE` and its answer was lost: a replica may be serving the session while the host is down. A statement that names a table of another database (`SELECT ... FROM db2.t`) does not move the session: on a network whose servers trust no indexer signer it fails when that database is on another indexer, so `USE` the database first.

Without a database, or with a name the network state does not host (a database created a moment ago or being deleted, `default`, `system`), the two tiers decide. A lookup that fails does not: when the network state cannot be asked, or the host of the database is unknown or advertises no HouseGate address, the session is refused with `agent select upstream: resolve the indexer hosting database <db>: ...` instead of being sent to an indexer that cannot serve it.

```
routing_account = lower(agent.owner) when set, otherwise derive_address(agent.private_key_hex)
perms           = NetworkState.RetrieveDatabasePermissions(routing_account)

permissioned = indexers hosting at least one DB in `perms` AND with a non-zero ClickhouseProxyPort
bound        = any indexer with a non-zero ClickhouseProxyPort

switch {
case len(permissioned) > 0:  pick = random(permissioned)            // normal path
case len(bound) > 0:         pick = random(bound); IsBootstrap=true // see below
default:                     return error("no bound indexers")
}
```

**Bootstrap fallback.** A brand-new account has no permissions on any database — by construction, because they haven't created one yet. Failing the connection at dial time would lock new users out of `CREATE DATABASE` (chicken-and-egg). When `permissioned` is empty but `bound` is non-empty, the Selector picks a random bound indexer anyway; their first `CREATE DATABASE` lands there, `commitgate` registers the new DB in NetworkState, and subsequent sessions resolve correctly.

The owner/signer choice affects routing only: query JWS tokens are always signed by `agent.private_key_hex`, and `agent.owner` remains the billed payer carried on the wire. The bootstrap path emits a warn log and increments the `clickhouse_proxy_agent_bootstrap_fallback_total` Prometheus counter so operators can spot routing accounts that should not be in the bootstrap path.

Random selection across the chosen tier balances load and gives free failover (the next session re-rolls). An account whose databases are on more than one indexer therefore starts on any of them without a database selected, and its first `USE` takes the session to the right one. A pinned `agent.upstream` still works as an explicit override: routing is then fixed to it, no upstream is discovered, and a `USE` does not move the session.

**Read failover.** Except for a `USE`, the agent of `housegate` does not move a session to another upstream once it has chosen one. A module can add an upstream failover (`AgentContribution.UpstreamFailover` in [pkg/module](pkg/module/module.go)) to an agent without a pinned `agent.upstream`: the relay then replays the hello and one `SELECT` or `WITH` on a host the module names, when the upstream refuses that read as its first packet or cannot be reached. Only a session that has issued nothing but `SELECT`, `WITH` and `USE`, without external-table data, is eligible; a query fails over at most once and never after a packet of its answer reached the client. Each failover counts in `clickhouse_proxy_agent_replica_failovers_total{reason}`, and `clickhouse_proxy_agent_replica_failover_exhausted_total{reason}` counts those no candidate served. The storage-integrity module uses this for its replica reads.

## Cross-shard `remote()` envelopes

When the SQL rewriter emits a `remote()` clause for a logical DB hosted by a peer, the connection from the local CH back through housegate carries two prefixed values nested in the user/password fields:

- **`user`**: `__route__|<peer-addr>|__peer__|<self-address>` — the route envelope is peeled by the local proxy's `routeplugin.Stripper` on the loopback hop, then forwards the connection to `<peer-addr>` (typically the peer's internal port). The peer envelope rides through to be validated downstream.
- **`password`**: a peer-relay JWS signed by the relay private key with audience = peer's indexer-id. Once the receiving proxy's `credential.Plugin` validates the JWS, `IsPeerTrusted=true` and the chain skips auth + rewrite via `PeerTrustAware`.

Both envelopes share the `|` delimiter convention ([pkg/route](pkg/route/), [pkg/peer](pkg/peer/)). The two markers compose: a routed *and* peer-trusted session applies the route filter first, then the peer-trust filter on the survivors. Implementation in [pkg/rewriter/sentio.go](pkg/rewriter/sentio.go) (`buildSentioTableMappings`, `buildRemoteUpstreams`).

This is the per-clause cross-shard mechanism; the per-session forward-decision plugin (above) is the per-session counterpart for sessions whose entire scope is one remote logical DB.
