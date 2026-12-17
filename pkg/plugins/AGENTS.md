# PLUGINS GUIDE

## OVERVIEW
Each subdirectory is one plugin package plus its config and tests. The manifests in `manifest.go` own production ordering and `build.go` registers the plugins, except the storage-integrity ones, which `storageIntegrityModule` in `storage_integrity_runtime.go` contributes through `pkg/module`; plugins should stay leaf-level and avoid importing `pkg/proxy`.

## STRUCTURE
```
pkg/plugins/
|-- agent/          # agent-mode query signing, driver/payer settings, upstream Selector and replica read failover
|-- auth/           # SQL-bound JWS auth
|-- commitgate/     # DDL/DCL observer gate
|-- concurrency/    # per-query/session quota acquisition and release
|-- credential/     # upstream credential replacement and __peer__ validation
|-- forward/        # session-level peer rebind on hello / USE; replica-served databases stay local
|-- indexing_usage/ # INSERT usage reporting
|-- lthash/         # raw ClientData LtHash MVP observer
|-- materialize/    # agent-side nondeterministic SQL materialization
|-- metrics/        # plugin-chain metrics adapter
|-- rewrite/        # per-session SQL rewriter plugin
|-- route/          # __route__ stripper and signer
|-- sessionstate/   # OnHello capture of the logical ClientHello database
|-- sireserved/     # privileged and peer-loopback SI reserved-name/placeholder guard
|-- sistatement/    # agent-side signed SI INSERT lane and successful-USE tracking
|-- sisnapshotquery/ # agent-side signed INSERT ... SELECT preparation (default-off, injection-only ports)
|-- sitablestate/   # server-side SI table-status gate: Pending/Refused/Gone/Replica refusals and in-flight replica reads (spec 2026-09-24 §7, 2026-10-14 §11)
|-- storageintegrity/ # server-side signed SI ingress, admission and the per-account write quota
`-- usage/          # query billing usage reporting
```

## WHERE TO LOOK
| Task | Location | Notes |
|------|----------|-------|
| Hook interfaces and filters | `../plugin/` | `RouteAware`, `PeerTrustAware`, `ForwardAware`, hook dispatch. |
| Production ordering | `../../manifest.go` | `serverManifest` / `agentManifest` list the plugin names of each event in run order. |
| Plugin registration | `../../build.go` | Add a `plugin.Registration` with every event the plugin joins after package-local code is ready. A storage-integrity plugin is registered in `../../storage_integrity_runtime.go` instead, and its name is in the module slots of `../../manifest.go`. |
| New plugin template | `../../.claude/skills/add-housegate-plugin/SKILL.md` | Skim before adding to the chain. |
| SQL metadata source | `rewrite/`, `../../pkg/rewriter/` | Ordinary policy consumes `QueryContext`; the narrow text-inspection exceptions are listed below. |
| SI INSERT identity | `sistatement/`, `storageintegrity/`, `../storageintegrity/` | Agent and ingress share INSERT-target helpers; the agent also parses column lists, and only payload-local Native INSERTs are statement-signed. With `storage_integrity.agent.inline_values` enabled, `sistatement` additionally admits the 26.x full-text inline `INSERT ... VALUES` shape: it closes the rows lexically (`../storageintegrity` `ValuesClosure`), evaluates them once through the tenant's ClickHouse on a dedicated upstream connection, installs a `SynthesizedInsert` plan and signs the encoded Native payload. |
| Agent replica read failover | `../sinetwork/replica_failover.go`, `../proxy/relay_replica_failover.go`, `../plugin/upstream_failover.go` | The relay decides when a session may fail over (hello, or an eligible read's first answer) and replays it; `sinetwork.ReplicaFailover` names the candidates and classifies the failure. The port lives in `../plugin/` so the policy never imports `pkg/proxy` (spec 2026-10-14 §11, Plan S3-C4 K46). |
| Agent USE state | `sistatement/` | Strictly parses standalone USE candidates and commits the database only after upstream success; USE is not statement-signed and server ingress does not use this parser. |
| Snapshot-query agent lane | `sisnapshotquery/` | OnQuery installs an async AgentPrepare plan; classification is local, analysis/reservation/catalog/journal are injected ports; nothing wires it in build.go. |
| Other USE routing/state | `forward/`, `rewrite/`, `../../pkg/rewriter/` | `forward.matchUse` delegates to shared fail-open `ParseUseDatabase`; `sentioRewriter` uses backend classification plus a known-physical fallback to mirror state. With `forward.Plugin.LocalServing`, a hello or standalone USE of a replica-served database stays local and marks the session, which gets the retryable 733 reconnect refusal once serving ends (spec 2026-10-14 §11). |
| SI metadata cross-check | `storageintegrity/plugin.go` | Enabled ingress independently classifies INSERT/UPDATE/DELETE/ALTER/read-like text shapes and rejects backend metadata mismatches. |
| SI operator-bypass guard | `sireserved/` | Parser-free, fail-closed scan for reserved tokens, Identifier placeholders, and local-catalog/foreign-connector object carriers on maintenance/platform-operator sessions; on peer-trusted, non-forwarded `remote()` loopbacks it refuses with 392 every reserved-name or `_hg_row_id` mention, string literals included, every Identifier placeholder and every unscannable statement on the decoding `PeerScanOptions` scan, and every object-carrier callable called with a computed argument (spec 2026-10-14 §14; Plan S3-C4 K48). Its lexical model covers every span a name can hide in — `'…'`, `` `…` ``, `"…"`, `--`, `#`, `#!`, `//`, nested `/* */` and ClickHouse heredocs (`$$…$$` / `$tag$…$tag$`) — and refuses a `$` that opens no well-formed heredoc. |
| DDL/DCL gates | `commitgate/` | Observers may abort with synthetic success. |
| Raw INSERT body observation | `lthash/` | Only registered `DataPlugin`; compressed blocks are out of MVP scope. |

## CONVENTIONS
- Default route behavior is skip; implement `RouteAware.RunOnRouted() == true` only for plugins that must run on routed proxy-to-proxy sessions.
- Default peer-trust behavior is run; auth, forward, rewrite, sitablestate, indexing usage, commitgate, and storage-integrity ingress opt out where applying them again would violate the ownership boundary. `IsForwardedFromPeer` explicitly overrides this filter because the receiving host then owns the original client SQL.
- Forwarded sessions keep origin-side plugins such as auth, usage, concurrency, sessionstate, credential, and metrics; rewrite, sitablestate, indexing usage, commitgate, and storage-integrity ingress opt out so the receiving host owns that work on its own session.
- In agent mode, enabled materialization runs before `sistatement`, which runs before the agent signer, so both statement and query tokens bind the same final SQL. Materializer construction is startup fail-fast, while individual plugin calls remain fail-open; the inline VALUES lane is the exception, treating a missing or failed materialization outcome (`plugin.ValuesKeyMaterialized`) as a rejection.
- For ordinary non-bypass queries, any configured SI table surface makes rewrite fail closed on unavailable classification or contract mismatch. Maintenance/platform sessions bypass rewrite; routed sessions, `remote()`-style peer-trusted sessions, and origin-side forwarding pivots filter it out. `IsForwardedFromPeer` is the explicit host-ownership override that keeps rewrite eligible on the receiving proxy. Only when `storage_integrity.ingress.enabled` is true is signed ingress wired after rewrite to validate and capture exact INSERT payloads; it follows the same routing/peer/forward ownership filters and no-ops unless rewrite metadata marks an SI table. With ingress disabled, ordinary SI INSERT is rejected during rewrite and the SI surface remains read-only.
- `sireserved` is the deliberate parser-free exception for maintenance/platform-operator sessions that bypass rewrite. It ignores comments but treats literals as identifier-bearing surfaces, rejects all backslash-bearing literals/quoted identifiers and `{name:Identifier}` placeholders independent of parameter transport, and rejects the known local-catalog and foreign-connector carrier callable family independent of arguments. Its span model includes ClickHouse heredocs: a heredoc body is blanked from the executable surface and written verbatim to the literal surface (blanking it from both would turn `merge($$hg_safe$$, …)`, refused today, into a bypass), heredoc bodies are exempt from the backslash refusal because ClickHouse applies no escape processing inside them, the tag charset is a deliberate strict subset of the grammar's, and a `$` opening no well-formed heredoc is refused rather than copied through (Spec N D1). It opts into forward/peer filters and returns immediately for ordinary and forwarded-from-peer sessions; preserve that D6 boundary. Peer-trusted, non-forwarded sessions (rewriter `remote()` loopbacks) get the peer rules instead (spec 2026-10-14 §14): the decoding `PeerScanOptions` scan shared with `sipeerguard` (never the strict privileged scan, which refuses the backslash-bearing aliases ClickHouse emits), the mention rule over literals, Identifier placeholders read from the token stream, object-carrier callables admitted only with literal arguments (a leg carries a nested `remote()` when ClickHouse pushes a JOIN or an IN subquery over another `remote()` into it, always with literal arguments; a computed argument is refused, Plan S3-C4 K48), 392 refusals. A change must keep `peerLegForms` and `TestPeerReservedGuard_MeasuredRemoteSecondaryQueriesPass` green and every row of `peerCarrierArgumentForms` refused.
- Plugin packages should expose narrow constructors and package-local config structs.
- Hook implementations should degrade consistently with the existing fail-open/fail-closed boundary for that plugin.

## ANTI-PATTERNS
- Do not import `pkg/proxy` from a plugin; use interfaces to avoid cycles. An external test (`package x_test`) may import it to drive the plugin through a real relay.
- Do not re-parse general SQL in downstream plugins when rewrite metadata exists. Deliberate narrow correctness boundaries are the shared agent/ingress INSERT identity parser, agent `ParseUseDatabaseStrict`, forward's shared fail-open `ParseUseDatabase` wrapper, `sentioRewriter`'s backend-classified known-physical USE fallback, enabled ingress's INSERT/UPDATE/DELETE/ALTER/read-like metadata cross-check, and the conservative `sireserved` operator-bypass scanner. The optional lthash MVP separately uses a fail-open INSERT-target regex only to arm its observer. None rewrites SQL locally; do not turn `sireserved` into a partial ClickHouse parser or try to prove a computed carrier argument safe—constant folding defeats token-level target proofs, so the operator rules refuse every carrier by name and the peer rules admit a carrier only when each argument is a single string or unsigned integer literal, never an identifier, which ClickHouse resolves through the statement's aliases (Plan S3-C4 K48), and never by evaluating one.
- Do not double-fire commitgate on routed, ordinary `remote()` peer-trusted, or origin-side forwarding traffic. `IsForwardedFromPeer` is the receiving-host override where commitgate must run once against the original client SQL.
- Do not add a plugin to `build.go` without tests proving marker-interface behavior if it participates in route, peer-trust, or forward paths.
- Do not hide new Redis requirements outside config validation.

## COMMANDS
```bash
bazel test //pkg/plugins/...:all
bazel test //pkg/proxy:proxy_test --test_filter='Test.*Plugin|Test.*Forward|Test.*Peer|Test.*Route'
bazel run //:gazelle
```

## NOTES
- `sessionstate` is OnHello-only today; relay does not call it on every query.
- `route` and `peer` envelopes share the `|` delimiter convention.
- `metrics` runs last for semantic forwarded-query counting; relay wire counters are separate.
