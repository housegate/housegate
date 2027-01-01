# PLUGINS GUIDE

## OVERVIEW
Each subdirectory is one plugin package plus its config and tests. The manifests in `manifest.go` own production ordering and `build.go` registers the plugins. The storage-integrity plugins (`sireserved`, `sipeerguard`, `lthash`, `sitablestate`, `si_ingress`, `si_read_mode`, `sistatement`) are not here: the storage-integrity module in `github.com/sentioxyz/sentio-network` contributes them through `pkg/module` into the slots that `manifest.go` names. Plugins should stay leaf-level and avoid importing `pkg/proxy`.

## STRUCTURE
```
pkg/plugins/
|-- agent/          # agent-mode query signing, driver/payer settings, upstream Selector, session move on USE
|-- auth/           # SQL-bound JWS auth
|-- commitgate/     # DDL/DCL observer gate
|-- concurrency/    # per-query/session quota acquisition and release
|-- credential/     # upstream credential replacement and __peer__ validation
|-- forward/        # session-level peer rebind on hello / USE; replica-served databases stay local
|-- indexing_usage/ # INSERT usage reporting
|-- materialize/    # agent-side nondeterministic SQL materialization
|-- metrics/        # plugin-chain metrics adapter
|-- rewrite/        # per-session SQL rewriter plugin
|-- route/          # __route__ stripper and signer
|-- sessionstate/   # OnHello capture of the logical ClientHello database
`-- usage/          # query billing usage reporting
```

## WHERE TO LOOK
| Task | Location | Notes |
|------|----------|-------|
| Hook interfaces and filters | `../plugin/` | `RouteAware`, `PeerTrustAware`, `ForwardAware`, hook dispatch. |
| Production ordering | `../../manifest.go` | `serverManifest` / `agentManifest` list the plugin names of each event in run order. |
| Plugin registration | `../../build.go` | Add a `plugin.Registration` with every event the plugin joins after package-local code is ready. A plugin of the storage-integrity module is added in `github.com/sentioxyz/sentio-network`; its name must already be in the module slots of `../../manifest.go`. |
| New plugin template | `../../.claude/skills/add-housegate-plugin/SKILL.md` | Skim before adding to the chain. |
| SQL metadata source | `rewrite/`, `../../pkg/rewriter/` | Ordinary policy consumes `QueryContext`; the narrow text-inspection exceptions are listed below. |
| Agent read failover | `../proxy/relay_replica_failover.go`, `../plugin/upstream_failover.go` | The relay decides when a session may fail over (hello, or an eligible read's first answer) and replays it; a module's `plugin.UpstreamFailover` names the candidates and classifies the failure. The port lives in `../plugin/` so the policy never imports `pkg/proxy` (spec 2026-10-14 §11, Plan S3-C4 K46). Core has no policy of its own. |
| Agent session move on USE | `agent/rehome.go`, `agent/upstream_select.go` | `Rehomer` (manifest name `rehome`) is registered only when the agent discovers its upstream. It reads the `USE` with `ParseUseDatabaseStrict` and installs a `MoveUpstream` plan, which the relay runs after the signers: the host completes the client's own `USE` before `SwitchUpstreamConfirmed` switches the session. It refuses to move a session that may hold state only its server has. |
| Other USE routing/state | `forward/`, `rewrite/`, `../../pkg/rewriter/` | `forward.matchUse` delegates to shared fail-open `ParseUseDatabase`; `sentioRewriter` uses backend classification plus a known-physical fallback to mirror state. With `forward.Plugin.LocalServing`, a hello or standalone USE of a replica-served database stays local and marks the session, which gets the retryable 733 reconnect refusal once serving ends (spec 2026-10-14 §11). |
| DDL/DCL gates | `commitgate/` | Observers may abort with synthetic success. |

## CONVENTIONS
- Default route behavior is skip; implement `RouteAware.RunOnRouted() == true` only for plugins that must run on routed proxy-to-proxy sessions.
- Default peer-trust behavior is run; auth, forward, rewrite, sitablestate, indexing usage, commitgate, and storage-integrity ingress opt out where applying them again would violate the ownership boundary. `IsForwardedFromPeer` explicitly overrides this filter because the receiving host then owns the original client SQL.
- Forwarded sessions keep origin-side plugins such as auth, usage, concurrency, sessionstate, credential, and metrics; rewrite, sitablestate, indexing usage, commitgate, and storage-integrity ingress opt out so the receiving host owns that work on its own session.
- In agent mode, enabled materialization runs before the module's `sistatement` slot, which runs before the agent signer, so both statement and query tokens bind the same final SQL. Materializer construction is startup fail-fast, while individual plugin calls remain fail-open; a module lane can read the outcome (`plugin.ValuesKeyMaterialized`) and treat a missing or failed materialization as a rejection.
- For ordinary non-bypass queries, storage integrity enabled by a module makes rewrite fail closed on unavailable classification or contract mismatch. Maintenance/platform sessions bypass rewrite; routed sessions, `remote()`-style peer-trusted sessions, and origin-side forwarding pivots filter it out. `IsForwardedFromPeer` is the explicit host-ownership override that keeps rewrite eligible on the receiving proxy. Without a module's signed ingress (`InsertLaneEnabled`), an SI-marked INSERT is rejected during rewrite.
- Plugin packages should expose narrow constructors and package-local config structs.
- Hook implementations should degrade consistently with the existing fail-open/fail-closed boundary for that plugin.

## ANTI-PATTERNS
- Do not import `pkg/proxy` from a plugin; use interfaces to avoid cycles. An external test (`package x_test`) may import it to drive the plugin through a real relay.
- Do not re-parse general SQL in downstream plugins when rewrite metadata exists. Deliberate narrow correctness boundaries in core are forward's shared fail-open `ParseUseDatabase` wrapper, the agent `Rehomer`'s strict `USE` and leading keywords, and `sentioRewriter`'s backend-classified known-physical USE fallback. None rewrites SQL locally.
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
