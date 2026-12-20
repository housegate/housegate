# REWRITER GUIDE

## OVERVIEW
`pkg/rewriter` is the shared SQL rewrite orchestration layer above two backend transports: external gRPC service and in-process `rewriter-go` native engine.

## WHERE TO LOOK
| Task | Location | Notes |
|------|----------|-------|
| Backend seam | `backend.go` | `grpc` default, `native` FFI-backed service, shared proto contract. The interface is exported as `Backend`; `NewSentioNetworkFactoryWithBackend` builds a factory over a caller's transport. |
| Per-session rewrite logic | `sentio.go` | Dynamic args, table/database maps, remote upstream credentials. |
| Test backend | `backend_test.go` | Unit tests should use `fakeBackend`, not a live service. |
| Native smoke | `native_smoke_test.go`, `materialize_smoke_test.go`, `auto_engine_test.go` (`TestAutoEngineFallsBackToTheRealPinnedLibrary`) | Gate on `ffitest.LibOrSkip`: skip unless `POLYGLOT_SQL_FFI_PATH` is set, fail instead under `HOUSEGATE_REQUIRE_NATIVE_FFI=1` (the CI `Build` job). New native-engine tests must use the same gate. |
| Plugin entry | `../plugins/rewrite/` | Query hook owns one `Rewriter` per connection and applies ordinary versus SI failure policy. Its `QueryExtension` port (`Plugin.Extension`) is where the storage-integrity module takes the query's table snapshot and scrubs Exception text. |
| SI contract adapter | `storage_integrity.go`, `sentio.go` | Keeps the contract vocabulary (`ReadMode`, `RejectedError`, `StorageIntegrityOptions`) and the `StorageIntegrityArgsSource` / `StorageIntegrityArgsPass` ports, forwards the block the source builds, validates acknowledgements, and turns SI uncertainty into `RejectedError`. |
| SI args, scrubber, query extension | `github.com/sentioxyz/sentio-network` | Not in this repository: the storage-integrity module builds the contract-V2 `storage_integrity` block behind `StorageIntegrityArgsSource`, scrubs protocol-owned names, and implements the rewrite plugin's extension. A change of the ports in `storage_integrity.go` must be checked against it. |
| SI startup conformance | `probe.go` | Bounded eight-case suite: the five original DESCRIBE/catch-all/protected-target/heredoc cases plus the three contract-V2 cases (the per-engine SI `DROP TABLE` fingerprint, the empty-table-map catch-all, and the empty-table-map `hg_safe` read); every concrete or injected SI factory must implement and pass it. |
| Agent materializer | `materialize.go`, `../plugins/materialize/` | Separate SQL materialization seam; startup and per-call failure policies differ. |
| Snapshot-query analysis | `backend.go` (`NewSnapshotQueryBackend`) | This package only selects the backend: gRPC, or native with explicit library and measured-profile paths. The fail-closed analysis wrapper and the startup capability probe over the rewriter-proto snapshot contract belong to the storage-integrity module. |
| Exception reverse mapping | `backend.go`, `sentio.go`, `../plugins/rewrite/` | With an active rewrite, `OnException` delegates through the per-connection rewriter to the selected backend's `RewriteErrorMessage`. |

## CONVENTIONS
- Do not add general SQL parsing here. The backend supplies `StatementType`, accessed tables, table/database rewrites, and privilege deltas. `forward.matchUse` delegates to the shared fail-open `ParseUseDatabase` wrapper for session rebind, and `sentioRewriter` retains a backend-classified known-physical USE fallback only to mirror state. Neither path rewrites SQL locally.
- `Options.Engine == ""` means gRPC. Valid engines are `grpc`, `native` and `auto`; config validation is mode-independent. `auto` (`newAutoBackend`) dials gRPC for `AutoGRPCWait` (default 30s, backoff capped at 1s), else loads the native library from `ResolveNativeLibrary` (the build layer's pinned ffifetch call; never the env/default search). The resolved engine is stored on the factory (`engine`), and `engineName()` / the probes use it, so probe expectations match the serving engine. No runtime switch. `auto` is refused with storage integrity, with `native_library_path`, without a sha256 pin, with a release other than `ffifetch.DefaultRelease`, and for the materializer.
- `ReportActiveEngine` (`engine_metric.go`) sets `clickhouse_proxy_rewriter_engine{configured,engine,version}`; `buildServer` calls it only after the startup probes pass, for config-built factories.
- Native library resolution order is explicit path, `POLYGLOT_SQL_FFI_PATH`, then default search locations.
- Native ctx deadlines are advisory because an in-flight FFI call cannot be interrupted.
- With storage integrity disabled, backend startup failure preserves the warn-and-disable fail-open posture. With `storage_integrity.enabled`, server construction instead requires an available factory that reports exact contract-V2 capability, implements `StorageIntegrityProbeFactory`, and passes the bounded Spec I behavioral suite. This requirement applies to caller-injected factories too; capability without a prober is an unverified startup and fails closed.
- For non-bypass queries that reach rewrite, ordinary call failures fail open only while storage integrity is disabled. `RejectedError` always fails closed; with `storage_integrity.enabled`, transport/classification failures, missing or wrong contract acknowledgements, and SI-classified non-success responses propagate as QueryPlugin errors and client-visible ClickHouse Exceptions.
- The enabled agent materializer is built separately and is startup fail-fast, including native-library resolution. After successful startup, individual materialization call errors and non-success outcomes remain fail-open and leave the SQL unchanged.
- Cross-indexer `remote()` credentials go through `resolveRemoteCredentials`.

## ANTI-PATTERNS
- Do not revive in-repo generated proto packages. Import `github.com/housegate/rewriter-proto/gen/pb`.
- Do not make rewrite backend unavailability crash startup while storage integrity is disabled, and do not relax the existing SI contract-V2, SI behavioral-probe, or enabled-materializer startup gates. The DESCRIBE fingerprint alone is insufficient because older gRPC builds emit it byte-identically; keep the generic and protected-target probes too.
- Keep forward's shared fail-open `ParseUseDatabase` wrapper and the `sentioRewriter` known-physical USE fallback in their existing narrow scopes.
- Use the operator key `rewriter.physical_database`. Dynamic args carry its value through per-logical `database_map` entries and may carry the session's current physical context through optional `upstream_physical_database_in_context`. Both engines build the table identifier as logical plus delimiter-joined extras (when present), then a literal `.` and the original table.
- Do not reverse-map exception text with local string replacement. When `SessionState.HasActiveRewrite` is set, `rewrite.Plugin.OnException` calls the per-connection `Rewriter.RewriteErrorMessage`, which retains execution arguments without route passwords, and none at all for an account that has a route with a stored password (not a peer token) or a statement whose executed SQL holds the `__route__` mark (`errorExecutionContext`; never compare with the credential, the answer would confirm a client's guess); its error is withheld locally without a second RPC. Missing context, RPC errors, missing acknowledgement and non-success responses make the plugin replace the message with `rewrite.WithheldExceptionMessage`; never forward the unmapped upstream text.

## COMMANDS
```bash
bazel test //pkg/rewriter:rewriter_test
# Reproduce the CI unit gate's native coverage (fetches ffifetch.DefaultRelease):
bazel test //pkg/rewriter:rewriter_test //pkg/plugins/querysettings:querysettings_test --test_env=POLYGLOT_SQL_FFI_PATH="$(go run ./cmd fetch-rewriter-lib --require-checksum)" --test_env=HOUSEGATE_REQUIRE_NATIVE_FFI=1
bazel test //pkg/plugins/rewrite:rewrite_test
```

## NOTES
- `grpc.DialContext` + `WithBlock()` is a known deprecated API in `backend.go`; modernize separately.
- Calls racing factory `Close` can surface as syntax-style rejections. Only a deployment with storage integrity disabled absorbs them through ordinary fail-open behavior; with it enabled they are rejected.
