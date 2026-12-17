# INTEGRATION GUIDE

## OVERVIEW
`pkg/integration` is the docker/testcontainers ClickHouse suite. It proves whole-proxy behavior and ClickHouse-specific replay/storage behavior that unit tests cannot cover.

## STRUCTURE
```
pkg/integration/
|-- *_test.go        # core: end-to-end proxy, routing, auth, rewriter, metrics
|-- siintegration/   # storage integrity: agent, ingress, reads, replay, lthash, storage probes
|-- sipressurescale/ # storage integrity: parts-pressure guard over 300k parts, runs alone
`-- testenv/         # shared ClickHouse/proxy/client fixtures and helpers
```

## WHERE TO LOOK
| Task | Location | Notes |
|------|----------|-------|
| Shared ClickHouse startup | `smoke_test.go`, `siintegration/main_test.go`, `testenv/clickhouse.go` | The `TestMain` of each package starts one shared container. |
| Proxy fixture | `testenv/proxy.go`, `testenv/internal_port.go`, `testenv/native_rewriter.go` | Builds configs, injects network state, runs `housegate.New`. |
| Connections, signer keys, auth options | `testenv/conn.go`, `testenv/auth.go` | Helpers both packages use. |
| Rewriter mock | `testenv/rewriter_mock.go` | Mock service and fail-open rewrite scenarios. |
| ClickHouse CLI gating | `testenv/cli.go` | Skips when `tests/bin/clickhouse` is absent. |
| Storage promotion probe | `siintegration/storage_promotion_mvp_test.go` | Opt-in with `HOUSEGATE_RUN_STORAGE_PROMOTION_MVP=1`. |
| ClickHouse replay materializer | `siintegration/chreplay_test.go` | Docker-bound replay equivalence/fraud tests. |

## CONVENTIONS
- A test file belongs in `siintegration` when it imports a storage-integrity package (`tools/importrule/si_packages.txt`) or starts a proxy with `storage_integrity` or `lthash` enabled; every other file stays in `pkg/integration`. Split a file that holds both kinds. A proxy of `siintegration` gets the storage-integrity module from `withStorageIntegrity(simodule.Options{...})`, exactly once; a proxy of `pkg/integration` runs without it. The storage promotion probe starts no proxy; it is in `siintegration` because it tests the storage-integrity promotion path.
- A helper both packages use is exported by `testenv`, which must not import a storage-integrity package. A helper only one package uses stays there, unexported.
- Integration targets are Bazel `manual` and `requires-docker`; `bazel test //...` does not run all of them by default.
- The ClickHouse image is pinned to `clickhouse/clickhouse-server:25.8` in testenv/CI.
- CLI-dependent cases skip if `tests/bin/clickhouse` is missing.
- When diagnosing failures, compare against a clean `main` run before calling it a regression.
- Keep exact ClickHouse outcome evidence in fragile storage tests; log attach/replace errors and row counts.

## ANTI-PATTERNS
- Do not require docker-bound tests to pass in docker-less local verification unless the task specifically targets integration behavior.
- Do not make opt-in probes part of the normal integration suite accidentally.
- Do not assert more than the probe is designed to learn when ClickHouse behavior itself is under observation.
- Do not add a new docker-bound Bazel target without adding it to `.github/workflows/ci.yml`.

## COMMANDS
```bash
bazel test //pkg/integration:integration_test --test_output=errors
bazel test //pkg/integration:integration_test --test_filter='TestAuth' --test_output=errors
bazel test //pkg/integration/siintegration:siintegration_test --test_output=errors
bazel test //pkg/integration/testenv:testenv_test --test_output=errors
HOUSEGATE_RUN_STORAGE_PROMOTION_MVP=1 bazel test //pkg/integration/siintegration:siintegration_test --test_filter=TestStoragePromotionMVP_hardlinkUnsafePartIntoPromoteTable --test_env=HOUSEGATE_RUN_STORAGE_PROMOTION_MVP=1 --test_output=errors
```

## NOTES
- Tests on the native rewriter engine skip, and the target still passes, unless `--test_env=POLYGLOT_SQL_FFI_PATH=<path>` is given; tests that drive the CLI skip without `tests/bin/clickhouse`.
- `HOME` must be writable for the testcontainers reaper.
- The harness waits for HTTP 8123 and also polls native TCP 9000 before tests proceed.
