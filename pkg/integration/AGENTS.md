# INTEGRATION GUIDE

## OVERVIEW
`pkg/integration` is the docker/testcontainers ClickHouse suite. It proves whole-proxy behavior that unit tests cannot cover. The storage-integrity integration tests are in `github.com/sentioxyz/sentio-network`, which imports `testenv`.

## STRUCTURE
```
pkg/integration/
|-- *_test.go        # end-to-end proxy, routing, auth, rewriter, metrics
`-- testenv/         # shared ClickHouse/proxy/client fixtures and helpers
```

## WHERE TO LOOK
| Task | Location | Notes |
|------|----------|-------|
| Shared ClickHouse startup | `smoke_test.go`, `testenv/clickhouse.go` | `TestMain` starts one shared container for the package. |
| Proxy fixture | `testenv/proxy.go`, `testenv/internal_port.go`, `testenv/native_rewriter.go` | Builds configs, injects network state, runs `housegate.New`. |
| Connections, signer keys, auth options | `testenv/conn.go`, `testenv/auth.go` | Helpers the tests here and the storage-integrity module's tests use. |
| Rewriter mock | `testenv/rewriter_mock.go` | Mock service and fail-open rewrite scenarios. |
| ClickHouse CLI gating | `testenv/cli.go` | Skips when `tests/bin/clickhouse` is absent. |

## CONVENTIONS
- A proxy of `pkg/integration` runs without a module. A test that needs the storage-integrity module, or starts a proxy with `storage_integrity` or `lthash` enabled, belongs in `github.com/sentioxyz/sentio-network`.
- `testenv` is imported from that repository too: it must not import a storage-integrity package, and a change of an exported helper must be checked against it. A helper only this package uses stays here, unexported.
- Integration targets are Bazel `manual` and `requires-docker`; `bazel test //...` does not run all of them by default.
- testenv starts `clickhouse/clickhouse-server:25.8` unless `HOUSEGATE_CH_IMAGE` names another image. CI runs the whole suite on `25.8` and on `26.8.37.168`; run both before calling a change version-independent.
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
bazel test //pkg/integration/testenv:testenv_test --test_output=errors
```

## NOTES
- Tests on the native rewriter engine skip, and the target still passes, unless `--test_env=POLYGLOT_SQL_FFI_PATH=<path>` is given; tests that drive the CLI skip without `tests/bin/clickhouse`.
- `HOME` must be writable for the testcontainers reaper.
- The harness waits for HTTP 8123 and also polls native TCP 9000 before tests proceed.
