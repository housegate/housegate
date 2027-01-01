# PROXY GUIDE

## OVERVIEW
`pkg/proxy` owns the TCP accept loop and per-connection relay. It does not decide business policy; it drives codecs and hook chains at packet boundaries.

## WHERE TO LOOK
| Task | Location | Notes |
|------|----------|-------|
| Connection lifecycle | `server.go` | Accept loop, session creation, `OnConnect`/`OnDisconnect`, shutdown drain. |
| Handshake flow | `relay.go` | ClientHello, OnHello chain, upstream hello, addendum, forward-pivot special case. |
| Client to upstream packets | `relay.go` | Query hook chain, typed query writes, non-query `WriteRawPacket` forwarding, and ClientData hooks. |
| Upstream to client packets | `relay.go` | Packet-framed forwarding, decoded terminal lifecycle, and the legacy opaque-result fallback. |
| Agent async preparation | `relay_agent_prepare.go` | AgentPrepare plan: sole-reader Cancel/EOF polling while a worker prepares, serialized forward gate, durable ForwardAuthorized before the Query is written. |
| Query-only host execution | `relay_query_only.go` | Local completion without an upstream Query: drains the empty external-table marker, never fires OnQuerySuccess, see the plan for session reuse after local completion. |
| Session move on a USE (agent) | `relay.go` | MoveUpstream plan (`runMoveUpstream`), installed by the agent's `rehome` plugin: after the OnQuery chain the plan runs the query on another server and switches the session once that server completed it. Relay then fires OnQuerySuccess and answers EndOfStream itself. It drops the query's input (external tables), also when the plan refused the query; a plan that moved nothing leaves the query, with its input, to the ordinary lane. |
| Synthesized INSERT (agent inline VALUES) | `relay_synthesized.go` | SynthesizedInsert plan: reads the client's marker, encodes the evaluated blocks at the upstream revision, runs the strict hook, then hands off to `forwardSignedInsert`, the post-input half shared with the deferred lane (Query, one marker, sample validation, payload, one terminator). Cancel after the Query is forwarded and drained without success. |
| Metrics observer | `observer.go` | Prometheus globals and wire-level packet/byte counters. |

## CONVENTIONS
- Both signed INSERT lanes (`runDeferredInsert`, `runSynthesizedInsert`) end their input phase by calling `forwardSignedInsert`; keep terminal arbitration there rather than duplicating it, and never write a second empty Data terminator.
- The dialer runs after `OnHello`, so route and credential plugins can mutate session state before upstream selection.
- Forwarded sessions use `PeerServerHelloRaw` from `RebindToPeer`; do not repeat the upstream hello exchange.
- Both directions stay packet-by-packet with `ReadPacket`; cross-leg raw packets go through the destination codec's `WriteRawPacket` so independently negotiated chunked framing is preserved.
- Query plugin errors become synthetic ClickHouse Exceptions to the client.
- Two host decisions about refusals are fields of `Server`, copied to each relay: `KeepsSessionOnException` (does the session outlive this upstream Exception of a deferred or synthesized INSERT) and `MarkPreInputRefusal` (may mark a refusal as unspent). A nil hook answers no, or returns the refusal unchanged, without any error. Call `markPreInputRefusal` only where nothing of the refused query has reached `OnQueryInputCompleteStrict`.
- Legacy `OnClientData` observers are fail-open: hook errors are logged and the raw packet continues. `OnClientDataStrict` and `OnQueryInputCompleteStrict` are separate admission hooks whose errors fail closed before the commit boundary.
- A decoded EndOfStream fires `OnQuerySuccess` for a non-cancelled active query only after any deferred-INSERT sample and terminator preconditions are satisfied, then completes its active/deferred lifecycle. The one other source of `OnQuerySuccess` is a `MoveUpstream` plan, which reads that EndOfStream before the session switches. A premature deferred EndOfStream fails closed without success. A decoded Exception fires `OnException`, never success, and calls `OnQueryComplete` only when an active or deferred query owns that terminal. Terminal hooks finish before the terminal packet reaches the client.
- A rebind, a move or a replica failover replaces `sess.Upstream()` and closes the old one a moment later. What the read loop still gets from an upstream that the session has left, an error or a packet, is dropped before anything acts on it (a result it cannot decode would switch the session to raw mode): it says nothing about the query under way. Both the read loop's handling of a packet and a `MoveUpstream` plan hold `packetMu`, so a packet that the upstream sends during a plan is judged by where the session is after it.
- A client takes an EndOfStream or an Exception that ended no query for the answer to its next one. The server that sent it closes the connection, which ends the session; the relay therefore ends the session, too, when that next query is a `USE` with a `MoveUpstream` plan, instead of moving it with every answer one query late.
- An ordinary non-chunked result that returns `ErrUnsupportedResultType` may enter the one-way opaque fallback. Its exact-query-id process probe supplies cleanup only, never success, and the connection rejects any later Query because the original EndOfStream was not framed. Commit-gated and chunked paths never use this fallback.
- Relay allows only one upstream query in flight; a new Query before a framed EndOfStream or Exception is rejected rather than forwarded, including one that arrives while that terminal's hooks still run (before the terminal reaches the client), so a query never enters OnQuery while the previous one's OnQuerySuccess/OnQueryComplete runs.
- Tests of this package import no storage-integrity package. `lane_fixtures_test.go` stands in for them: `planPlugin` installs a plan and records the hooks Relay fires, `stubEncoder` frames a synthesized INSERT's blocks, and `withRefusalHooks` sets two refusal hooks that decide on what the test sends. What the real storage-integrity plugins and hooks do through a real relay is tested with the module, in `github.com/sentioxyz/sentio-network`.

## ANTI-PATTERNS
- Do not add policy decisions directly to relay when a plugin hook is the intended surface.
- Do not bypass the packet-framed upstream loop or infer lifecycle from TCP fragmentation, coalescing, or payload bytes.
- Do not dispatch success from the opaque-result completion probe; it proves upstream execution cleanup, not that the terminal crossed the original connection.
- Do not let commit-gated queries or chunked downstreams enter raw opaque mode. Once an ordinary legacy fallback enters opaque mode, never resume packet parsing or reuse that connection; the completion probe is cleanup-only and any later Query closes fail-closed.
- Do not make metrics plugin counters replace wire-level observer counters; they measure different surfaces.
- Do not change shutdown behavior without considering in-flight sessions and `ShutdownTimeout`.

## COMMANDS
```bash
bazel test //pkg/proxy:proxy_test
bazel test //pkg/proxy:proxy_test --test_arg=-test.v
bazel test //pkg/integration:integration_test --test_filter='Test.*Proxy|Test.*Routing|Test.*Exception' --test_output=errors
```

## NOTES
- `prometheus.MustRegister` globals in `observer.go` can panic on duplicate registration in unusual test hosts.
- The known plain `go test` flake is `TestServer_ConnLifecycleHooks_FireOnDialFailure`; Bazel is the authoritative check.
