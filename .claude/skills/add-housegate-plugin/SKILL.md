---
name: add-housegate-plugin
description: Use when adding a new query/connection plugin to housegate (the ClickHouse proxy in this repo) — covers the package layout, hook interfaces, Config integration, naming-collision avoidance, the manifest that orders the chain, and the registration in build.go.
---

# Adding a Plugin to Housegate

Housegate runs every client connection through a `pkg/plugin.PluginChain`. A plugin is a small, self-contained package under `pkg/plugins/<name>/` that implements one or more lifecycle hooks. Adding a plugin should be a 4-file, ~one-screen change plus a name in a manifest and a registration. This skill is the recipe.

## When to Use

- Adding any plugin behavior: auth gate, rate limiter, audit logger, query rewriter, signing, observability hook, etc.
- The behavior fits the per-query (or per-connection) lifecycle defined by `pkg/plugin.Hooks`.

If your behavior is genuinely cross-cutting and doesn't fit a hook, extend `pkg/plugin.Hooks` first (a separate, bigger task — the hook interface is part of the contract).

## Architecture Recap

```
pkg/plugin/                Hook interfaces + PluginChain (the contract), Assemble (manifest + registrations → chain)
pkg/plugins/<your-plugin>/ YOUR plugin lives here
pkg/<leaf>/                Reusable leaves: auth, billing, credentials, network, rewriter, route
                           Plugins import these — NOT pkg/proxy
pkg/cfgtypes/              cfgtypes.Duration (use this in your Config for time fields)
pkg/config/                Root Config — gets a new field that holds your plugin's Config
manifest.go (root)         Order of the plugin names in every event (serverManifest / agentManifest)
build.go (root)            Builds the core plugins and registers them (buildServer / buildAgent)
pkg/module/                Interface of the optional parts
pkg/simodule/              The storage-integrity module; registers the storage-integrity plugins
pkg/siconfig/              The config sections of that module (storage_integrity, lthash)
```

**Plugins MUST NOT import `pkg/proxy`.** That's the architectural invariant — plugins depend on small leaf packages, not on the god package. If you find yourself wanting to import `pkg/proxy`, the type you need probably belongs in a leaf package; extract it.

## The 5-Step Recipe

### Step 1 — Pick your hook(s)

Read `pkg/plugin/plugin.go`. Your plugin implements one or more of:

| Interface | Fires | Typical use |
|---|---|---|
| `HelloPlugin.OnHello` | Once per connection, after ClientHello decode | Credential injection, route prefix stripping |
| `QueryPlugin.OnQuery` | Per query, BEFORE forwarding upstream | Auth check, rewrite, signing, billing gate, concurrency acquire |
| `QueryCompletePlugin.OnQueryComplete` | Per query, exactly once when its lifecycle ends (chain reject / EOS / Exception / forward fail) | Permit release, span close, in-flight counter dec |
| `ExceptionPlugin.OnException` | When upstream Exception is decoded (only when SessionState.HasActiveRewrite) | Error reverse-mapping |
| `ClosePlugin.OnClose` | Once per session at teardown | Safety-net cleanup for resources held across queries |

A plugin commonly implements 2–3 hooks (e.g. concurrency limiter implements `QueryPlugin` + `QueryCompletePlugin` + `ClosePlugin`).

### Step 2 — Create `pkg/plugins/<name>/`

Files:
```
pkg/plugins/<name>/
  <name>.go        # Plugin struct + hook methods + interface assertions
  config.go        # Config struct (operator-tunable surface)
  <name>_test.go   # Unit tests (with a fake of any backend dep)
  BUILD.bazel
```

**Package name caveat — if your plugin name collides with a leaf package, rename the package (NOT the directory).**

Example: `pkg/plugins/auth/` package is `authplugin` (because `pkg/auth` is also `package auth`). Same trick for `pkg/plugins/route/` (`package routeplugin`). Other plugin packages (concurrency, agent, usage, credential, rewrite, state) keep their natural name because no collision exists.

#### Plugin file template

```go
// Package <name> implements <one-line description>.
package <name>  // OR <name>plugin if there's a leaf-package collision

import (
    "context"

    "github.com/housegate/housegate/pkg/chsession"
    "github.com/housegate/housegate/pkg/plugin"
    // ... import your leaf-package backend
)

type Plugin struct {
    Backend Backend // accept an interface so tests can substitute a fake
    // ... other config-derived fields
}

func (p *Plugin) OnQuery(ctx context.Context, qctx *plugin.QueryContext) error {
    // ...
    return nil
}

// Compile-time interface assertions — keeps the contract tight.
var _ plugin.QueryPlugin = (*Plugin)(nil)
```

Look at `pkg/plugins/concurrency/limiter.go` for a 3-hook example, `pkg/plugins/sessionstate/tracker.go` for a 1-hook minimal example.

#### Config file template

```go
package <name>

import "github.com/housegate/housegate/pkg/cfgtypes"

// Config is the operator-tunable surface for the <name> plugin.
type Config struct {
    Enabled  bool              `json:"enabled"   yaml:"enabled"`
    // ... fields. Use cfgtypes.Duration for time values.
    Timeout  cfgtypes.Duration `json:"timeout"   yaml:"timeout"`
    // For Redis-using plugins:
    RedisAddr string           `json:"redis_addr" yaml:"redis_addr"` // empty → root.RedisDefaultAddr
}

// (Optional) Validate is called by config.Config.Validate when the
// plugin is enabled. Use it for cross-field invariants only — single
// required-field checks live in the root validator.
func (c Config) Validate() error { ... }
```

#### BUILD.bazel template

```python
load("@rules_go//go:def.bzl", "go_library", "go_test")

go_library(
    name = "<name>",  # bazel rule name — keep matching dir basename
    srcs = [
        "<name>.go",
        "config.go",
    ],
    importpath = "github.com/housegate/housegate/pkg/plugins/<name>",
    visibility = ["//visibility:public"],
    deps = [
        "//pkg/cfgtypes",      # if Config has Duration
        "//pkg/chsession",     # almost always
        "//pkg/log",           # housegate's slog-based logger
        "//pkg/plugin",        # always
        # ... your leaf packages
    ],
)

go_test(
    name = "<name>_test",
    srcs = ["<name>_test.go"],
    embed = [":<name>"],
    deps = [
        "//pkg/chproto",
        "//pkg/chsession",
        "//pkg/plugin",
        # mocks, miniredis, etc.
    ],
)
```

### Step 3 — Add Config field to root config

Edit `pkg/config/config.go`:

```go
import (
    // ...
    yourplugin "github.com/housegate/housegate/pkg/plugins/<name>"
)

type Config struct {
    // ... existing
    YourPlugin yourplugin.Config `json:"your_plugin" yaml:"your_plugin"`
}

// In Default():
YourPlugin: yourplugin.Config{
    // sensible defaults
},

// In Validate(): add cross-section checks (e.g. Redis required when enabled)
if c.YourPlugin.Enabled && c.ResolveRedisAddr(c.YourPlugin.RedisAddr) == "" {
    errs = append(errs, errors.New("your_plugin.redis_addr (or top-level redis_default_addr) is required when your_plugin.enabled"))
}
```

Add the dep to `pkg/config/BUILD.bazel` (`deps` of both `config` library and `config_test` test).

The config of a storage-integrity plugin is not a field of the root config: add it to `StorageIntegrityConfig` in `pkg/siconfig/config.go`, with its default in `Default` and its checks in `validate` or `validateAgent`. When a setting does nothing without the plugin, add both to `pluginNeeds` in `pkg/siconfig/section.go`.

### Step 4 — Wire into the lib

**Name.** Add the plugin's name to `serverManifest` (and/or `agentManifest`) in `manifest.go` at the module root (`housegate` package), at its position in the list of every event the plugin joins, with a comment that says why it is there:

```go
plugin.EventQuery: {
    "auth",
    "usage",
    // After auth, whose identity it reads, and before ...
    "your_plugin",
    // ...
},
plugin.EventQueryComplete: {"your_plugin", /* ... */},
```

**Registration.** Build your plugin in `buildServer` (and/or `buildAgent` if it should fire there too) in `build.go` and append a registration that lists the same events. Where the registration stands does not matter, the manifest decides the order:

```go
import (
    yourplugin "github.com/housegate/housegate/pkg/plugins/<name>"
)

// inside buildServer, before plugin.Assemble:
if cfg.YourPlugin.Enabled {
    regs = append(regs, plugin.Registration{
        Name:   "your_plugin",
        Plugin: &yourplugin.Plugin{
            // construct from cfg.YourPlugin and shared backends
        },
        // every event whose interface your plugin implements
        Events: []plugin.Event{plugin.EventQuery, plugin.EventQueryComplete},
    })
}
```

Register the plugin only when it is built: `plugin.Assemble` refuses a nil plugin, a name the manifest does not list for the event, a duplicate and a missing interface, and the process does not start.

**Tests.** A forgotten event is not a startup error, because some plugins join an event only under some configurations. The chain tests catch it, provided they know the plugin: add its type and its places in the expected lists to `chain_order_test.go` and switch it on in `fullServer` (or `buildAgentChain`), and do the same in `pkg/simodule/chain_order_test.go`, whose `allPluginsServer` has the plugins of core and of the storage-integrity module. `TestManifest_FullChainMissesNoEvent` in `pkg/simodule` then requires every place in the manifest to be filled and names each event that the plugin implements and does not join. If other code depends on the position, add the rule and its reason to `TestManifest_SecurityOrderInvariants` in `manifest_test.go`.

A storage-integrity plugin is not registered in `build.go`: `pkg/simodule/module.go` returns its registration from `Contribute`, and its name also goes into `serverModuleSlots` or `agentModuleSlots` in `manifest.go`.

For Redis-backed plugins, fetch a client via `rf.get(cfg.YourPlugin.RedisAddr)` (the `*redisFactory` is passed into each builder by `New`). Do not create a new `redis.NewClient` directly — the factory dedupes by resolved address and respects caller-supplied `Options.RedisClients`.

Update the root `BUILD.bazel` `deps` to include `//pkg/plugins/<name>`. The cmd-side `cmd/BUILD.bazel` does NOT need changes — plugin deps reach the binary transitively via `//:housegate`.

### Step 5 — Build + test

```bash
bazel build //pkg/plugins/<name>:<name>      # plugin compiles standalone
bazel test  //pkg/plugins/<name>:<name>_test # unit tests pass
bazel build //...                             # everything else still compiles
bazel test  //pkg/config:config_test          # config wiring valid
bazel test  //:housegate_test                 # plugin order and events
```

Baseline: `pkg/rewriter:rewriter_test` has 14 expected failures (need external `localhost:50051` rewriter gRPC). Anything else failing is your regression.

## Quick Reference

| Need | Use this leaf package |
|---|---|
| Validate JWS / get RelaySigner / inject auth token | `pkg/auth` |
| Look up real ClickHouse credentials | `pkg/credentials` |
| Rewrite SQL via gRPC rewriter | `pkg/rewriter` |
| Read sentio decentralized network state | `pkg/network` |
| Charge/check user balance via sentio-node | `pkg/billing` |
| Parse `__route__|target|user` envelope | `pkg/route` |
| Parse `__peer__|address` envelope | `pkg/peer` |
| Duration in your Config | `pkg/cfgtypes` |
| Sign / validate peer-relay JWS at handshake | `pkg/auth` (`PeerSigner` / `PeerValidator`) |

### Marker interfaces (which sessions does my plugin fire on?)

| Interface | Default for non-implementers | When to implement |
|---|---|---|
| `plugin.RouteAware` (`RunOnRouted() bool`) | **skip** on routed sessions | Implement returning `true` if your plugin must fire on proxy-to-proxy routed traffic (e.g. metrics, the route signer itself). Most plugins do NOT implement this. |
| `plugin.PeerTrustAware` (`RunOnPeerTrust() bool`) | **run** on peer-trusted sessions | Implement returning `false` only if your plugin's semantics break on a session whose SQL was already rewritten by an upstream housegate (e.g. SQL-binding auth, second-pass rewriter). Most plugins do NOT implement this. |

The two filters compose. `OnHello` and lifecycle hooks (`OnConnect` / `OnDisconnect` / `OnClose`) are exempt from the peer-trust filter.

The current order of every event, with the reasons, is in `manifest.go`. Place your plugin where its semantics dictate:
- **Auth/balance gates** → early (cheap rejection before expensive work)
- **State capture** (USE/SET tracking) → before SQL transformations
- **SQL mutators** (rewrite, signing) → late
- **Resource holders** (concurrency permits) → after cheap gates, before expensive transformations

## Common Mistakes

| Mistake | Fix |
|---|---|
| Importing `pkg/proxy` from your plugin | Find a leaf package that owns the type you need. If none exists, extract one — don't pull in pkg/proxy. |
| Plugin package collides with leaf package name | Rename plugin package (e.g. `package authplugin`), keep dir name. Cmd-side imports use the path basename; alias only when the importer needs both. |
| Forgetting an event when the plugin implements multiple hooks | `Events` of its one registration must name EACH event, for example `EventQuery`, `EventQueryComplete` and `EventClose`, and the manifest must list the name in each — there is no auto-discovery, and a missing event only fails `TestManifest_FullChainMissesNoEvent`. |
| Creating a fresh `redis.NewClient` in your plugin or in build.go | Use `rf.get(cfg.YourPlugin.RedisAddr)` from the *redisFactory passed into the builder. Falls back to RedisDefaultAddr; dedupes connections; respects Options.RedisClients injection. |
| Plugin Config has `time.Duration` field | Use `cfgtypes.Duration` so `"5s"` strings parse from JSON/YAML. |
| Not adding `var _ plugin.XxxPlugin = (*Plugin)(nil)` | Compile-time assertion catches "I forgot to keep implementing the interface" bugs early. Always add. |
| Adding a `Validate()` method that double-checks fields the root validator already covers | Root `Config.Validate()` covers cross-section invariants. Plugin-level `Validate()` is for plugin-internal consistency only. |

## Concrete Examples in the Repo

- **Single-hook, zero leaf deps**: `pkg/plugins/sessionstate/` — regex-based USE/SET tracker, simplest possible plugin.
- **Triple-hook with Redis**: `pkg/plugins/concurrency/` — Plugin + Config + Resolver pattern + miniredis e2e tests.
- **Wraps a backend interface**: `pkg/plugins/auth/` — accepts `auth.Validator` interface (not a concrete type) so tests can fake.
- **Two plugins sharing a sentinel**: `pkg/plugins/route/` (Stripper + Signer + private `routeTargetSentinel` helper).

## Red Flags — Stop and Reconsider

- "I'll just put this Config field in pkg/config directly" → You're skipping Step 2. Plugin owns its Config.
- "I need a hook that doesn't exist yet" → Stop, propose extending `pkg/plugin.Hooks`. Don't shoehorn into a wrong hook.
- "It's easier to import pkg/proxy here" → Don't. Trace what you actually need; it lives in (or belongs in) a leaf package.
- "I'll skip the unit test, the e2e test will cover it" → e2e tests are slow and external-dependency-laden. Unit test the resolution logic with a fake backend.
- "The plugin needs Redis but I'll just hard-code the addr" → Use `RedisAddr` field + factory pattern. Future operators will thank you.
