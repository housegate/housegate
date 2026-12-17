package housegate

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/housegate/housegate/pkg/auth"
	"github.com/housegate/housegate/pkg/billing"
	"github.com/housegate/housegate/pkg/chgrants"
	"github.com/housegate/housegate/pkg/chproto"
	"github.com/housegate/housegate/pkg/chsession"
	"github.com/housegate/housegate/pkg/cluster"
	"github.com/housegate/housegate/pkg/config"
	"github.com/housegate/housegate/pkg/credentials"
	"github.com/housegate/housegate/pkg/endpointtls"
	"github.com/housegate/housegate/pkg/ffifetch"
	"github.com/housegate/housegate/pkg/log"
	"github.com/housegate/housegate/pkg/network"
	"github.com/housegate/housegate/pkg/plugin"
	"github.com/housegate/housegate/pkg/plugins/agent"
	authplugin "github.com/housegate/housegate/pkg/plugins/auth"
	"github.com/housegate/housegate/pkg/plugins/commitgate"
	"github.com/housegate/housegate/pkg/plugins/concurrency"
	"github.com/housegate/housegate/pkg/plugins/credential"
	"github.com/housegate/housegate/pkg/plugins/forward"
	indexingusage "github.com/housegate/housegate/pkg/plugins/indexing_usage"
	lthashplugin "github.com/housegate/housegate/pkg/plugins/lthash"
	"github.com/housegate/housegate/pkg/plugins/materialize"
	metricsplugin "github.com/housegate/housegate/pkg/plugins/metrics"
	"github.com/housegate/housegate/pkg/plugins/querysettings"
	"github.com/housegate/housegate/pkg/plugins/rewrite"
	routeplugin "github.com/housegate/housegate/pkg/plugins/route"
	"github.com/housegate/housegate/pkg/plugins/sessionstate"
	"github.com/housegate/housegate/pkg/plugins/sipeerguard"
	"github.com/housegate/housegate/pkg/plugins/sireserved"
	"github.com/housegate/housegate/pkg/plugins/sistatement"
	"github.com/housegate/housegate/pkg/plugins/sitablestate"
	"github.com/housegate/housegate/pkg/plugins/storageintegrity"
	"github.com/housegate/housegate/pkg/plugins/tablerefguard"
	"github.com/housegate/housegate/pkg/plugins/usage"
	"github.com/housegate/housegate/pkg/proxy"
	"github.com/housegate/housegate/pkg/registry"
	"github.com/housegate/housegate/pkg/replicationproxy"
	"github.com/housegate/housegate/pkg/reservedns"
	"github.com/housegate/housegate/pkg/rewriter"
	"github.com/housegate/housegate/pkg/siauth"
	"github.com/housegate/housegate/pkg/sinetwork"
	"github.com/housegate/housegate/pkg/sirewrite"
	"github.com/housegate/housegate/pkg/sitable"
	"github.com/housegate/housegate/pkg/sqlmeta"
	sicore "github.com/housegate/housegate/pkg/storageintegrity"

	"github.com/redis/go-redis/v9"
)

// Compile-time lock: *proxy.MetricsObserver must keep satisfying
// materialize.Observer so the wiring in buildAgent below stays valid.
var _ materialize.Observer = (*proxy.MetricsObserver)(nil)

// loadNetworkState reads cfg.NetworkState.Source and constructs the
// appropriate backend. The source field is polymorphic: a `.yaml` /
// `.yml` value loads an InMemoryNetworkState fixture (local-dev /
// integration tests, no Redis needed); an http(s) URL constructs an
// RpcNetworkState pointing at a sentio storage-node JSON-RPC endpoint
// (agent mode only — server-mode validation rejects this scheme).
//
// The Redis-backed backend is no longer built in-process; embedders
// (sentio-node) must construct it themselves and inject via
// Options.NetworkState. Specifying a Redis source through cfg returns
// an error directing operators to the injection path.
// peerSignersFor returns reg's view of the registered indexer signers, or nil
// when reg does not expose one.
func peerSignersFor(reg registry.Registry) auth.IndexerSignerSet {
	signers, ok := reg.(registry.IndexerSigners)
	if !ok || isNilInterface(signers) {
		return nil
	}
	return signers
}

// routeRelaySigner picks the key routeplugin.Signer signs routed queries
// with. Only routes authenticated by a static credential are signed (a
// __peer__ route needs no token), and those exist only without a peer signer.
// A host-injected Options.Signer is the co-located indexer's key, which also
// unlocks SQL_sentio_maintenance / SQL_sentio_driver on this proxy, so it never
// signs routed queries: anyone who can open such a route (whoever knows the
// target's static credential) could otherwise have it sign SQL of their choice
// and replay the token here with a privilege marker. Such a host should inject
// a Signer that also implements auth.PeerSigner.
func routeRelaySigner(injected auth.Signer, relaySigner auth.Signer, peerSigner auth.PeerSigner) auth.Signer {
	if injected != nil && peerSigner == nil {
		log.Warnw("routed queries are not relay-signed: the injected Options.Signer carries the indexer's maintenance privilege and does not implement auth.PeerSigner")
		return nil
	}
	return relaySigner
}

// clientHandshakeGrace is how long a client gets to finish its hello and
// addendum on top of the upstream dial the handshake waits for.
const clientHandshakeGrace = 30 * time.Second

// setRefusalHooks gives srv the storage-integrity refusal hooks. Every
// proxy.Server built here needs them, whether or not its process enables
// storage integrity: without them the server closes the session on each late
// ingress refusal and never marks a refusal of a signed statement unspent, and
// reports neither.
func setRefusalHooks(srv *proxy.Server) {
	srv.KeepsSessionOnException = sicore.KeepsSessionOnIngressRefusal
	srv.MarkPreInputRefusal = sicore.MarkUnspentIfSigned
}

// clientConnLimits bounds every client connection of a listener: idle_timeout
// and max_connection_lifetime from the config, and a handshake deadline so a
// connection that never completes its hello cannot hold a goroutine or an
// upstream slot for the full idle timeout.
func clientConnLimits(cfg *config.Config) proxy.ConnLimits {
	return proxy.ConnLimits{
		HandshakeTimeout: clientHandshakeGrace + cfg.DialTimeout.Duration,
		IdleTimeout:      cfg.IdleTimeout.Duration,
		MaxLifetime:      cfg.MaxConnectionLifetime.Duration,
	}
}

// routeStripper builds the __route__ gate. A route is admitted only when this
// proxy could have emitted it: a peer envelope must carry a login signed by
// this proxy's own peer signer, and the target must not be this proxy's own
// indexer. The self check runs only when this proxy knows its indexer id
// (injected or configured); the signer pin applies regardless.
func routeStripper(reg registry.Registry, creds credentials.CredentialProvider, peerSigner auth.PeerSigner, getIndexerID func() uint64, configuredIndexerID uint64) routeplugin.Stripper {
	s := routeplugin.Stripper{Topology: routeTopology(reg), Credentials: creds}
	if peerSigner != nil {
		s.SelfPeerAddress = peerSigner.Address()
	}
	switch {
	case getIndexerID != nil:
		s.SelfIndexerID = getIndexerID
	case configuredIndexerID != 0:
		s.SelfIndexerID = func() uint64 { return configuredIndexerID }
	}
	return s
}

func loadNetworkState(cfg *config.Config, rf *redisFactory) (registry.Registry, error) {
	if cfg.NetworkState.IsYAMLSource() {
		yamlState, err := network.LoadNetworkStateFromYAML(cfg.NetworkState.Source)
		if err != nil {
			return nil, fmt.Errorf("failed to load network state from YAML: %w", err)
		}
		log.Infow("network state loaded from YAML", "path", cfg.NetworkState.Source)
		return yamlState, nil
	}
	if cfg.NetworkState.IsRpcSource() {
		rpcOpts := network.RpcOptions{
			Timeout:       cfg.DialTimeout.Duration,
			IndexerScheme: cfg.NetworkState.IndexerRPCScheme(),
		}
		if cfg.NetworkState.TLSCAFile != "" {
			ca, err := endpointtls.New(cfg.NetworkState.TLSCAFile)
			if err != nil {
				return nil, err
			}
			rpcOpts.HTTPClient = ca.HTTPClient(rpcTimeout(cfg.DialTimeout.Duration))
		}
		rpcState, err := network.NewRpcNetworkState(cfg.NetworkState.Source, rpcOpts)
		if err != nil {
			return nil, fmt.Errorf("failed to create RPC network state: %w", err)
		}
		if cfg.NetworkState.EndpointSignerMode() {
			// The source stays on host-name verification; the storage RPC
			// endpoints the indexers advertise are checked against the signer
			// the source registers for each of them.
			signerTLS, err := endpointTLSConfig(cfg, func() (registry.Topology, error) { return rpcState, nil })
			if err != nil {
				return nil, err
			}
			rpcState.SetIndexerHTTPClient(signerTLS.HTTPClient(rpcTimeout(cfg.DialTimeout.Duration)))
		}
		log.Infow("network state loaded from RPC", "endpoint", cfg.NetworkState.Source)
		return rpcState, nil
	}
	return nil, fmt.Errorf("network_state.source %q is not a YAML or RPC source; in-process Redis is no longer supported — embedders must inject NetworkState via Options.NetworkState (e.g. sentio-node)", cfg.NetworkState.Source)
}

// resolveNativeLibraryPath returns the FFI library path for the native
// engine: an explicit path wins; otherwise, when a release tag is set, it
// is fetched (and cached) via ffifetch. Non-native engines or an explicit
// path short-circuit to (explicitPath, nil). Callers decide whether a
// fetch error is fatal (materializer) or fail-open (rewriter factory).
func resolveNativeLibraryPath(engine, explicitPath, release, sha256, baseURL string) (string, error) {
	if engine != rewriter.EngineNative || explicitPath != "" || release == "" {
		return explicitPath, nil
	}
	p, err := ffifetch.Fetch(context.Background(), ffifetch.Options{
		RequireChecksum: true,
		Tag:             release,
		SHA256:          sha256,
		BaseURL:         baseURL,
	})
	if err != nil {
		return "", err
	}
	log.Infow("native library resolved from release", "tag", release, "path", p)
	return p, nil
}

// storageIntegrityRewriterOptions derives the rewriter's SI options: the args
// source over the table-state port (nil when storage integrity is disabled)
// and the host read-state port, the default read mode, and whether the signed
// INSERT lane (ingress) is on. The source is built in both cases; with storage
// integrity disabled it builds no block.
func storageIntegrityRewriterOptions(cfg *config.Config, rs sirewrite.ReadState, state sitable.TableState) rewriter.StorageIntegrityOptions {
	return rewriter.StorageIntegrityOptions{
		Enabled:           state != nil,
		Args:              sirewrite.NewArgsSource(sirewrite.ArgsOptions{Enabled: state != nil, TableState: state, ReadState: rs}),
		DefaultReadMode:   rewriter.ReadMode(cfg.StorageIntegrity.Read.DefaultMode),
		InsertLaneEnabled: cfg.StorageIntegrity.Ingress.Enabled,
	}
}

// guardModeLabel names the effective guard mode for logs; the plugin treats
// the empty mode as enforce.
func guardModeLabel(mode string) string {
	if mode == "" {
		return string(tablerefguard.ModeEnforce)
	}
	return mode
}

// tableRefGuardPhysicalDatabaseWarning returns the operator warning for an
// empty rewriter.physical_database, which leaves the guard's physical-database
// rule (G2) inactive, or an empty string when it is set. A host-injected
// rewriter may keep its own database map, but the guard only reads the config.
func tableRefGuardPhysicalDatabaseWarning(cfg *config.Config) string {
	if cfg.Rewriter.PhysicalDatabase != "" {
		return ""
	}
	return "tableref_guard: rewriter.physical_database is empty, so the guard's physical-database rule (G2) is inactive; reserved-name, carrier-callable, identifier-placeholder and scan rules still apply"
}

// storageIntegrityInternalListenWarning returns the operator warnings for the
// Spec I D6 peer and privileged-operator boundaries, or an empty string when
// neither applies.
//
// A peer-trusted remote() loopback carries SQL already rewritten by its origin;
// running the rewriter again could double-prefix physical names, so the
// rewrite bypass is deliberate. sireserved's peer rules refuse every mention
// of a reserved name there (spec 2026-10-14 §14) and every object-carrier
// callable with a computed argument (Plan S3-C4 K48), but they are a lexical
// guard, so network isolation of the internal port remains the corresponding
// control.
func storageIntegrityInternalListenWarning(cfg *config.Config) string {
	if !cfg.StorageIntegrity.IsEnabled() {
		return ""
	}
	var warnings []string
	if cfg.InternalListen != "" {
		warnings = append(warnings, "storage_integrity: peer-trusted sessions arriving on internal_listen bypass storage-integrity rewrite; the reserved-name guard refuses any mention of the "+reservedDatabaseNames()+" databases and of "+rewriter.DefaultReservedRowIDColumn+" there, string literals included, and every object-carrier table function called with a computed argument, but it is a lexical guard, so internal_listen MUST still be reachable only from trusted peer subnets")
	}
	if count := len(cfg.Auth.PlatformOperatorAddresses); count > 0 {
		warnings = append(warnings, fmt.Sprintf("storage_integrity: %d platform-operator addresses use the raw-SQL bypass for SI tables; the operator guard conservatively rejects every %s / _hg_row_id mention (including ordinary columns and string literals), Identifier placeholders, any backslash-bearing literal or quoted identifier, and local-catalog object-carrier callables regardless of arguments; use a direct ClickHouse connection for physical access",
			count, reservedDatabaseNames()))
	}
	return strings.Join(warnings, "; ")
}

// isNilInterface recognizes typed-nil implementations stored in an interface.
// A plain interface comparison would treat such a value as available and let
// the first method call panic.
func isNilInterface(value any) bool {
	if value == nil {
		return true
	}
	v := reflect.ValueOf(value)
	switch v.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Ptr, reflect.Slice:
		return v.IsNil()
	default:
		return false
	}
}

func isNilRewriterFactory(factory rewriter.Factory) bool {
	return isNilInterface(factory)
}

// buildRewriterFactory constructs the SQL rewriter factory for the
// configured engine — dialing the external sql-rewriter gRPC service or
// loading the in-process rewriter-go engine.
//
// A router-only server (no shard, no upstream and no injected cluster) never
// rewrites and gets (nil, nil); hostCluster reports whether the host injected
// Options.Cluster, which forwards sessions to ClickHouse like an upstream
// (review M2). Otherwise a backend that cannot be built at startup is fatal
// (spec 2026-09-26 T8): a server that forwards to ClickHouse without its
// rewriter would pass every query through verbatim. Only with
// rewriter.fail_open_on_unavailable set and storage integrity disabled does
// it log a warning and return (nil, nil), so the server runs without the
// rewrite plugin.
func buildRewriterFactory(cfg *config.Config, reg registry.Registry, si rewriter.StorageIntegrityOptions, hostCluster bool) (rewriter.Factory, error) {
	// Router-only deployments (no shard, no upstream, no injected cluster)
	// never invoke the rewriter — every session gets forwarded to a peer
	// instead.
	if cfg.Shard == nil && cfg.Upstream == "" && !hostCluster {
		log.Info("router-only mode: SQL rewriter disabled")
		return nil, nil
	}

	// native_library_release: resolve the FFI library from a rewriter-go
	// release before constructing the factory. Explicit NativeLibraryPath
	// wins; a fetch failure is a startup failure like any other.
	nativeLibPath, err := resolveNativeLibraryPath(
		cfg.Rewriter.Engine, cfg.Rewriter.NativeLibraryPath,
		cfg.Rewriter.NativeLibraryRelease, cfg.Rewriter.NativeLibrarySHA256,
		cfg.Rewriter.NativeLibraryReleaseBaseURL,
	)
	if err != nil {
		return nil, rewriterStartupFailure(cfg, si, fmt.Errorf("fetch native rewriter library: %w", err))
	}

	rwConfig := rewriter.Options{
		Enabled:              true,
		ServiceAddr:          cfg.Rewriter.ServiceAddr,
		Engine:               cfg.Rewriter.Engine,
		NativeLibraryPath:    nativeLibPath,
		NativeLibraryVersion: nativeLibraryVersion(cfg.Rewriter.NativeLibraryPath, cfg.Rewriter.NativeLibraryRelease),
		AutoGRPCWait:         cfg.Rewriter.Auto.GRPCWait.Duration,
		Upstream:             cfg.Upstream,
		Listen:               cfg.Listen,
		CallbackAddr:         cfg.CallbackUrl,
		Timeout:              cfg.Rewriter.Timeout.Duration,
		PhysicalDatabase:     cfg.Rewriter.PhysicalDatabase,
		AuthEnabled:          cfg.Auth.Enabled,
		Delim:                cfg.Rewriter.Delimiter,
		// Config.Validate refuses the switch together with storage
		// integrity; the guard here also covers hosts that skip it.
		FailOpenOnUnavailable: cfg.Rewriter.FailOpenOnUnavailable && !si.Enabled,
		StorageIntegrity:      si,
	}
	if cfg.Rewriter.Engine == rewriter.EngineAuto {
		// Config.Validate refuses these too; the guard here also covers
		// hosts that skip it.
		if si.Enabled {
			return nil, fmt.Errorf(`rewriter.engine "auto" cannot be combined with storage_integrity.enabled`)
		}
		if cfg.Rewriter.NativeLibraryPath != "" || cfg.Rewriter.NativeLibrarySHA256 == "" || cfg.Rewriter.NativeLibraryRelease != ffifetch.DefaultRelease {
			return nil, fmt.Errorf(`rewriter.engine "auto" requires native_library_release %q with native_library_sha256 and no native_library_path`, ffifetch.DefaultRelease)
		}
		rwConfig.ResolveNativeLibrary = func(ctx context.Context) (string, error) {
			return ffifetch.Fetch(ctx, ffifetch.Options{
				RequireChecksum: true,
				Tag:             cfg.Rewriter.NativeLibraryRelease,
				SHA256:          cfg.Rewriter.NativeLibrarySHA256,
				BaseURL:         cfg.Rewriter.NativeLibraryReleaseBaseURL,
			})
		}
	}
	rwf, err := rewriter.NewSentioNetworkFactory(rwConfig, reg)
	if err != nil {
		return nil, rewriterStartupFailure(cfg, si, fmt.Errorf("create rewriter factory: %w", err))
	}
	log.Infow("SQL rewriter enabled",
		"configured_engine", configuredEngine(cfg.Rewriter.Engine),
		"engine", rwf.Engine(),
		"engine_version", rwf.EngineVersion(),
		"service_addr", cfg.Rewriter.ServiceAddr,
		"upstream", cfg.Upstream,
		"physical_database", cfg.Rewriter.PhysicalDatabase,
	)
	return rwf, nil
}

// nativeLibraryVersion is the release tag the native library is loaded from;
// an explicit path wins over the release, so it has no known tag.
func nativeLibraryVersion(explicitPath, release string) string {
	if explicitPath != "" {
		return ""
	}
	return release
}

// configuredEngine is rewriter.engine with the empty value spelled out.
func configuredEngine(engine string) string {
	if engine == "" {
		return rewriter.EngineGRPC
	}
	return engine
}

// rewriterStartupFailure decides what an unbuildable rewriter means at
// startup. It returns nil (run without the rewrite plugin, with a warning)
// only under rewriter.fail_open_on_unavailable with storage integrity
// disabled; every other case is a startup error.
func rewriterStartupFailure(cfg *config.Config, si rewriter.StorageIntegrityOptions, err error) error {
	if si.Enabled {
		return fmt.Errorf("storage_integrity.enabled requires an available SQL rewriter; refusing fail-open startup: %w", err)
	}
	if cfg.Rewriter.FailOpenOnUnavailable {
		log.Warne(err, "SQL rewriter unavailable at startup; running without the rewrite plugin, every query is forwarded unrewritten (rewriter.fail_open_on_unavailable)")
		rewriter.ReportActiveEngine(cfg.Rewriter.Engine, rewriter.EngineNone, "")
		return nil
	}
	return fmt.Errorf("SQL rewriter unavailable at startup: %w; refusing to forward queries without it (set rewriter.fail_open_on_unavailable: true to run without the rewriter)", err)
}

// buildMaterializer constructs the agent-mode Phase-1 materializer from the
// materialize config. Startup fail-fast: a returned error stops buildAgent.
func buildMaterializer(cfg *config.Config) (rewriter.Materializer, error) {
	mc := cfg.Materialize
	libPath, err := resolveNativeLibraryPath(
		mc.Engine, mc.NativeLibraryPath,
		mc.NativeLibraryRelease, mc.NativeLibrarySHA256, mc.NativeLibraryReleaseBaseURL,
	)
	if err != nil {
		return nil, fmt.Errorf("resolve native library: %w", err)
	}
	poolSize := mc.RandomPoolSize
	if poolSize <= 0 {
		poolSize = 16
	}
	return rewriter.NewMaterializer(rewriter.Options{
		Enabled:           true,
		Engine:            mc.Engine,
		ServiceAddr:       mc.ServiceAddr,
		NativeLibraryPath: libPath,
		Timeout:           mc.Timeout.Duration,
	}, poolSize, mc.ProfileID)
}

// buildClusterManager constructs the multi-replica cluster manager
// WITHOUT calling Start. Start runs at Run-time so the health-check
// loop's lifetime is bound to the run ctx. The caller is responsible
// for Close()ing the returned manager.
func buildClusterManager(cfg *config.Config) (*cluster.Manager, error) {
	if cfg.Shard != nil {
		mgr, err := cluster.NewManager(*cfg.Shard, cfg.HealthCheck, cfg.Pool, cfg.Routing)
		if err != nil {
			return nil, fmt.Errorf("failed to create cluster manager: %w", err)
		}
		log.Infow("cluster manager built", "shard", cfg.Shard.Name, "replicas", len(cfg.Shard.Replicas))
		return mgr, nil
	}
	if cfg.Upstream != "" {
		mgr, err := cluster.NewSingleReplicaManager(cfg.Upstream)
		if err != nil {
			// Single-replica wrap is best-effort: the relay's dialer
			// falls back to a direct dial if no manager is available.
			log.Warnfe(err, "failed to create single-replica cluster manager, falling back to direct dial upstream=%v", cfg.Upstream)
			return nil, nil
		}
		log.Infow("cluster manager built in single-replica mode", "upstream", cfg.Upstream)
		return mgr, nil
	}
	return nil, nil
}

// listenerRunner is the narrow lifecycle surface shared by native ClickHouse
// proxy listeners and replication-plane listeners.
type listenerRunner interface {
	Serve(ctx context.Context, ln net.Listener) error
}

type proxyServerRunner struct {
	server *proxy.Server
}

func (r *proxyServerRunner) Serve(ctx context.Context, ln net.Listener) error {
	return r.server.Serve(ctx, ln)
}

type serveFuncRunner struct {
	serve func(context.Context, net.Listener) error
}

func (r serveFuncRunner) Serve(ctx context.Context, ln net.Listener) error {
	return r.serve(ctx, ln)
}

const defaultReplicationInterserverPeerTokenTTL = time.Hour

// serverListener pairs a runner with the address it should bind
// and a human-readable label used in logs and error messages.
type serverListener struct {
	Runner     listenerRunner
	ListenAddr string
	Label      string // e.g. "external", "internal", "agent", "replication-keeper", "replication-interserver"
}

// builtServer is what each per-mode builder returns to the proxyImpl.
// preServe is run once just before any Serve call (e.g. cluster.Start).
// teardown runs after all Serve calls return; it is the reverse-order
// cleanup of every lib-built dep.
type builtServer struct {
	listeners []serverListener
	preServe  func(ctx context.Context) error
	teardown  func()
	// metricsRegistry is the dedicated Prometheus registry for the downstream
	// metrics Collector (nil when collection is disabled or in agent mode).
	// Exposed to hosts via Proxy.MetricsRegistry().
	metricsRegistry *prometheus.Registry
}

// buildServer assembles the full server-mode plugin chain and a
// *proxy.Server ready to Serve. It is the canonical wiring point for
// the proxy's request-path; the cmd binary and any library host both
// reach the same chain through this function.
//
// Plugin order in the resulting chain:
//
//	HelloPlugins:  route strip → credential inject → state track → rewrite (if any)
//	QueryPlugins:  JWS validate → usage check → concurrency limit (if enabled) →
//	               rewrite (if any) → relay sign → metrics
//
// The concurrency limiter is wired in right after auth+usage so cheap
// rejections short-circuit before we acquire a permit, but ahead of
// state-tracking and rewriting so we don't spend a gRPC rewrite call
// on a query that will be quota-rejected.
//
// opts.Config must be non-nil; New validates this before calling.
func buildServer(opts Options, rf *redisFactory) (*builtServer, error) {
	cfg := opts.Config

	// Resolve every dep — opts override > built-from-config.
	var teardownStack []func()
	pushTeardown := func(f func()) { teardownStack = append(teardownStack, f) }

	var relaySigner auth.Signer
	// peerSigner is the same key as relaySigner but exposed via the
	// PeerSigner interface so the rewriter can mint peer-relay JWS
	// without depending on pkg/auth. Both signers come from the same
	// RelaySigner instance when one is built locally; an injected
	// opts.Signer that does not also satisfy auth.PeerSigner leaves
	// peer auth disabled.
	var peerSigner auth.PeerSigner
	if opts.Signer != nil {
		relaySigner = opts.Signer
		if ps, ok := opts.Signer.(auth.PeerSigner); ok {
			peerSigner = ps
		}
	} else if cfg.RelayPrivateKeyHex != "" {
		s, err := auth.NewRelaySigner(cfg.RelayPrivateKeyHex)
		if err != nil {
			return nil, fmt.Errorf("failed to create relay signer: %w", err)
		}
		relaySigner = s
		peerSigner = s
		log.Infow("relay JWS signer enabled", "address", s.Address())
	}

	// Host-attested identity of the co-located indexer, shared by every
	// validator this build constructs. It gates the SQL_sentio_maintenance and
	// SQL_sentio_driver markers, so it comes from the host-injected
	// Options.Signer only: the cfg.RelayPrivateKeyHex fallback (used by the
	// standalone binary) is operator-supplied and does NOT grant them. When
	// opts.Signer is unset this stays empty and both markers are rejected.
	var indexerAddr string
	if opts.Signer != nil {
		indexerAddr = opts.Signer.Address()
	}

	var validator auth.Validator
	if opts.Validator != nil {
		validator = opts.Validator
	} else if cfg.Auth.Enabled {
		validator = auth.NewEthValidator(cfg.Auth.AllowedAddresses, cfg.Auth.MaxTokenAge.Duration, true, cfg.Auth.AllowNoAuth, indexerAddr, cfg.Auth.PlatformOperatorAddresses)
		log.Infow("Ethereum signature auth enabled",
			"allowed_addresses", len(cfg.Auth.AllowedAddresses),
			"allow_no_auth", cfg.Auth.AllowNoAuth,
			"indexer_address", indexerAddr,
			"platform_operator_addresses", len(cfg.Auth.PlatformOperatorAddresses))
	}

	var reg registry.Registry
	if opts.NetworkState != nil {
		reg = opts.NetworkState
	} else {
		var err error
		reg, err = loadNetworkState(cfg, rf)
		if err != nil {
			return nil, err
		}
	}
	log.Infow("network state loaded", "source", cfg.NetworkState.Source)
	// peerTLS is how this server dials the peer housegates the network
	// state advertises (forward pivots, routes, router-only picks).
	peerTLS, err := endpointTLSConfig(cfg, func() (registry.Topology, error) { return reg, nil })
	if err != nil {
		return nil, err
	}
	// A peer-relay login makes this proxy skip its own auth and rewrite, so
	// the validator has to tell a peer from a stranger. Only the registry's
	// indexer signers can: auth.allowed_addresses is the client query
	// allowlist and only narrows them, and a registry that does not expose
	// them leaves every peer login refused. An injected Options.Validator is
	// the embedder's and is used as-is.
	if ev, ok := validator.(*auth.EthValidator); ok && opts.Validator == nil {
		ev.PeerSigners = peerSignersFor(reg)
		if ev.PeerSigners == nil {
			log.Warnw("peer-relay logins are refused: the network state does not implement registry.IndexerSigners")
		}
	}
	// InMemoryNetworkState (YAML fixtures, dev mode) carries enough
	// state for the in-memory commitgate observer to mutate as DDL
	// passes through. Other Registry implementations (RPC backend,
	// sentio-node's redis adapter) are opaque to this wiring path.
	if ims, ok := reg.(*network.InMemoryNetworkState); ok {
		opts.CommitGateObservers = append(opts.CommitGateObservers, network.NewInMemoryCommitGateObserver(
			ims, []sqlmeta.StatementType{
				sqlmeta.StatementTypeCreateDatabase, sqlmeta.StatementTypeDropDatabase,
				sqlmeta.StatementTypeCreateTable, sqlmeta.StatementTypeDropTable,
				sqlmeta.StatementTypeCreateView, sqlmeta.StatementTypeCreateMaterializedView,
				sqlmeta.StatementTypeDropView,
				sqlmeta.StatementTypeGrant, sqlmeta.StatementTypeRevoke,
			}, opts.GetIndexerId))
	}
	// Permission gate is meaningful only when auth establishes a
	// per-session identity. In auth-disabled deployments (local dev,
	// some test setups) every session is anonymous and the rewriter
	// already opens up every database — wiring the observer here
	// would reject 100% of gated traffic with "requires authenticated
	// account". Stay aligned with rewriter.Options.AuthEnabled by
	// gating on the same flag.
	if cfg.Auth.Enabled {
		permissionObserver := network.NewPermissionCommitGateObserver(reg)
		if cfg.Auth.EffectiveWriterPredicate() == authplugin.WriterPredicateContract {
			// Spec 2026-10-09 R3: ordinary writes use the contract predicate, the
			// same one the SI ingress uses, so INSERT agrees with CREATE/DROP.
			writers, ok := reg.(registry.WriterAccess)
			if !ok || isNilInterface(writers) {
				return nil, errors.New("auth.writer_predicate: contract (the default) requires a registry that implements WriterAccess (contract isDatabaseWriter); set auth.writer_predicate: bitmap to keep the stored-bitmap check")
			}
			permissionObserver = network.NewPermissionCommitGateObserverWithWriters(reg, writers)
		}
		log.Infow("permission gate enabled", "writer_predicate", cfg.Auth.EffectiveWriterPredicate())
		opts.CommitGateObservers = append(
			[]commitgate.Observer{permissionObserver},
			opts.CommitGateObservers...,
		)
	}
	// Surface-argument validation is universal and stateless —
	// fail-closes CREATE DATABASE on a malformed name and GRANT/REVOKE
	// on a non-Ethereum-address grantee before any registrar observer
	// mutates state. Prepended so it short-circuits ahead of the
	// in-memory registrar / permission gate.
	opts.CommitGateObservers = append(
		[]commitgate.Observer{commitgate.NewArgsValidatorObserver()},
		opts.CommitGateObservers...,
	)

	siReadState := opts.StorageIntegrityReadState
	if isNilInterface(siReadState) {
		siReadState = nil
	}
	siState, siStatic, err := resolveStorageIntegrityTableState(opts, reg)
	if err != nil {
		return nil, err
	}
	siOptions := storageIntegrityRewriterOptions(cfg, siReadState, siState)
	if siOptions.DefaultReadMode == rewriter.ReadModeUnsafeLatest && siReadState == nil {
		return nil, fmt.Errorf("storage_integrity.read.default_mode unsafe_latest requires Options.StorageIntegrityReadState (co-located SNode promotion journal); reference binaries can only serve safe reads")
	}
	if siOptions.Enabled && siReadState == nil {
		log.Warn("storage_integrity: no read-state port wired; unsafe_latest reads will be refused")
	}
	if warning := storageIntegrityInternalListenWarning(cfg); warning != "" {
		log.Warnw(warning, "internal_listen", cfg.InternalListen)
	}

	// A typed-nil injected factory counts as no injection (review L6), so the
	// configured rewriter is built and the startup gate applies.
	var rwFactory rewriter.Factory
	injectedRewriter := !isNilRewriterFactory(opts.Rewriter)
	if injectedRewriter {
		rwFactory = opts.Rewriter
	} else {
		built, err := buildRewriterFactory(cfg, reg, siOptions, !isNilInterface(opts.Cluster))
		if err != nil {
			return nil, err
		}
		rwFactory = built
		if rwf, ok := rwFactory.(*rewriter.SentioNetworkFactory); ok && rwf != nil {
			rwf.SetGetIndexerId(opts.GetIndexerId)
			pushTeardown(func() { rwf.Close() })
		}
	}
	if isNilRewriterFactory(rwFactory) {
		rwFactory = nil
	}
	// Re-review R3: every statement reaches the engine, and without a
	// physical database the engine has no database map, so it refuses every
	// write, USE and EXISTS that names a logical database.
	if rwf, ok := rwFactory.(*rewriter.SentioNetworkFactory); ok && rwf.PhysicalDatabase() == "" {
		log.Warn("rewriter.physical_database is empty: the SQL rewriter has no database map, so it refuses every write, DDL, USE and EXISTS that names a logical database (reads and SET still pass); set rewriter.physical_database to the ClickHouse database that hosts the logical databases")
	}
	if siOptions.Enabled && rwFactory == nil {
		return nil, fmt.Errorf("storage_integrity.enabled requires an available SQL rewriter; refusing fail-open startup")
	}
	// refuseRewriter refuses startup over the rewriter itself and closes what
	// has been built so far — at this point the rewriter factory built from
	// config (an injected factory is never in the stack: the host owns it) —
	// so a library host that retries New does not accumulate gRPC connections
	// or loaded engines.
	refuseRewriter := func(err error) (*builtServer, error) {
		for i := len(teardownStack) - 1; i >= 0; i-- {
			teardownStack[i]()
		}
		return nil, err
	}
	probeTimeout := cfg.Rewriter.Timeout.Duration
	if probeTimeout <= 0 {
		probeTimeout = 5 * time.Second
	}
	// Spec 2026-09-26 T13: every rewriter, with or without storage integrity,
	// proves the table-reference policy before the server starts. A built
	// rewriter that fails it refuses startup even under
	// rewriter.fail_open_on_unavailable, which covers only an unbuildable one.
	if rwFactory != nil {
		prober, ok := rwFactory.(rewriter.TableReferenceProbeFactory)
		if !ok {
			return refuseRewriter(fmt.Errorf("the SQL rewriter must implement rewriter.TableReferenceProbeFactory; refusing unverified startup (spec 2026-09-26 T13)"))
		}
		probeCtx, cancelProbe := context.WithTimeout(context.Background(), probeTimeout)
		err := prober.ProbeTableReferencePolicy(probeCtx)
		cancelProbe()
		if err != nil {
			return refuseRewriter(err)
		}
		log.Info("rewriter table-reference policy verified")
	}
	if siOptions.Enabled {
		capable, ok := rwFactory.(rewriter.StorageIntegrityCapableFactory)
		if !ok || capable.StorageIntegrityContractVersion() != rewriter.StorageIntegrityContractV2 {
			return refuseRewriter(fmt.Errorf("storage_integrity.enabled requires a storage-integrity contract V2 capable SQL rewriter; refusing fail-open startup"))
		}
		// Contract V2 proves only that the backend understood the request; old
		// engines can acknowledge it while missing the Spec I fail-closed
		// behavior. Every concrete or injected factory must expose and pass the
		// same behavioral conformance probe before an SI surface can start.
		prober, ok := rwFactory.(rewriter.StorageIntegrityProbeFactory)
		if !ok {
			return refuseRewriter(fmt.Errorf("storage_integrity.enabled requires a SQL rewriter implementing rewriter.StorageIntegrityProbeFactory; refusing unverified startup"))
		}
		probeCtx, cancelProbe := context.WithTimeout(context.Background(), probeTimeout)
		err := prober.ProbeStorageIntegrityBuild(probeCtx)
		cancelProbe()
		if err != nil {
			return refuseRewriter(err)
		}
		log.Infow("storage-integrity rewriter build verified", "table_state", storageIntegrityTableStateLabel(siStatic))
	}
	// Only after every startup probe passed: the series names the engine
	// that serves, fixed for the process lifetime.
	if !injectedRewriter {
		if rwf, ok := rwFactory.(*rewriter.SentioNetworkFactory); ok && rwf != nil {
			rewriter.ReportActiveEngine(cfg.Rewriter.Engine, rwf.Engine(), rwf.EngineVersion())
			log.Infow("SQL rewriter engine active",
				"configured_engine", configuredEngine(cfg.Rewriter.Engine),
				"engine", rwf.Engine(), "engine_version", rwf.EngineVersion())
		}
	}

	// Cluster: lib-built path constructs and registers Close+Start;
	// caller-injected path is used as-is (no Start, no Close).
	var clusterIface cluster.Cluster
	var libCluster *cluster.Manager
	if !isNilInterface(opts.Cluster) {
		clusterIface = opts.Cluster
	} else {
		m, err := buildClusterManager(cfg)
		if err != nil {
			return nil, err
		}
		if m != nil {
			libCluster = m
			clusterIface = m
			pushTeardown(func() { m.Close() })
		}
	}
	// Wire the resolved cluster into the rewriter factory for multi-replica
	// isLocal detection — but ONLY when the lib built the factory itself.
	// A caller-injected *rewriter.Factory is used as-is per the Options
	// contract; mutating it here would silently rewrite shared state.
	// Library callers who want this wiring must Set it themselves before
	// passing the factory in.
	if !injectedRewriter && clusterIface != nil {
		if rwf, ok := rwFactory.(*rewriter.SentioNetworkFactory); ok && rwf != nil {
			rwf.SetClusterManager(clusterIface)
		}
	}

	var credProvider credentials.CredentialProvider
	if opts.CredProvider != nil {
		credProvider = opts.CredProvider
	} else if cfg.CredentialReplaceEnabled && cfg.CkhManagerConfigPath != "" {
		cp, err := credentials.LoadCkhManagerYAMLProvider(cfg.CkhManagerConfigPath)
		if err != nil {
			return nil, fmt.Errorf("load credential provider: %w", err)
		}
		credProvider = cp
		// Same caller-injected guard as SetClusterManager above: only wire
		// the credential provider into the rewriter factory when the lib
		// built it (a typed-nil injection counts as none). Caller-injected
		// factories are used as-is.
		if !injectedRewriter {
			if rwf, ok := rwFactory.(*rewriter.SentioNetworkFactory); ok && rwf != nil {
				rwf.SetCredentialProvider(cp)
			}
		}
		log.Info("credential replacement enabled via ckh_manager_config")
	}

	// Peer validator runs at OnHello: when an inbound ClientHello
	// carries a peer-relay envelope (__peer__|<addr>), the credential
	// plugin verifies the JWS in the password against this validator.
	// We reuse the EthValidator built for the SQL-binding path; its
	// peer check (ValidatePeerLogin) admits only registered indexer
	// signers, never a client wallet that is merely on the query
	// allowlist.
	var peerValidator auth.PeerValidator
	if pv, ok := validator.(auth.PeerValidator); ok {
		peerValidator = pv
	}

	// Wire the peer signer into the rewriter so outbound remote()
	// clauses carry a peer-relay envelope (user / password). Same
	// caller-injected guard as SetClusterManager / SetCredentialProvider:
	// only mutate when the lib built the factory.
	if !injectedRewriter && peerSigner != nil {
		if rwf, ok := rwFactory.(*rewriter.SentioNetworkFactory); ok && rwf != nil {
			rwf.SetPeerSigner(peerSigner)
			if cfg.PeerTokenTTL.Duration > 0 {
				rwf.SetPeerTokenTTL(cfg.PeerTokenTTL.Duration)
			}
			log.Infow("rewriter peer-relay signer wired",
				"address", peerSigner.Address(),
				"token_ttl", cfg.PeerTokenTTL.Duration)
		}
	}

	var usageClient billing.UsageClient
	if opts.UsageClient != nil {
		usageClient = opts.UsageClient
	} else if cfg.Usage.Enabled && cfg.Usage.SentioNodeAddr != "" {
		// The in-process sentio-node usage client was moved out of
		// housegate (it pulled in an external proto dep). Embedders
		// must inject via Options.UsageClient; the standalone binary
		// gets a no-op until a host wires one up.
		log.Warnw("usage tracking requested in config but no UsageClient was injected; query billing disabled (embedders must supply Options.UsageClient)",
			"sentio_node", cfg.Usage.SentioNodeAddr)
	}

	var concurrencyRedis *redis.Client
	if cfg.ConcurrencyLimit.Enabled {
		var err error
		concurrencyRedis, err = rf.get(cfg.ConcurrencyLimit.RedisAddr)
		if err != nil {
			return nil, fmt.Errorf("concurrency limiter redis: %w", err)
		}
	}

	// ---- plugin chain (verbatim from cmd/serve.go serveServer) ----
	obs := proxy.NewMetricsObserver()
	metrics := metricsplugin.New(obs)

	queryPlugins := []plugin.QueryPlugin{
		&authplugin.Plugin{Validator: validator, Access: reg},
		&usage.Plugin{Client: usageClient},
	}
	if siOptions.Enabled {
		queryPlugins = append(queryPlugins, &sireserved.Plugin{
			ReservedDatabases:   reservedns.Databases(),
			ReservedRowIDColumn: rewriter.DefaultReservedRowIDColumn,
		})
		log.Info("storage-integrity reserved-name guard enabled")
	}
	// Spec 2026-10-09 §6.3: on the SI host, a peer-trusted read that names the
	// ordinary physical table of a governed table fails loudly instead of
	// reading the empty table. Without a physical database no such table can
	// exist.
	if siOptions.Enabled {
		if physical := cfg.Rewriter.PhysicalDatabase; physical != "" {
			queryPlugins = append(queryPlugins, &sipeerguard.Plugin{PhysicalDatabase: physical, TableState: siState})
			log.Infow("storage-integrity peer guard enabled", "physical_database", physical)
		} else {
			log.Infow("storage-integrity peer guard off: rewriter.physical_database is empty, so no ordinary physical SI table can exist",
				"physical_database", physical)
		}
	}
	// Spec 2026-09-26 T9: the lexical table-reference guard runs on ordinary
	// sessions before forward and rewrite on every server that forwards to
	// ClickHouse, whether or not a rewriter was built: under
	// rewriter.fail_open_on_unavailable it is the only policy layer left.
	// Router-only servers (no shard, upstream or cluster) forward to peers
	// and get none. The internal listener shares this chain, but its sessions
	// are peer-trusted and the guard skips those. The empty mode enforces.
	if cfg.Shard != nil || cfg.Upstream != "" || clusterIface != nil {
		queryPlugins = append(queryPlugins, &tablerefguard.Plugin{
			PhysicalDatabase:  cfg.Rewriter.PhysicalDatabase,
			ReservedDatabases: reservedns.Databases(),
			Mode:              tablerefguard.Mode(cfg.TableRefGuard.Mode),
		})
		if warning := tableRefGuardPhysicalDatabaseWarning(cfg); warning != "" {
			log.Warnw(warning)
		}
		log.Infow("table-reference guard enabled",
			"mode", guardModeLabel(cfg.TableRefGuard.Mode),
			"rewriter_configured", rwFactory != nil)
		// Spec 2026-09-26 §9.7: R5 settings in the native Query packet never
		// reach the rewriter; refuse them here, after auth sets the session
		// flags and before forward and rewrite. Wired with the guard, so a
		// fail-open server without a rewriter keeps the check too. No observe
		// mode (plan D6).
		queryPlugins = append(queryPlugins, &querysettings.Plugin{})
	}
	querySuccessPlugins := []plugin.QuerySuccessPlugin{}
	queryCompletePlugins := []plugin.QueryCompletePlugin{}
	closePlugins := []plugin.ClosePlugin{}

	// indexing_usage is appended *after* the rewriter below so its
	// OnQuery sees qctx.StatementType / AccessedTables populated. The
	// plugin reports each INSERT directly to the injected sink — no
	// local accumulator/ticker — so sentio-node's usage.Server is the
	// single point of per-key folding. queryPlugins / chain insertion
	// happens further down right after rewritePlug.
	var iuPlugin *indexingusage.Plugin
	if cfg.IndexingUsage.Enabled {
		iuPlugin = indexingusage.New(opts.IndexingUsageReporter)
		log.Infow("indexing_usage enabled",
			"reporter_injected", opts.IndexingUsageReporter != nil,
		)
	}

	if cfg.ConcurrencyLimit.Enabled && concurrencyRedis != nil {
		lim := concurrency.NewRedisLimiter(concurrencyRedis, cfg.ConcurrencyLimit.Timeout.Duration)
		concPlugin := &concurrency.Plugin{
			Limiter:  lim,
			FailOpen: cfg.ConcurrencyLimit.FailOpen,
			Resolvers: []concurrency.DimensionResolver{
				concurrency.UserDimension(cfg.ConcurrencyLimit.PerUser),
				concurrency.NoneStakeLevelResolver(),
			},
		}
		queryPlugins = append(queryPlugins, concPlugin)
		queryCompletePlugins = append(queryCompletePlugins, concPlugin)
		closePlugins = append(closePlugins, concPlugin)
		log.Infow("concurrency limiter enabled",
			"per_user_quota", cfg.ConcurrencyLimit.PerUser,
			"timeout", cfg.ConcurrencyLimit.Timeout,
			"fail_open", cfg.ConcurrencyLimit.FailOpen,
		)
	}

	var dataPlugins []plugin.DataPlugin
	var strictDataPlugins []plugin.StrictDataPlugin
	var queryInputCompleteStrictPlugins []plugin.QueryInputCompleteStrictPlugin
	var queryInputCompletePlugins []plugin.QueryInputCompletePlugin
	var queryAbortPlugins []plugin.QueryAbortPlugin
	if cfg.LtHash.Enabled {
		ltPlug := lthashplugin.New(lthashplugin.DefaultRegistry)
		queryPlugins = append(queryPlugins, ltPlug)
		queryCompletePlugins = append(queryCompletePlugins, ltPlug)
		closePlugins = append(closePlugins, ltPlug)
		dataPlugins = append(dataPlugins, ltPlug)
		log.Infow("lthash commitment plugin enabled (MVP)")
	}

	sessstatePlug := &sessionstate.Plugin{Config: cfg.State, PhysicalDatabase: cfg.Rewriter.PhysicalDatabase}

	var selfIndexerID uint64
	if opts.GetIndexerId != nil {
		selfIndexerID = opts.GetIndexerId()
	} else {
		selfIndexerID = cfg.IndexerID
	}
	// Local dialer for forward.Plugin's remote→local rebind path: same
	// cluster/upstream branches as the main session dialer below, minus
	// the route-target and router-only paths (those would dial a peer,
	// which is the opposite of what rebind-to-local needs). Router-only
	// proxies leave this nil; on those proxies no database has
	// IndexerId == self anyway, so the rebind-to-local path is
	// unreachable and forward.Plugin's nil-check is the safety net.
	var localDialer func(ctx context.Context) (*chproto.Codec, error)
	if clusterIface != nil {
		localDialer = func(ctx context.Context) (*chproto.Codec, error) {
			pc, err := clusterIface.GetConnection(ctx)
			if err != nil {
				return nil, fmt.Errorf("cluster GetConnection: %w", err)
			}
			return chproto.NewCodec(pc, chproto.DirToUpstream), nil
		}
	} else if cfg.Upstream != "" {
		upstream := cfg.Upstream
		localDialer = func(ctx context.Context) (*chproto.Codec, error) {
			return dialRaw(ctx, upstream, cfg.DialTimeout.Duration)
		}
	}

	forwardPlug := &forward.Plugin{
		Topology:         reg,
		Databases:        reg,
		SelfIndexerID:    selfIndexerID,
		PeerSigner:       peerSigner,
		PeerTokenTTL:     cfg.PeerTokenTTL.Duration,
		Fallback:         credProvider,
		LocalDialer:      localDialer,
		PhysicalDatabase: cfg.Rewriter.PhysicalDatabase,
		EndpointTLS:      peerTLS,
		DialTimeout:      cfg.DialTimeout.Duration,
	}
	if siOptions.Enabled {
		// Spec 2026-10-14 §11: a hello or USE of a database this host serves
		// from its member's copy stays local.
		forwardPlug.LocalServing = sitable.Serving{State: siState}
	}
	queryPlugins = append(queryPlugins, forwardPlug)
	// A forwarded USE moves the session's logical database only once it
	// succeeds.
	querySuccessPlugins = append(querySuccessPlugins, forwardPlug)
	queryCompletePlugins = append(queryCompletePlugins, forwardPlug)
	closePlugins = append(closePlugins, forwardPlug)

	var rewritePlug *rewrite.Plugin
	if rwFactory != nil {
		var physicalDB string
		if rwf, ok := rwFactory.(*rewriter.SentioNetworkFactory); ok && rwf != nil {
			physicalDB = rwf.PhysicalDatabase()
		}
		// Every rewriter rejection fails closed (spec 2026-09-26 T8); only a
		// transport failure may fail open, and only without storage integrity.
		rewritePlug = &rewrite.Plugin{
			Factory:               rwFactory,
			PhysicalDatabase:      physicalDB,
			Observer:              obs,
			FailOpenOnUnavailable: cfg.Rewriter.FailOpenOnUnavailable && !siOptions.Enabled,
		}
		if siOptions.Enabled {
			rewritePlug.RequiredStorageIntegrityContractVersion = rewriter.StorageIntegrityContractV2
			rewritePlug.Extension = sirewrite.NewQueryExtension(siState)
		}
	}

	if rewritePlug != nil {
		queryPlugins = append(queryPlugins, rewritePlug)
	}
	// sitablestate reads the rewriter's classification and the query's
	// snapshot, so it runs right after rewrite and before the SI ingress and
	// commitgate (spec 2026-09-24 §7.1). With the host's replica-read counter
	// it also admits each read only before the host's fence and checks it
	// against the current snapshot of the state rewrite took the query's
	// snapshot from, and ends it when the query completes or its session
	// closes (spec 2026-10-14 §11).
	if siOptions.Enabled {
		gate := &sitablestate.Plugin{ReplicaReads: opts.StorageIntegrityReplicaReads}
		queryPlugins = append(queryPlugins, gate)
		if opts.StorageIntegrityReplicaReads != nil {
			gate.TableState = siState
			queryCompletePlugins = append(queryCompletePlugins, gate)
			closePlugins = append(closePlugins, gate)
		}
		log.Infow("storage-integrity table-state gate enabled", "table_state", storageIntegrityTableStateLabel(siStatic))
	}

	var storageIntegrityIngress *storageintegrity.Plugin
	var storageIntegrityMergeGuard *StorageIntegrityMergeSupervisor
	var storageIntegrityRuntime *StorageIntegrityIngress
	if cfg.StorageIntegrity.Ingress.Enabled {
		// Spec 2026-10-09 D17: writes are open to every database writer, so the
		// ingress cannot start without the host's contract predicate — whether
		// or not an allowlist is configured. It is resolved before the runtime
		// consumer is built, so a refusal tears nothing down.
		ingressWriters, ok := reg.(registry.WriterAccess)
		if !ok || isNilInterface(ingressWriters) {
			return nil, errors.New("storage_integrity.ingress requires a registry that implements WriterAccess (contract isDatabaseWriter)")
		}
		admissionConsumer := opts.StorageIntegrityAdmissionConsumer
		if cfg.StorageIntegrity.Runtime.Enabled {
			if admissionConsumer != nil {
				return nil, fmt.Errorf("storage_integrity.runtime.enabled cannot be combined with StorageIntegrityAdmissionConsumer")
			}
			consumer, guard, err := buildStorageIntegrityRuntimeConsumer(cfg.StorageIntegrity.Runtime, siState, siStatic, opts.StorageIntegrityRuntime)
			if err != nil {
				return nil, err
			}
			if !isNilInterface(opts.StorageIntegrityWriteMeter) {
				consumer.SetWriteMeter(opts.StorageIntegrityWriteMeter)
			}
			consumer.SetAccountBudgetRetryAfter(cfg.StorageIntegrity.Ingress.AccountBudgetRetryAfter.Duration)
			admissionConsumer = consumer
			storageIntegrityMergeGuard = guard
			storageIntegrityRuntime = consumer
			pushTeardown(consumer.Close)
		}
		if admissionConsumer == nil {
			return nil, fmt.Errorf("storage_integrity.ingress admission consumer is required when enabled")
		}
		ingressCfg := cfg.StorageIntegrity.Ingress
		// With storage integrity enabled the ingress reads each query's
		// snapshot; the declared-schema loader serves only the disabled case,
		// where a rewriter marks the table SI on its own.
		var ingressSchemas sinetwork.TableSchemas
		if !siOptions.Enabled {
			ingressSchemas, err = resolveTableSchemas(opts, reg, "storage_integrity.ingress")
			if err != nil {
				return nil, err
			}
		}
		// The indexer address belongs here as much as it does on the
		// ordinary auth path. The agent sidecar in front of a co-located
		// indexer runs with -agent-driver and marks every query it signs
		// with SQL_sentio_driver, and that traffic is exactly what this
		// ingress admits. Built with an empty address, the validator
		// refuses the marker outright and the signed INSERT never reaches
		// the lane.
		//
		// Platform operators stay unset deliberately: the ingress is not an
		// operator surface, so an operator-marked statement is refused
		// rather than admitted on an allow-list this config does not carry.
		ingressValidator := auth.NewEthValidator(
			ingressCfg.AllowedAddresses,
			ingressCfg.MaxTokenAge.Duration,
			true,
			false,
			indexerAddr,
			nil,
		)
		quotaCfg := ingressCfg.AccountQuota
		accountQuota, err := storageintegrity.NewAccountQuota(storageintegrity.AccountQuotaConfig{
			Mode:                storageintegrity.AccountQuotaMode(quotaCfg.Mode),
			StatementsPerSecond: quotaCfg.StatementsPerSecond,
			StatementBurst:      float64(quotaCfg.StatementBurst),
			BytesPerSecond:      float64(quotaCfg.BytesPerSecond),
			ByteBurst:           float64(quotaCfg.ByteBurst),
		})
		if err != nil {
			return nil, fmt.Errorf("storage_integrity.ingress.account_quota: %w", err)
		}
		storageIntegrityIngress = storageintegrity.New(storageintegrity.Config{
			Enabled:           true,
			AuthValidator:     siauth.NewValidator(ingressValidator),
			Purpose:           auth.QueryPurpose,
			RequestTimeout:    ingressCfg.RequestTimeout.Duration,
			MaxPayloadBytes:   ingressCfg.MaxPayloadBytes,
			AdmissionConsumer: admissionConsumer,
			TableSchemas:      ingressSchemas,
			NetworkID:         ingressCfg.NetworkID,
			// Enabled: sitablestate already refuses a query without its
			// snapshot; the ingress refuses too rather than trust the order.
			RequireTableSnapshot: siOptions.Enabled,
			Writers:              ingressWriters,
			Operators:            reg,
			DeniedAddresses:      ingressCfg.DeniedAddresses,
			AllowedAddresses:     ingressCfg.AllowedAddresses,
			ClientLanesEnabled:   opts.StorageIntegrityClientLanes,
			AccountQuota:         accountQuota,
		})
		queryPlugins = append(queryPlugins, storageIntegrityIngress)
		strictDataPlugins = append(strictDataPlugins, storageIntegrityIngress)
		queryInputCompleteStrictPlugins = append(queryInputCompleteStrictPlugins, storageIntegrityIngress)
		queryInputCompletePlugins = append(queryInputCompletePlugins, storageIntegrityIngress)
		queryAbortPlugins = append(queryAbortPlugins, storageIntegrityIngress)
		closePlugins = append(closePlugins, storageIntegrityIngress)
		log.Infow("storage_integrity ingress enabled",
			"network_id", ingressCfg.NetworkID,
			"requires_table_snapshot", storageIntegrityIngress.RequiresTableSnapshot(),
			"declared_schema_source", storageIntegrityIngress.ResolvesDeclaredSchemas(),
			"allowed_addresses", len(ingressCfg.AllowedAddresses),
			"denied_addresses", len(ingressCfg.DeniedAddresses),
			"max_token_age", ingressCfg.MaxTokenAge.Duration,
			"request_timeout", ingressCfg.RequestTimeout.Duration,
			"max_payload_bytes", ingressCfg.MaxPayloadBytes,
			"runtime_enabled", cfg.StorageIntegrity.Runtime.Enabled,
			"client_lanes_port", opts.StorageIntegrityClientLanes != nil,
			"account_quota_mode", accountQuota.Mode(),
		)
	}

	// indexing_usage runs *after* the rewriter so it can read the
	// classified StatementType + AccessedTables it populates.
	if iuPlugin != nil {
		queryPlugins = append(queryPlugins, iuPlugin)
	}

	var cgPlug *commitgate.Plugin
	if len(opts.CommitGateObservers) > 0 {
		cgPlug = commitgate.NewPlugin(opts.CommitGateObservers)
		queryPlugins = append(queryPlugins, cgPlug)
		querySuccessPlugins = append(querySuccessPlugins, cgPlug)
		queryCompletePlugins = append(queryCompletePlugins, cgPlug)
		log.Infow("commitgate enabled",
			"observers", len(opts.CommitGateObservers),
			"subscribed_types", cgPlug.SubscribedTypes(),
		)
	}

	queryPlugins = append(queryPlugins,
		&routeplugin.Signer{Signer: routeRelaySigner(opts.Signer, relaySigner, peerSigner), Observer: obs},
		metrics,
	)

	connLifecycle := []plugin.ConnLifecyclePlugin{metrics}
	exceptionPlugins := []plugin.ExceptionPlugin{}
	if rewritePlug != nil {
		connLifecycle = append(connLifecycle, rewritePlug)
		closePlugins = append(closePlugins, rewritePlug)
		exceptionPlugins = append(exceptionPlugins, rewritePlug)
	}
	if cgPlug != nil {
		exceptionPlugins = append(exceptionPlugins, cgPlug)
	}
	exceptionPlugins = append(exceptionPlugins, metrics)

	helloPlugins := []plugin.HelloPlugin{
		// Stripper refuses any route whose target is not an advertised peer
		// housegate or whose inner user is not one this proxy emits: a
		// routed session skips credential replacement and auth.
		routeStripper(reg, credProvider, peerSigner, opts.GetIndexerId, cfg.IndexerID),
		&credential.Plugin{
			Provider:         credProvider,
			PeerValidator:    peerValidator,
			GetSelfIndexerID: opts.GetIndexerId,
		},
		forwardPlug,
		sessstatePlug,
	}
	if rewritePlug != nil {
		helloPlugins = append(helloPlugins, rewritePlug)
	}

	chain := &plugin.PluginChain{
		ConnLifecyclePlugins:            connLifecycle,
		HandshakeCompletePlugins:        []plugin.HandshakeCompletePlugin{metrics},
		HelloPlugins:                    helloPlugins,
		QueryPlugins:                    queryPlugins,
		StrictDataPlugins:               strictDataPlugins,
		QueryInputCompleteStrictPlugins: queryInputCompleteStrictPlugins,
		DataPlugins:                     dataPlugins,
		QueryCompletePlugins:            queryCompletePlugins,
		QueryInputCompletePlugins:       queryInputCompletePlugins,
		QueryAbortPlugins:               queryAbortPlugins,
		QuerySuccessPlugins:             querySuccessPlugins,
		ClosePlugins:                    closePlugins,
		ExceptionPlugins:                exceptionPlugins,
	}

	selfPort := selfListenPort(cfg.Listen)
	const maxRouterOnlyDialAttempts = 3
	dialer := func(ctx context.Context, sess chsession.Session) (*chproto.Codec, error) {
		// Plugin-set route target (e.g. forward.Plugin's USE pivot, or
		// routeplugin's __route__ envelope) wins over every other path.
		if target := routeplugin.RouteTarget(sess.State()); target != "" {
			// A route target must be an address the network state
			// advertises as a housegate (a forward pivot or a rewriter
			// remote() route). Stripper already refuses any other; this
			// re-check keeps the dialer fail-closed for every setter.
			if _, err := registry.HousegateIndexersForEndpoint(routeTopology(reg), target); err != nil {
				return nil, fmt.Errorf("refusing to dial route target: %w", err)
			}
			return dialEndpoint(ctx, target, cfg.DialTimeout.Duration, peerTLS)
		}
		// Local replica pool — present only when cfg.Shard is set.
		if clusterIface != nil {
			pc, err := clusterIface.GetConnection(ctx)
			if err != nil {
				return nil, fmt.Errorf("cluster GetConnection: %w", err)
			}
			return chproto.NewCodec(pc, chproto.DirToUpstream), nil
		}
		// Static upstream fallback (single-replica or test fixtures).
		if cfg.Upstream != "" {
			return dialRaw(ctx, cfg.Upstream, cfg.DialTimeout.Duration)
		}
		// Router-only deployment: no shard, no upstream — forward every
		// session to a random bound peer discovered via NetworkState.
		// Three dial attempts cover the common case where the first
		// random pick is briefly unreachable.
		if reg == nil {
			return nil, fmt.Errorf("no cluster manager, no upstream, and no NetworkState — nowhere to forward")
		}
		var lastErr error
		for i := 0; i < maxRouterOnlyDialAttempts; i++ {
			target, err := pickRandomBoundProxy(reg, selfPort)
			if err != nil {
				return nil, err
			}
			codec, err := dialEndpoint(ctx, target, cfg.DialTimeout.Duration, peerTLS)
			if err == nil {
				log.Infow("router-only: bound peer", "target", target, "attempt", i+1)
				return codec, nil
			}
			lastErr = err
			log.Warnfe(err, "router-only: dial %s failed (attempt %d/%d)", target, i+1, maxRouterOnlyDialAttempts)
			obs.Error("dial", err)
		}
		return nil, fmt.Errorf("router-only: all %d dial attempts failed: %w", maxRouterOnlyDialAttempts, lastErr)
	}

	srv := proxy.NewServerWithObserver(chain, dialer, obs)
	srv.ShutdownTimeout = cfg.ShutdownTimeout.Duration
	srv.Limits = clientConnLimits(cfg)
	setRefusalHooks(srv)

	listeners := []serverListener{
		{Runner: &proxyServerRunner{server: srv}, ListenAddr: cfg.Listen, Label: "external"},
	}

	if cfg.InternalListen != "" {
		internalSrv := proxy.NewServerWithObserver(chain, dialer, obs)
		internalSrv.ShutdownTimeout = cfg.ShutdownTimeout.Duration
		internalSrv.Limits = clientConnLimits(cfg)
		setRefusalHooks(internalSrv)
		// The internal port is for peer housegates only, but reaching it
		// proves nothing: only the listener is marked here, and
		// credential.Plugin refuses any hello on it that is not a valid
		// __peer__ login. Peer trust comes from that login alone.
		internalSrv.PreflagSession = func(st *chsession.SessionState) {
			st.IsInternalPort = true
		}
		listeners = append(listeners, serverListener{
			Runner:     &proxyServerRunner{server: internalSrv},
			ListenAddr: cfg.InternalListen,
			Label:      "internal",
		})
	}

	if cfg.ReplicationProxy.Keeper.Enabled {
		keeperSrv, err := replicationproxy.NewKeeperServer(replicationproxy.KeeperOptions{
			Upstreams:   cfg.ReplicationProxy.Keeper.Upstreams,
			DialTimeout: cfg.ReplicationProxy.Keeper.DialTimeout.Duration,
		})
		if err != nil {
			return nil, fmt.Errorf("build replication keeper listener: %w", err)
		}
		listeners = append(listeners, serverListener{
			Runner:     serveFuncRunner{serve: keeperSrv.Serve},
			ListenAddr: cfg.ReplicationProxy.Keeper.Listen,
			Label:      "replication-keeper",
		})
	}

	if cfg.ReplicationProxy.Interserver.Enabled {
		interserverPeerAuth, err := buildReplicationInterserverPeerAuth(cfg, peerSigner, peerValidator)
		if err != nil {
			return nil, err
		}
		interserverRoutes, err := buildReplicationInterserverRoutes(cfg.ReplicationProxy.Interserver.Routes)
		if err != nil {
			return nil, err
		}
		interserverSrv, err := replicationproxy.NewInterserverServer(replicationproxy.InterserverOptions{
			SelfIndexerID: selfIndexerID,
			LocalUpstream: cfg.ReplicationProxy.Interserver.LocalUpstream,
			Routes:        interserverRoutes,
			PeerAuth:      interserverPeerAuth,
			DialTimeout:   cfg.ReplicationProxy.Interserver.DialTimeout.Duration,
			ReadTimeout:   cfg.ReplicationProxy.Interserver.ReadTimeout.Duration,
			WriteTimeout:  cfg.ReplicationProxy.Interserver.WriteTimeout.Duration,
		})
		if err != nil {
			return nil, fmt.Errorf("build replication interserver listener: %w", err)
		}
		listeners = append(listeners, serverListener{
			Runner:     serveFuncRunner{serve: interserverSrv.Serve},
			ListenAddr: cfg.ReplicationProxy.Interserver.Listen,
			Label:      "replication-interserver",
		})
	}

	// Downstream-metrics Collector (host + runtime + per-replica ClickHouse).
	// Started in preServe (mirroring libCluster.Start), stopped via the run ctx;
	// its poller connections are closed on teardown.
	metricsCollector, metricsRegistry, metricsCleanup := buildCollector(*cfg, credProvider, selfIndexerID)
	if metricsCleanup != nil {
		pushTeardown(metricsCleanup)
	}

	// Upstream grants check (housegate/housegate#341): at startup in
	// preServe, then every chgrants.RecheckInterval until the run ctx ends.
	grantsChecker := buildGrantsChecker(cfg, credProvider, !isNilInterface(opts.Cluster))

	return &builtServer{
		listeners:       listeners,
		metricsRegistry: metricsRegistry,
		preServe: func(ctx context.Context) error {
			if err := startStorageIntegrityRuntime(ctx, storageIntegrityRuntime, storageIntegrityMergeGuard, siStatic != nil, opts.StorageIntegrityRuntime.RecoveryGate); err != nil {
				return err
			}
			if storageIntegrityMergeGuard != nil {
				log.Info("storage_integrity merge guard asserted")
			}
			if libCluster != nil {
				libCluster.Start(ctx)
				if cfg.Shard != nil {
					log.Infow("cluster manager started", "shard", libCluster.Shard().Name)
				} else {
					log.Infow("cluster manager started in single-replica mode", "upstream", cfg.Upstream)
				}
			}
			if metricsCollector != nil {
				go metricsCollector.Start(ctx)
				log.Infow("metrics collector started", "interval", cfg.Observability.Collector.Interval.Duration)
			}
			if grantsChecker != nil {
				// Only enforce mode holds startup for the check; warn mode
				// checks in the background so a slow or absent ClickHouse
				// never delays listening.
				if grantsChecker.Mode == chgrants.ModeEnforce {
					if err := grantsChecker.Startup(ctx); err != nil {
						return err
					}
					go grantsChecker.Run(ctx, chgrants.RecheckInterval)
				} else {
					go func() {
						_ = grantsChecker.Startup(ctx)
						grantsChecker.Run(ctx, chgrants.RecheckInterval)
					}()
				}
			}
			return nil
		},
		teardown: func() {
			// Reverse order, mirroring runServer's defer stack.
			for i := len(teardownStack) - 1; i >= 0; i-- {
				teardownStack[i]()
			}
		},
	}, nil
}

func buildReplicationInterserverPeerAuth(cfg *config.Config, peerSigner auth.PeerSigner, peerValidator auth.PeerValidator) (*replicationproxy.InterserverPeerAuth, error) {
	ttl := cfg.PeerTokenTTL.Duration
	if ttl <= 0 {
		ttl = defaultReplicationInterserverPeerTokenTTL
	}
	peerAuth, err := replicationproxy.NewInterserverPeerAuth(replicationproxy.InterserverPeerAuthOptions{
		Signer:      peerSigner,
		Validator:   peerValidator,
		TokenTTL:    ttl,
		UserHeader:  cfg.ReplicationProxy.Interserver.PeerUserHeader,
		TokenHeader: cfg.ReplicationProxy.Interserver.PeerTokenHeader,
	})
	if err != nil {
		return nil, fmt.Errorf("build replication interserver peer auth: %w", err)
	}
	return peerAuth, nil
}

func buildReplicationInterserverRoutes(routes []config.ReplicationProxyInterserverRoute) ([]replicationproxy.InterserverRoute, error) {
	out := make([]replicationproxy.InterserverRoute, 0, len(routes))
	for _, route := range routes {
		targetIndexerID, err := strconv.ParseUint(route.Peer, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("replication interserver route peer %q must be a decimal target indexer id: %w", route.Peer, err)
		}
		out = append(out, replicationproxy.InterserverRoute{
			Peer:            route.Peer,
			TargetIndexerID: targetIndexerID,
			Upstream:        route.Upstream,
		})
	}
	return out, nil
}

func buildAgent(opts Options, rf *redisFactory) (*builtServer, error) {
	return buildAgentWithMaterializerBuilder(opts, rf, buildMaterializer)
}

func buildAgentWithMaterializerBuilder(
	opts Options,
	rf *redisFactory,
	materializerBuilder func(*config.Config) (rewriter.Materializer, error),
) (*builtServer, error) {
	return buildAgentWithBuilders(opts, rf, materializerBuilder,
		func(dial func(context.Context, string) (net.Conn, error), signer auth.Signer) inlineValuesEvaluator {
			return sistatement.NewUpstreamValuesEvaluator(dial, signer)
		})
}

type inlineValuesEvaluator interface {
	sistatement.ValuesEvaluator
	Close() error
}

func buildAgentWithBuilders(
	opts Options,
	rf *redisFactory,
	materializerBuilder func(*config.Config) (rewriter.Materializer, error),
	evaluatorBuilder func(func(context.Context, string) (net.Conn, error), auth.Signer) inlineValuesEvaluator,
) (*builtServer, error) {
	cfg := opts.Config
	upstreamTLS, err := agentUpstreamTLS(cfg, agentTopology(opts, rf, nil))
	if err != nil {
		return nil, err
	}
	// Config.Validate already enforces these; the same rule runs here so a host
	// that constructs the agent directly gets the identical startup refusal.
	if prereq := errors.Join(cfg.StorageIntegrity.Agent.InlineValuesPrerequisiteErrors(cfg.Materialize.Enabled)...); prereq != nil {
		return nil, prereq
	}

	var signer auth.Signer
	if opts.Signer != nil {
		signer = opts.Signer
	} else {
		s, err := auth.NewRelaySigner(cfg.Agent.PrivateKeyHex)
		if err != nil {
			return nil, fmt.Errorf("failed to create agent signer: %w", err)
		}
		signer = s
	}

	obs := proxy.NewMetricsObserver()
	metrics := metricsplugin.New(obs)

	// materialize runs first in the query chain (before the statement and agent
	// signers)
	// so that, when enabled, the signed and forwarded SQL are identical —
	// non-deterministic functions are already resolved to constants by
	// the time either JWS binds the query body.
	queryPlugins := []plugin.QueryPlugin{}
	var helloPlugins []plugin.HelloPlugin
	var strictDataPlugins []plugin.StrictDataPlugin
	var inputCompleteStrictPlugins []plugin.QueryInputCompleteStrictPlugin
	var abortPlugins []plugin.QueryAbortPlugin
	var successPlugins []plugin.QuerySuccessPlugin
	var completePlugins []plugin.QueryCompletePlugin
	var closePlugins []plugin.ClosePlugin
	var handshakePlugins []plugin.HandshakeCompletePlugin
	exceptionPlugins := []plugin.ExceptionPlugin{metrics}
	var materializerClose func()
	var evaluatorClose func()
	// siClose releases the client_seq counter's flock: on a failed build and
	// at teardown, so a same-process rebuild can reopen it.
	var siClose func()
	buildSucceeded := false
	defer func() {
		if buildSucceeded {
			return
		}
		if materializerClose != nil {
			materializerClose()
		}
		if evaluatorClose != nil {
			evaluatorClose()
		}
		if siClose != nil {
			siClose()
		}
	}()
	inlineEnabled := cfg.StorageIntegrity.Agent.InlineValues.Enabled
	if cfg.Materialize.Enabled {
		m, err := materializerBuilder(cfg)
		switch {
		case err != nil && cfg.Materialize.Optional:
			// Spec 2026-10-09 §6.4: the implicit native default degrades to
			// streaming FORMAT inserts only; inline VALUES then gets the
			// server's actionable refusal.
			log.Warnw("agent: native engine unavailable; inline INSERT ... VALUES is disabled (streaming FORMAT inserts keep working)",
				"release", cfg.Materialize.NativeLibraryRelease, "err", err)
			inlineEnabled = false
		case err != nil:
			return nil, fmt.Errorf("materialize: %w", err) // startup fail-fast
		default:
			materializerClose = func() { _ = m.Close() }
			// Random-pool size (cfg.Materialize.RandomPoolSize) is applied
			// materializer-side in buildMaterializer, not on the plugin —
			// don't re-add a PoolSize field here.
			mp := &materialize.Plugin{Materializer: m, Observer: obs}
			if cfg.Materialize.Implicit {
				// The quickstart enabled it for the inline VALUES lane only:
				// leave every other statement, SELECT and INSERT ... SELECT
				// included, with its per-row non-deterministic values (final
				// review I3). An explicit materialize.enabled rewrites all.
				mp.Scope = sistatement.IsInlineValuesCandidate
			}
			queryPlugins = append(queryPlugins, mp)
			scope := "every query"
			if cfg.Materialize.Implicit {
				scope = "inline VALUES INSERTs"
			}
			log.Infow("agent materialize enabled", "engine", cfg.Materialize.Engine,
				"implicit", cfg.Materialize.Implicit, "scope", scope)
		}
	}
	// Read-mode injection is independent of the SI statement lane (F20): it
	// only adds the owned setting to SELECT/WITH statements that lack one.
	if mode := cfg.StorageIntegrity.Agent.ReadMode; mode != "" {
		queryPlugins = append(queryPlugins, &sistatement.ReadModeInjector{Mode: mode})
		log.Infow("agent read mode injected on SELECTs", "read_mode", mode)
	}
	agentPlug := &agent.Plugin{Signer: signer, Observer: obs, Owner: cfg.Agent.Owner, IsDriver: cfg.Agent.Driver}

	// Construct the session selector once, before constructing inline evaluation.
	// Selection remains per session; a helper reconnects to that selected endpoint.
	routingAccount := strings.ToLower(cfg.Agent.Owner)
	if routingAccount == "" {
		routingAccount = signer.Address()
	}
	dialer, err := buildAgentDialer(opts, rf, signer.Address(), routingAccount, obs)
	if err != nil {
		return nil, err
	}

	// The SI statement plugin runs after materialization so it signs the final
	// SQL, and before agentPlug so both tokens bind the same body. The
	// statement id is not final when OnQuery mints SQL_x_auth_token: the SI
	// plugin reserves client_seq and writes the statement id only at the
	// strict input-complete boundary (spec 2026-10-09 D16), and the auth token
	// does not bind the query id. Deferred payload collection can outlive the
	// auth token's max age, so the same agentPlug instance also refreshes that
	// token at the strict input-complete boundary, after the SI plugin. siPlug
	// also joins the exception chain to recycle a seq the server proved unspent.
	if cfg.StorageIntegrity.Agent.Enabled {
		stmtSigner, err := siauth.StatementSignerFor(signer)
		if err != nil {
			return nil, fmt.Errorf("storage_integrity.agent: %w", err)
		}
		var reg registry.Registry
		if opts.StorageIntegrityTableSchemas == nil {
			var err error
			reg, err = agentNetworkState(opts, rf)
			if err != nil {
				return nil, fmt.Errorf("storage_integrity.agent: %w", err)
			}
		}
		siOpts, stateLabel, err := agentStatementOptions(cfg, opts, reg, signer.Address())
		if err != nil {
			return nil, err
		}
		if seq := siOpts.Seq; seq != nil {
			// Released on every build error until the plugin owns it.
			siClose = func() { _ = seq.Close() }
		}
		inlineCfg := cfg.StorageIntegrity.Agent.InlineValues
		var evaluator sistatement.ValuesEvaluator
		if inlineEnabled {
			if dialer == nil {
				return nil, fmt.Errorf("storage_integrity.agent.inline_values requires an upstream dialer")
			}
			up := evaluatorBuilder(func(ctx context.Context, address string) (net.Conn, error) {
				// Never invoke the per-session selector here: the request carries
				// the exact endpoint selected by this query's current session.
				codec, err := dialEndpoint(ctx, address, cfg.DialTimeout.Duration, upstreamTLS)
				if err != nil {
					return nil, err
				}
				return codec.Conn().(net.Conn), nil
			}, signer)
			if up != nil {
				evaluator = up
				evaluatorClose = func() { _ = up.Close() }
			}
			log.Infow("storage_integrity agent inline VALUES enabled",
				"evaluation_timeout", inlineCfg.EvaluationTimeout.Duration, "max_rows", inlineCfg.MaxRows)
		}
		siOpts.Signer = stmtSigner
		siOpts.Evaluator = evaluator
		siOpts.InlineValues.Enabled = inlineEnabled
		siOpts.Observer = sistatement.Metrics{}
		siPlug, err := sistatement.New(siOpts)
		if err != nil {
			return nil, fmt.Errorf("storage_integrity.agent: %w", err)
		}
		// The plugin owns the eager counter and every counter its lazy opener
		// hands out.
		siClose = func() { _ = siPlug.Close() }
		helloPlugins = append(helloPlugins, &sessionstate.Plugin{})
		queryPlugins = append(queryPlugins, siPlug)
		strictDataPlugins = append(strictDataPlugins, siPlug)
		inputCompleteStrictPlugins = append(inputCompleteStrictPlugins, siPlug, agentPlug)
		abortPlugins = append(abortPlugins, siPlug)
		successPlugins = append(successPlugins, siPlug)
		completePlugins = append(completePlugins, siPlug)
		closePlugins = append(closePlugins, siPlug)
		handshakePlugins = append(handshakePlugins, siPlug)
		exceptionPlugins = append([]plugin.ExceptionPlugin{siPlug}, exceptionPlugins...)
		log.Infow("storage_integrity agent statement plugin enabled",
			"network_id", cfg.StorageIntegrity.Agent.NetworkID,
			"discovery", siOpts.Discovery != nil,
			"state_dir", stateLabel,
			"lanes", agentLanesLabel(cfg.StorageIntegrity.Agent.Lanes),
			"max_inflight_per_lane", siOpts.MaxInflightPerLane,
			"writer_precheck", siOpts.WriterPrecheck,
			"upstream_switch", siOpts.Hosting != nil && !siOpts.PinnedUpstream,
			"max_payload_bytes", cfg.StorageIntegrity.Agent.MaxPayloadBytes)
	}
	queryPlugins = append(queryPlugins,
		agentPlug,
		metrics,
	)

	chain := &plugin.PluginChain{
		ConnLifecyclePlugins:            []plugin.ConnLifecyclePlugin{metrics},
		HelloPlugins:                    helloPlugins,
		HandshakeCompletePlugins:        append(handshakePlugins, metrics),
		QueryPlugins:                    queryPlugins,
		StrictDataPlugins:               strictDataPlugins,
		QueryInputCompleteStrictPlugins: inputCompleteStrictPlugins,
		QueryAbortPlugins:               abortPlugins,
		QuerySuccessPlugins:             successPlugins,
		QueryCompletePlugins:            completePlugins,
		ExceptionPlugins:                exceptionPlugins,
		ClosePlugins:                    closePlugins,
	}

	srv := proxy.NewServerWithObserver(chain, dialer, obs)
	srv.ShutdownTimeout = cfg.ShutdownTimeout.Duration
	srv.Limits = clientConnLimits(cfg)
	setRefusalHooks(srv)
	failover, err := buildAgentReplicaFailover(opts, rf)
	if err != nil {
		return nil, err
	}
	if failover != nil {
		srv.UpstreamFailover = failover
		// Failover runs only without a pinned upstream, so its candidates
		// are advertised addresses dialed like every discovered upstream.
		srv.FailoverTLS = upstreamTLS
		log.Infow("agent replica read failover enabled: a read its owner refuses as quarantined, or a session whose owner cannot be reached, moves to a host serving the owner's copy",
			"network_state_source", cfg.NetworkState.Source)
	}

	built := &builtServer{
		listeners: []serverListener{
			{Runner: &proxyServerRunner{server: srv}, ListenAddr: cfg.Listen, Label: "agent"},
		},
		preServe: func(context.Context) error { return nil },
		teardown: func() {
			if materializerClose != nil {
				materializerClose()
			}
			if evaluatorClose != nil {
				evaluatorClose()
			}
			if siClose != nil {
				siClose()
			}
		},
	}
	buildSucceeded = true
	return built, nil
}

// agentNetworkState resolves the agent's registry. A host-injected registry
// wins; otherwise the configured YAML/RPC source is loaded.
func agentNetworkState(opts Options, rf *redisFactory) (registry.Registry, error) {
	if opts.NetworkState != nil {
		return opts.NetworkState, nil
	}
	return loadNetworkState(opts.Config, rf)
}

// resolveTableSchemas selects the declared-schema source used to bind SI
// statement envelopes. Routing-only Registry implementations may omit schema
// content, so embedders can supply the narrower interface independently.
func resolveTableSchemas(opts Options, reg registry.Registry, feature string) (sinetwork.TableSchemas, error) {
	if opts.StorageIntegrityTableSchemas != nil {
		return opts.StorageIntegrityTableSchemas, nil
	}
	if schemas := sinetwork.PortsOf(reg).Schemas; schemas != nil {
		return schemas, nil
	}
	return nil, fmt.Errorf("%s requires a NetworkState that implements sinetwork.TableSchemas (YAML source or host-injected state); set Options.StorageIntegrityTableSchemas explicitly otherwise", feature)
}

// resolveAgentTableStatuses selects the agent's per-INSERT table status source
// (spec 2026-09-24 §10.2): a host-injected declared-schema source, then a
// registry that answers sentio_getStorageIntegrityTableStatus (RpcNetworkState),
// then a registry with declared schemas (the YAML table_schemas fixture). A
// declared-schema source reports its declared tables Active and every other
// table Ordinary. fromRegistry reports the second case, where every answer
// is a lookup worth caching; callers must not compare interfaces to find it
// out, since a host registry's dynamic type may not be comparable.
func resolveAgentTableStatuses(opts Options, reg registry.Registry) (statuses sinetwork.TableStatuses, fromRegistry bool, err error) {
	if opts.StorageIntegrityTableSchemas != nil {
		return sinetwork.TableStatusesFromSchemas(opts.StorageIntegrityTableSchemas), false, nil
	}
	ports := sinetwork.PortsOf(reg)
	if ports.Statuses != nil {
		return ports.Statuses, true, nil
	}
	if ports.Schemas != nil {
		return sinetwork.TableStatusesFromSchemas(ports.Schemas), false, nil
	}
	return nil, false, fmt.Errorf("storage_integrity.agent requires a table status source: an RPC network state (sentio_getStorageIntegrityTableStatus), a YAML table_schemas fixture, or Options.StorageIntegrityTableSchemas")
}

// agentTableStatusCacheTTL bounds how long the agent reuses a table status
// answer: a burst of INSERTs costs one lookup (spec 2026-10-09 §6.4).
const agentTableStatusCacheTTL = 5 * time.Second

// agentTableStatusFailureTTL bounds how long a failed status lookup is
// reused (final review M4): an indexer that does not answer the status method
// costs three RPCs per INSERT without it. It is as short as the success TTL,
// not infoFailureTTL's minute: a failed lookup sends an INSERT into an Active
// table unsigned, which the server refuses as retryable, so a long negative
// entry would turn one transient failure into a minute of refusals.
const agentTableStatusFailureTTL = 5 * time.Second

// agentStatementOptions resolves the agent's SI statement plugin options from
// the config and the agent registry (spec 2026-10-09 §6.4): the status source
// (cached when the registry both answers it and supports discovery, i.e.
// RpcNetworkState), network-id discovery,
// the client_seq store (opened here for an explicit state_dir, lazily per
// network otherwise; the caller owns an opened Options.Seq and must close it
// if the plugin is never built), the advisory writer pre-check (off for
// the driver sidecar), and the upstream switch to the hosting indexer. reg is
// nil when the host injects the declared schemas; discovery and the switch
// then stay off. The caller sets Signer, Evaluator and Observer.
func agentStatementOptions(cfg *config.Config, opts Options, reg registry.Registry, signerAddress string) (sistatement.Options, string, error) {
	agentCfg := cfg.StorageIntegrity.Agent
	upstreamTLS, err := agentUpstreamTLS(cfg, agentTopology(opts, nil, reg))
	if err != nil {
		return sistatement.Options{}, "", err
	}
	statuses, fromRegistry, err := resolveAgentTableStatuses(opts, reg)
	if err != nil {
		return sistatement.Options{}, "", err
	}
	discovery := sinetwork.PortsOf(reg).Discovery
	if discovery != nil && fromRegistry {
		statuses = sinetwork.NewCachedTableStatuses(statuses, agentTableStatusCacheTTL, agentTableStatusFailureTTL, nil)
	}
	pinned := cfg.Agent.Upstream != ""
	var hosting registry.DatabaseHosting
	if h, ok := reg.(registry.DatabaseHosting); ok && !isNilInterface(h) {
		hosting = h
	} else if !pinned {
		log.Warnw("storage_integrity agent: the network state does not resolve database hosting (registry.DatabaseHosting), so the upstream switch to the indexer hosting an SI INSERT's database is disabled; such an INSERT runs on the session's upstream and the server decides",
			"network_state", fmt.Sprintf("%T", reg))
	}
	lanes, err := sistatement.ParseLaneMode(agentCfg.Lanes)
	if err != nil {
		return sistatement.Options{}, "", fmt.Errorf("storage_integrity.agent: %w", err)
	}
	// Last fallible step: on success the caller owns an eagerly opened Seq.
	seq, openSeq, laneDir, stateLabel, err := agentSeqOpener(agentCfg.StateDir, signerAddress, lanes, defaultAgentStateBase)
	if err != nil {
		return sistatement.Options{}, "", fmt.Errorf("storage_integrity.agent: %w", err)
	}
	dialTimeout := cfg.DialTimeout.Duration
	return sistatement.Options{
		Statuses:      statuses,
		Discovery:     discovery,
		NetworkID:     agentCfg.NetworkID,
		KeeperShardID: agentCfg.KeeperShardID,
		Seq:           seq,
		OpenSeq:       openSeq,
		Lanes:         lanes,
		// Unset means the default 16; only a plugin built directly (unit
		// tests) runs unbounded.
		MaxInflightPerLane: agentCfg.EffectiveMaxInflightPerLane(),
		LaneDir:            laneDir,
		// Task 13's host port, reused in agent mode: "client lanes are active
		// on this host's network". The plugin reads it only without RPC
		// discovery; with discovery the hosting indexer's
		// client_lanes_enabled decides.
		ClientLanesEnabled: opts.StorageIntegrityClientLanes,
		WriterPrecheck:     !cfg.Agent.Driver,
		MaxPayloadBytes:    agentCfg.MaxPayloadBytes,
		Owner:              cfg.Agent.Owner,
		IsDriver:           cfg.Agent.Driver,
		InlineValues: sistatement.InlineValuesOptions{
			Enabled:           agentCfg.InlineValues.Enabled,
			EvaluationTimeout: agentCfg.InlineValues.EvaluationTimeout.Duration,
			MaxRows:           agentCfg.InlineValues.MaxRows,
		},
		Hosting: hosting,
		// dialRaw wraps the conn in configuredAddressConn: the plugin compares
		// its UpstreamAddress with the hosting indexer's address, so without it
		// every INSERT would switch again.
		Dial: func(ctx context.Context, address string) (*chproto.Codec, error) {
			return dialEndpoint(ctx, address, dialTimeout, upstreamTLS)
		},
		PinnedUpstream: pinned,
		SwitchTimeout:  agentSwitchTimeout(dialTimeout),
	}, stateLabel, nil
}

// agentSwitchTimeout bounds one upstream switch: the hosting lookups, the
// dial and the replayed handshake. It is 10s, or the dial timeout plus 5s
// when that is longer.
func agentSwitchTimeout(dialTimeout time.Duration) time.Duration {
	return max(10*time.Second, dialTimeout+5*time.Second)
}

// defaultAgentStateBase is the running platform's default agent state base.
func defaultAgentStateBase() (string, bool) {
	home, _ := os.UserHomeDir()
	return config.DefaultAgentStateBase(runtime.GOOS, os.Getenv, home)
}

// agentSeqOpener resolves the legacy client_seq store, the client lane
// directory and a label for logs (plan decision P4).
//
// An explicit state_dir keeps one <state_dir>/<signer>.seq for every network
// (unchanged from Plan A1) and each network's client lanes for each key in
// <state_dir>/<network_id>/<signer>/lanes, mirroring the default base, so
// neither two networks nor two keys ever share a lane directory (controller
// ruling C3 as revised by final review m3: a shared pool lets a foreign key
// drain a lane's free list into up to 64 gap ranges and abandon a lane other
// keys use). With lanes off (the driver sidecar) the
// counter is opened here, at build: a directory that cannot be created or a
// counter another process holds (its flock admits a single opener) stops
// startup instead of refusing every SI INSERT later (final review I2); the
// caller owns the returned counter until the plugin takes it as Options.Seq.
// With lanes auto the counter is opened lazily, at the first statement that
// uses the legacy lane, and then shared by every network; at build the state
// directory is only created and probed for writing (a temp file is created,
// fsynced and removed), so a missing, uncreatable or read-only directory
// still stops startup (final review m1). A process that
// writes on a client lane must never take the legacy lock, or a second agent
// sharing the state directory (spec 2026-10-09 §6.5, §9.2) could not start;
// the per-lane flock is that mode's guard against two processes sharing a
// sequence (preflight F1).
//
// Without a state_dir the counter and the lanes live in
// <base>/si/<network_id>/<signer>/, already scoped by network, and are opened
// at the first SI write for that network. A failed lazy open is not
// remembered, so a later INSERT retries it. The plugin closes what it opened.
func agentSeqOpener(stateDir, signer string, lanes sistatement.LaneMode, defaultBase func() (string, bool)) (*sistatement.SeqCounter, func(string) (*sistatement.SeqCounter, error), func(string) (string, error), string, error) {
	if strings.TrimSpace(stateDir) != "" {
		laneDir := func(networkID string) (string, error) {
			if err := validNetworkDirName(networkID); err != nil {
				return "", err
			}
			return filepath.Join(stateDir, networkID, strings.ToLower(signer)), nil
		}
		if lanes == sistatement.LaneModeOff {
			seq, err := sistatement.OpenSeqCounter(stateDir, signer)
			if err != nil {
				return nil, nil, nil, "", fmt.Errorf("open client_seq counter in state_dir %s: %w", stateDir, err)
			}
			return seq, nil, laneDir, stateDir, nil
		}
		// Nothing is locked at build, but a state directory that cannot be
		// created or written still stops startup.
		if err := probeWritableDir(stateDir); err != nil {
			return nil, nil, nil, "", err
		}
		return nil, sharedSeqOpener(func() (*sistatement.SeqCounter, error) {
			return sistatement.OpenSeqCounter(stateDir, signer)
		}), laneDir, stateDir, nil
	}
	base, ok := defaultBase()
	if !ok {
		return nil, nil, nil, "", fmt.Errorf("state_dir is required on %s (no default state directory)", runtime.GOOS)
	}
	siDir := func(networkID string) (string, error) {
		if err := validNetworkDirName(networkID); err != nil {
			return "", err
		}
		return config.AgentSIStateDir(base, networkID, signer), nil
	}
	return nil, func(networkID string) (*sistatement.SeqCounter, error) {
		dir, err := siDir(networkID)
		if err != nil {
			return nil, err
		}
		return sistatement.OpenSeqCounter(dir, signer)
	}, siDir, filepath.Join(base, "si"), nil
}

// probeWritableDir creates dir when missing and proves the agent can write
// there: MkdirAll alone accepts an existing read-only directory, after which
// every SI INSERT would fail at its first lazy open. Every lane and seq file
// lives below dir, so this is the startup check for all of them.
func probeWritableDir(dir string) error {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("create state_dir %s: %w", dir, err)
	}
	f, err := os.CreateTemp(dir, ".housegate-write-probe-*")
	if err != nil {
		return fmt.Errorf("state_dir %s is not writable by the agent: %w", dir, err)
	}
	name := f.Name()
	syncErr := f.Sync()
	closeErr := f.Close()
	removeErr := os.Remove(name)
	if err := errors.Join(syncErr, closeErr, removeErr); err != nil {
		return fmt.Errorf("state_dir %s is not writable by the agent: %w", dir, err)
	}
	return nil
}

// validNetworkDirName refuses a network id that is not exactly one path
// element: the id comes from the hosting indexer and names a state directory.
func validNetworkDirName(networkID string) error {
	if networkID == "" || networkID == "." || networkID == ".." || strings.ContainsAny(networkID, `/\`) {
		return fmt.Errorf("network id %q cannot name a state directory", networkID)
	}
	return nil
}

// sharedSeqOpener opens one counter at its first successful call and returns
// it for every network: an explicit state_dir has a single
// <state_dir>/<signer>.seq, whose flock a second open in this process would
// find held. A failed open is not remembered.
func sharedSeqOpener(open func() (*sistatement.SeqCounter, error)) func(string) (*sistatement.SeqCounter, error) {
	var (
		mu     sync.Mutex
		opened *sistatement.SeqCounter
	)
	return func(string) (*sistatement.SeqCounter, error) {
		mu.Lock()
		defer mu.Unlock()
		if opened != nil {
			return opened, nil
		}
		c, err := open()
		if err != nil {
			return nil, err
		}
		opened = c
		return c, nil
	}
}

// agentLanesLabel describes storage_integrity.agent.lanes for the startup log.
func agentLanesLabel(lanes string) string {
	if lanes == "off" {
		return "off"
	}
	return "auto (a client lane once the hosting indexer reports client lanes enabled)"
}

// buildAgentDialer returns the per-session upstream dialer for agent
// mode. When cfg.Agent.Upstream is set, every dial returns that exact
// address. Otherwise, NetworkState is loaded once at build time and a
// Selector picks a random permissioned peer (or any bound peer for
// brand-new accounts) for each new session.
func buildAgentDialer(opts Options, rf *redisFactory, signerAddress, routingAccount string, obs *proxy.MetricsObserver) (func(context.Context, chsession.Session) (*chproto.Codec, error), error) {
	cfg := opts.Config

	if cfg.Agent.Upstream != "" {
		log.Infow("agent proxy mode: signing queries",
			"signer_address", signerAddress, "upstream", cfg.Agent.Upstream)
		upstreamTLS, err := agentUpstreamTLS(cfg, nil)
		if err != nil {
			return nil, err
		}
		return func(ctx context.Context, _ chsession.Session) (*chproto.Codec, error) {
			return dialEndpoint(ctx, cfg.Agent.Upstream, cfg.DialTimeout.Duration, upstreamTLS)
		}, nil
	}

	reg, err := agentNetworkState(opts, rf)
	if err != nil {
		return nil, err
	}
	if reg == nil {
		return nil, fmt.Errorf("agent auto-discovery: NetworkState is nil")
	}
	selector := &agent.Selector{
		Topology:  reg,
		Databases: reg,
		Access:    reg,
		Account:   routingAccount,
	}
	endpointTLS, err := endpointTLSConfig(cfg, func() (registry.Topology, error) { return reg, nil })
	if err != nil {
		return nil, err
	}
	log.Infow("agent proxy mode: signing queries with NetworkState upstream auto-discovery",
		"signer_address", signerAddress,
		"routing_account", routingAccount,
		"network_state_source", cfg.NetworkState.Source,
		"endpoint_tls", endpointTLS.Enabled(), "endpoint_signer_mode", endpointTLS.SignerMode())

	return func(ctx context.Context, _ chsession.Session) (*chproto.Codec, error) {
		// One *rand.Rand per Pick keeps the lock-free path goroutine-safe;
		// the cost is a single syscall per session — negligible against
		// the TCP dial that follows.
		r := rand.New(rand.NewSource(time.Now().UnixNano()))
		choice, err := selector.Pick(r)
		if err != nil {
			return nil, fmt.Errorf("agent select upstream: %w", err)
		}
		if choice.IsBootstrap {
			log.Warnw("agent bootstrap fallback: no permissioned databases for account",
				"routing_account", routingAccount, "indexer_id", choice.IndexerId, "addr", choice.Addr())
			obs.AgentBootstrapFallback()
		}
		return dialEndpoint(ctx, choice.Addr(), cfg.DialTimeout.Duration, endpointTLS)
	}, nil
}

// buildAgentReplicaFailover returns the agent's replica read failover (spec
// 2026-10-14 §11, Plan S3-C4 K46), or nil. It exists only when the agent
// discovers its upstreams (no agent.upstream pin) through a network state that
// answers replica-host discovery, which only the RPC source does: a pinned
// upstream, a YAML file and a host-injected in-memory state keep every relay
// exactly as before.
func buildAgentReplicaFailover(opts Options, rf *redisFactory) (proxy.UpstreamFailover, error) {
	cfg := opts.Config
	if cfg.Agent.Upstream != "" || (opts.NetworkState == nil && !cfg.NetworkState.IsRpcSource()) {
		return nil, nil
	}
	reg, err := agentNetworkState(opts, rf)
	if err != nil {
		return nil, err
	}
	// The agent's one replica-hosts cache lives in this value, as long as the
	// failover policy that holds it.
	discovery := sinetwork.PortsOf(reg).ReplicaHosts
	if discovery == nil {
		return nil, nil
	}
	return &sinetwork.ReplicaFailover{Discovery: discovery, Databases: reg, Topology: reg}, nil
}

// dialRaw dials a configured plaintext upstream (a local ClickHouse or a
// test fixture).
func dialRaw(ctx context.Context, addr string, timeout time.Duration) (*chproto.Codec, error) {
	return dialEndpoint(ctx, addr, timeout, nil)
}

// dialEndpoint dials addr, over TLS when tlsCfg is non-nil, and keeps the
// configured address and transport on the conn so it can be redialed.
func dialEndpoint(ctx context.Context, addr string, timeout time.Duration, tlsCfg *endpointtls.Config) (*chproto.Codec, error) {
	conn, err := tlsCfg.Dial(ctx, addr, timeout)
	if err != nil {
		return nil, fmt.Errorf("dial %s: %w", addr, err)
	}
	return chproto.NewCodec(&configuredAddressConn{
		Conn:            conn,
		upstreamAddress: addr,
		tls:             tlsCfg,
	}, chproto.DirToUpstream), nil
}

// endpointTLSConfig is the client TLS posture for dials of the endpoints
// the network state advertises: nil (plaintext) unless
// network_state.endpoint_tls is on. With network_state.endpoint_verify
// "signer" each server is checked against the signer topology registers for
// the dialed endpoint; topology is called on each dial, so it may load the
// registry lazily.
func endpointTLSConfig(cfg *config.Config, topology func() (registry.Topology, error)) (*endpointtls.Config, error) {
	if !cfg.NetworkState.EndpointTLSEnabled() {
		return nil, nil
	}
	if !cfg.NetworkState.EndpointSignerMode() {
		return endpointtls.New(cfg.NetworkState.TLSCAFile)
	}
	if topology == nil {
		return nil, errors.New("network_state.endpoint_verify \"signer\" needs a network state")
	}
	return endpointtls.NewSigner(cfg.NetworkState.EndpointChainID, func(addr string) (string, error) {
		t, err := topology()
		if err != nil {
			return "", err
		}
		if isNilInterface(t) {
			return "", errors.New("no network state to look the signer up in")
		}
		return registry.SignerForEndpoint(t, addr)
	})
}

// agentTopology returns the agent's registry for signer lookups: reg when
// the caller already holds one, otherwise agentNetworkState, loaded once on
// first use.
func agentTopology(opts Options, rf *redisFactory, reg registry.Registry) func() (registry.Topology, error) {
	if reg != nil {
		return func() (registry.Topology, error) { return reg, nil }
	}
	load := sync.OnceValues(func() (registry.Registry, error) { return agentNetworkState(opts, rf) })
	return func() (registry.Topology, error) {
		r, err := load()
		if err != nil {
			return nil, err
		}
		return r, nil
	}
}

// agentUpstreamTLS is the client TLS posture for the agent's upstream: a
// pinned agent.upstream follows agent.upstream_tls (verified by host name),
// a discovered one network_state.endpoint_tls.
func agentUpstreamTLS(cfg *config.Config, topology func() (registry.Topology, error)) (*endpointtls.Config, error) {
	if cfg.Agent.Upstream == "" {
		return endpointTLSConfig(cfg, topology)
	}
	if !cfg.Agent.UpstreamTLS {
		return nil, nil
	}
	return endpointtls.New(cfg.NetworkState.TLSCAFile)
}

// rpcTimeout mirrors RpcOptions' default for a zero dial timeout.
func rpcTimeout(d time.Duration) time.Duration {
	if d <= 0 {
		return 5 * time.Second
	}
	return d
}

// configuredAddressConn preserves the configured endpoint across DNS
// resolution. Post-commit observers need this stable identity to reconnect to
// the same ClickHouse replica that executed the statement; RemoteAddr alone
// would expose only the resolved socket address.
type configuredAddressConn struct {
	net.Conn
	upstreamAddress string
	// tls is the transport the conn was dialed with; nil is plaintext.
	tls *endpointtls.Config
}

func (c *configuredAddressConn) UpstreamAddress() string {
	return c.upstreamAddress
}

// RedialExact opens a new connection to the same resolved server with the
// same transport, verifying a TLS server under the configured host name.
func (c *configuredAddressConn) RedialExact(ctx context.Context, timeout time.Duration) (net.Conn, error) {
	conn, err := c.tls.DialExact(ctx, c.Conn.RemoteAddr(), c.upstreamAddress, timeout)
	if err != nil {
		return nil, err
	}
	return &configuredAddressConn{Conn: conn, upstreamAddress: c.upstreamAddress, tls: c.tls}, nil
}

// routeTopology is reg as a registry.Topology, or nil when no network state
// is loaded, so the route checks see a true nil and refuse.
func routeTopology(reg registry.Registry) registry.Topology {
	if isNilInterface(reg) {
		return nil
	}
	return reg
}

func pickRandomBoundProxy(topo registry.Topology, selfPort int) (string, error) {
	all := topo.AllIndexers()
	if len(all) == 0 {
		return "", fmt.Errorf("router-only: no indexer infos in network state")
	}
	addrs := make([]string, 0, len(all))
	for _, addr := range all {
		if addr.HousegatePort == 0 {
			continue
		}
		if selfPort > 0 && int(addr.HousegatePort) == selfPort && isLocalAddress(addr.Url) {
			continue
		}
		addrs = append(addrs, fmt.Sprintf("%s:%d", addr.Url, addr.HousegatePort))
	}
	if len(addrs) == 0 {
		return "", fmt.Errorf("router-only: no bound proxies (all self or unbound)")
	}
	return addrs[rand.Intn(len(addrs))], nil
}

func selfListenPort(listen string) int {
	if listen == "" {
		return 0
	}
	host := listen
	if listen[0] != ':' {
		_, p, err := net.SplitHostPort(listen)
		if err != nil {
			return 0
		}
		host = ":" + p
	}
	port, err := strconv.Atoi(host[1:])
	if err != nil {
		return 0
	}
	return port
}

func isLocalAddress(host string) bool {
	if host == "" || host == "localhost" || host == "127.0.0.1" || host == "::1" {
		return true
	}
	ifaces, err := net.InterfaceAddrs()
	if err != nil {
		return false
	}
	for _, a := range ifaces {
		if ipNet, ok := a.(*net.IPNet); ok && ipNet.IP.String() == host {
			return true
		}
	}
	return false
}

// reservedDatabaseNames renders the storage-integrity reserved databases for
// operator-facing messages, so they cannot drift from reservedns.Databases.
func reservedDatabaseNames() string {
	return strings.Join(reservedns.Databases(), " / ")
}
