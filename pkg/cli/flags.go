package cli

import (
	"bytes"
	"flag"
	"fmt"
	"os"
	"slices"
	"strings"

	"github.com/housegate/housegate/pkg/config"
	"github.com/housegate/housegate/pkg/log"
	"github.com/housegate/housegate/pkg/secretsload"
	"github.com/housegate/housegate/pkg/version"
)

// loadConfigWithOverrides parses CLI flags and applies them on top of
// the file/env config. A flag wins over everything. The config file wins over
// HOUSEGATE_LOG_LEVEL and the variables that config.Default reads, while
// HOUSEGATE_LOG_FILE and the variables of the agent quickstart win over the file.
// program is the name above the list of flags.
//
// It returns the validated configuration, or nil without an error after -version.
// The errors are a usageError or a *failure.
func loadConfigWithOverrides(app App, program string, args []string) (*config.Config, error) {
	fs := flag.NewFlagSet(program, flag.ContinueOnError)
	showVersion := fs.Bool("version", false, "print version information and exit")
	configPath := fs.String("config", os.Getenv("HOUSEGATE_CONFIG"), "path to JSON config file (optional)")

	agentMode := fs.Bool("agent", false, "enable agent mode (token-signing pass-through proxy)")
	// The text of a program with a default network is what it was: such a
	// program never forwards to this machine by default.
	agentUpstreamHelp := "server-side proxy address, e.g. 10.0.0.8:9001 (required in agent mode)"
	if app.DefaultNetwork == "" {
		agentUpstreamHelp = fmt.Sprintf("server-side proxy address, e.g. 10.0.0.8:9001 (default %s for an agent without a config file, -network and -state)", config.DefaultAgentUpstream)
	}
	agentUpstream := fs.String("agent-upstream", "", agentUpstreamHelp)
	agentUpstreamTLS := fs.Bool("agent-upstream-tls", false, "dial -agent-upstream over TLS, verifying its certificate (overrides config/env HOUSEGATE_AGENT_UPSTREAM_TLS)")
	agentKey := fs.String("agent-key", "", "agent Ethereum private key hex for JWS signing; implies agent mode without a config file unless -agent is given (prefer env var HOUSEGATE_AGENT_KEY)")
	agentOwner := fs.String("agent-owner", "", "billed Ethereum address (owner) when -agent-key is an operator key (overrides config/env HOUSEGATE_AGENT_OWNER)")
	agentDriver := fs.Bool("agent-driver", false, "mark outgoing queries as indexer-driver traffic (injects SQL_sentio_driver=1; upstream still gates on signer == indexer)")
	networkHelp := "agent network preset (also HOUSEGATE_NETWORK)"
	if app.DefaultNetwork != "" {
		networkHelp = fmt.Sprintf("agent network preset (default %q without a config file; also HOUSEGATE_NETWORK)", app.DefaultNetwork)
	}
	network := fs.String("network", "", networkHelp)

	stateSource := fs.String("state", "", "NetworkState source: yaml path, redis addr, or RPC URL e.g. http://node:10003 (overrides config/env HOUSEGATE_NETWORK_STATE_SOURCE)")
	endpointTLS := fs.Bool("endpoint-tls", false, "the housegate and storage RPC endpoints indexers advertise speak TLS: dial them as verifying TLS clients (overrides config/env HOUSEGATE_NETWORK_STATE_ENDPOINT_TLS and the -network preset)")
	endpointVerify := fs.String("endpoint-verify", "", "how a TLS dial of an advertised endpoint authenticates the server: hostname (default) or signer, the indexer's registered signer (overrides config/env HOUSEGATE_NETWORK_STATE_ENDPOINT_VERIFY)")
	endpointChainID := fs.Uint64("endpoint-chain-id", 0, "chain id the indexers' endpoint certificates are bound to, required with -endpoint-verify signer (overrides config/env HOUSEGATE_NETWORK_STATE_ENDPOINT_CHAIN_ID)")
	tlsCAFile := fs.String("tls-ca-file", "", "PEM CA bundle that replaces the system roots for TLS endpoints (overrides config/env HOUSEGATE_NETWORK_STATE_TLS_CA_FILE)")
	listenAddr := fs.String("listen", "", `proxy listen address, e.g. :9001 (overrides config/env; agent default "127.0.0.1:9000" without a config file)`)
	metricsAddr := fs.String("metrics-listen", "", "Prometheus metrics listen address, e.g. :9091 (overrides config/env)")
	dialTimeout := fs.String("dial-timeout", "", "upstream dial timeout, e.g. 5s (overrides config/env)")
	idleTimeout := fs.String("idle-timeout", "", "connection idle timeout, e.g. 5m (overrides config/env)")
	logQueries := fs.Bool("log-queries", true, "log SQL query content")
	logLevel := fs.String("log-level", "", `package-default log level: "debug" / "info" / "warn" / "error" / "fatal" (overrides config/env HOUSEGATE_LOG_LEVEL)`)
	for _, ext := range app.Extensions {
		ext.RegisterFlags(fs)
	}

	if err := parseFlags(fs, args); err != nil {
		return nil, err
	}

	if *showVersion {
		text := version.Info
		if app.Version != nil {
			text = app.Version
		}
		fmt.Println(text())
		return nil, nil
	}

	// Stage-1 log-destination resolve: take effect immediately so any
	// log emitted by config.Load (e.g. "no config file provided") already
	// lands in the right place. Stage-2 below covers yaml-only configs.
	envLogFile := os.Getenv("HOUSEGATE_LOG_FILE")
	if err := logToFile(envLogFile); err != nil {
		return nil, err
	}

	if err := refuseStorageIntegrityEnv(fs); err != nil {
		return nil, err
	}

	explicitFlags := make(map[string]bool)
	fs.Visit(func(f *flag.Flag) { explicitFlags[f.Name] = true })

	cfgPath := *configPath
	cfgCleanup := func() {}
	if cfgPath != "" {
		resolved, err := secretsload.Resolve(cfgPath)
		if err != nil {
			return nil, &failure{"resolve config file", err}
		}
		cfgPath = resolved.Path
		cfgCleanup = resolved.Cleanup
	}
	cfg, cfgLoaded, err := config.LoadFile(cfgPath)
	cfgCleanup()
	if err != nil {
		return nil, &failure{"load config file", err}
	}

	if explicitFlags["agent"] {
		cfg.Agent.Mode = *agentMode
	}
	if explicitFlags["agent-upstream"] {
		cfg.Agent.Upstream = *agentUpstream
	}
	if explicitFlags["agent-upstream-tls"] {
		cfg.Agent.UpstreamTLS = *agentUpstreamTLS
	}
	if explicitFlags["agent-key"] {
		cfg.Agent.PrivateKeyHex = *agentKey
	}
	if explicitFlags["agent-owner"] {
		cfg.Agent.Owner = *agentOwner
	}
	if explicitFlags["agent-driver"] {
		cfg.Agent.Driver = *agentDriver
	}
	if explicitFlags["state"] {
		cfg.NetworkState.Source = *stateSource
	}
	if explicitFlags["endpoint-tls"] {
		v := *endpointTLS
		cfg.NetworkState.EndpointTLS = &v
	}
	if explicitFlags["endpoint-verify"] {
		cfg.NetworkState.EndpointVerify = *endpointVerify
	}
	if explicitFlags["endpoint-chain-id"] {
		cfg.NetworkState.EndpointChainID = *endpointChainID
	}
	if explicitFlags["tls-ca-file"] {
		cfg.NetworkState.TLSCAFile = *tlsCAFile
	}
	if explicitFlags["listen"] {
		cfg.Listen = *listenAddr
	}
	if explicitFlags["metrics-listen"] {
		cfg.MetricsListen = *metricsAddr
	}
	if explicitFlags["dial-timeout"] {
		var d config.Duration
		if err := d.UnmarshalText([]byte(*dialTimeout)); err != nil {
			return nil, &failure{"invalid -dial-timeout", err}
		}
		cfg.DialTimeout = d
	}
	if explicitFlags["idle-timeout"] {
		var d config.Duration
		if err := d.UnmarshalText([]byte(*idleTimeout)); err != nil {
			return nil, &failure{"invalid -idle-timeout", err}
		}
		cfg.IdleTimeout = d
	}
	if explicitFlags["log-queries"] {
		cfg.Logging.Queries = *logQueries
	}
	if explicitFlags["log-level"] {
		cfg.LogLevel = *logLevel
	} else if env := os.Getenv("HOUSEGATE_LOG_LEVEL"); env != "" && cfg.LogLevel == "" {
		cfg.LogLevel = env
	}
	// After every override: the quickstart reads the effective key,
	// upstream, network source and listen address.
	loadedFile := ""
	if cfgLoaded {
		// The operator's spelling, not a decrypted memfd path.
		loadedFile = *configPath
		if loadedFile == "" {
			loadedFile = "config.json"
		}
	}
	quickstart := agentQuickstartInputs(app, loadedFile, explicitFlags, *network)
	var exts []config.QuickstartExtension
	for _, ext := range app.Extensions {
		if q := ext.Quickstart(explicitFlags); q != nil {
			exts = append(exts, q)
		}
	}
	if err := config.ApplyAgentQuickstart(&cfg, quickstart, exts...); err != nil {
		return nil, &failure{"agent options", err}
	}

	if err := cfg.Validate(); err != nil {
		return nil, &failure{"config validation failed", err}
	}

	// Apply the resolved level before anything else logs. Validate already
	// confirmed parseability; ignore the error.
	if lv, err := log.ParseLevel(cfg.LogLevel); err == nil {
		log.SetLevel(lv)
	}

	// Stage-2 log-destination resolve: covers the yaml-only case (no env).
	if envLogFile == "" {
		if err := logToFile(cfg.LogFile); err != nil {
			return nil, err
		}
	}

	for _, ext := range app.Extensions {
		if err := ext.ValidateStandalone(&cfg); err != nil {
			return nil, &failure{"standalone config validation failed", err}
		}
	}
	return &cfg, nil
}

// storageIntegrityFlags are the flags of the storage-integrity module. A program
// without the module names where they are instead of calling them undefined.
var storageIntegrityFlags = []string{"si", "si-state-dir", "si-lanes", "si-read-mode", "si-inline-values"}

// parseFlags is fs.Parse, with one text of its own: a flag of the
// storage-integrity module that fs does not have is refused with the place
// where the module is, and with the usage text as for any flag that is not
// defined. The flag package decides what is a flag and which one is refused
// first; only what it printed for that case is replaced.
func parseFlags(fs *flag.FlagSet, args []string) error {
	out := fs.Output()
	var printed bytes.Buffer
	fs.SetOutput(&printed)
	err := fs.Parse(args)
	fs.SetOutput(out)
	if err != nil {
		if name, ok := strings.CutPrefix(err.Error(), "flag provided but not defined: -"); ok && slices.Contains(storageIntegrityFlags, name) {
			err = fmt.Errorf("-%s is a flag of the storage-integrity module, which this binary does not include: it needs %s", name, config.StorageIntegrityDistribution)
			fmt.Fprintln(out, err)
			fs.Usage()
			return usageError{err}
		}
		err = usageError{err}
	}
	_, _ = out.Write(printed.Bytes())
	return err
}

// refuseStorageIntegrityEnv refuses HOUSEGATE_SI and every HOUSEGATE_SI_ variable
// in a program that does not have the -si flags. An operator who turned on signing or safe reads
// must not get an agent that does neither. A config file is refused for the same
// reason (config.Section).
func refuseStorageIntegrityEnv(fs *flag.FlagSet) error {
	if fs.Lookup("si") != nil {
		return nil
	}
	for _, entry := range os.Environ() {
		name, value, _ := strings.Cut(entry, "=")
		if value != "" && (name == "HOUSEGATE_SI" || strings.HasPrefix(name, "HOUSEGATE_SI_")) {
			return &failure{"agent options", fmt.Errorf("%s is set, but this binary does not include the storage-integrity module: it needs %s", name, config.StorageIntegrityDistribution)}
		}
	}
	return nil
}

// agentQuickstartInputs resolves the agent-UX value of core (spec 2026-10-09
// §6.4) as an explicitly passed flag, else its env var (empty means not given),
// and records which config file was read (configFile, empty for none) and whether
// the operator chose the mode or the listen address, which the quickstart
// defaults must not override (plan decision P5). An empty env var counts as
// unset, matching config.Default.
func agentQuickstartInputs(app App, configFile string, explicit map[string]bool, network string) config.AgentQuickstart {
	if !explicit["network"] {
		network = os.Getenv("HOUSEGATE_NETWORK")
	}
	return config.AgentQuickstart{
		ConfigFileLoaded: configFile != "",
		ConfigFile:       configFile,
		AgentModeSet:     explicit["agent"] || os.Getenv("HOUSEGATE_AGENT") != "",
		ListenSet:        explicit["listen"] || os.Getenv("HOUSEGATE_LISTEN") != "",
		Network:          network,
		Presets:          app.Presets,
		DefaultNetwork:   app.DefaultNetwork,
	}
}

// logToFile redirects pkg/log to the file at path; an empty path changes
// nothing. The file stays open for the rest of the process.
func logToFile(path string) error {
	if path == "" {
		return nil
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return &failure{fmt.Sprintf("open log file %q", path), err}
	}
	// color = false: ANSI escapes don't belong in a file.
	log.SetDefault(log.New(newConsoleHandler(f, log.DefaultLevelVar(), false)))
	return nil
}
