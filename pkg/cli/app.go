// Package cli is the command line of housegate as a library: the flags and
// environment variables, the configuration file, the subcommands, the log output,
// the metrics server and the handling of signals.
//
// A distribution of housegate is a main package that describes itself with an
// App and passes it to Main. The App names the modules that the program includes
// and adds their flags, networks and checks.
package cli

import (
	"context"
	"errors"
	"flag"
	"os"
	"os/signal"
	"syscall"

	"github.com/housegate/housegate"
	"github.com/housegate/housegate/pkg/config"
	"github.com/housegate/housegate/pkg/log"
	"github.com/housegate/housegate/pkg/metricshttp"
)

// App describes a program. Only Name is required. Extensions keep the values of
// their flags, so one App serves one call of Main or Run at a time.
type App struct {
	// Name is the program's name in the usage texts.
	Name string
	// Modules are the optional parts of the proxy (housegate.Options.Modules).
	Modules []housegate.Module
	// Extensions add to the command line. They are called in this order.
	Extensions []Extension
	// Subcommands are verbs of the program that do something else than run a
	// proxy. Main tries them after its own (secret-*, fetch-rewriter-lib), which
	// a Subcommand cannot replace.
	Subcommands []Subcommand
	// Presets are the networks that -network can name. An agent without a config
	// file and without -network joins DefaultNetwork, or none when that is empty.
	Presets        map[string]config.AgentNetworkPreset
	DefaultNetwork string
	// Version returns the text that -version prints. Nil stands for version.Info
	// of pkg/version.
	Version func() string
}

// Subcommand is one verb: `<program> <Name> <args>` calls Run with the
// program's name and the arguments after the verb, and the process exits with
// what Run returns. Nothing of the proxy is set up for it: it parses its own
// arguments and writes to the standard streams itself. `<program> help <Name>`
// calls Run with the one argument "-h".
type Subcommand struct {
	Name string
	Run  func(program string, args []string) int
}

// Extension adds flags to the command line, usually those of a module.
//
// A flag can change the configuration of an agent (Quickstart) and be a reason to
// refuse a configuration (ValidateStandalone). There is no step that changes the
// configuration of a server. A module that needs the value of a flag shares a
// pointer with the extension and reads it in BeginServer or BeginAgent, which
// run after the flags were parsed.
//
// The flag package's global flag.CommandLine is not parsed. A program that links
// a package with flags there registers the ones it wants in RegisterFlags.
type Extension interface {
	// RegisterFlags registers the flags in fs, and sets their values back when it
	// is called again. A name that is taken panics.
	RegisterFlags(fs *flag.FlagSet)
	// Quickstart returns the extension's part of the agent quickstart, built from
	// the parsed flags, or nil when it has none, which is not a nil pointer in the
	// interface. A server calls its Validate but not its Apply.
	// explicit holds the names of all flags that the operator passed, so that such
	// a flag can win over its environment variable, also with an empty value.
	Quickstart(explicit map[string]bool) config.QuickstartExtension
	// ValidateStandalone refuses a valid configuration that this program cannot
	// run, for example because only a library host can supply what it needs. It
	// does not change cfg.
	ValidateStandalone(cfg *config.Config) error
}

// Main runs app with the arguments, the environment and the signals of the
// process, and returns the exit code: 0 after a normal end, -h or -version, 2 for
// arguments that it cannot parse, and 1 for every other error, which it logs.
// SIGINT and SIGTERM end the proxy normally.
func Main(app App) int {
	args := os.Args[1:]
	if handled, exit := secretSubcommand(app.Name, args); handled {
		return exit
	}
	if handled, exit := fetchSubcommand(app.Name, args); handled {
		return exit
	}
	if len(args) > 0 {
		// `help <verb>` is the verb's own help, as for the secret verbs.
		verb, rest := args[0], args[1:]
		if verb == "help" && len(args) > 1 {
			verb, rest = args[1], []string{"-h"}
		}
		for _, sub := range app.Subcommands {
			if sub.Name != "" && sub.Name == verb && sub.Run != nil {
				return sub.Run(app.Name, rest)
			}
		}
	}

	// Install the console handler before anything logs so our slog-based
	// pkg/log records share the zap-development format with any
	// transitive-dep logs that still flow through. Level is driven by
	// pkg/log's LevelVar so log.SetLevel still applies.
	// loadConfigWithOverrides may swap the writer to a file later.
	log.SetDefault(log.New(newConsoleHandler(os.Stderr, log.DefaultLevelVar(), true)))

	cfg, err := loadConfigWithOverrides(app, os.Args[0], args)
	if err == nil && cfg != nil {
		logStartupBanner(cfg)
		// Not before: until here a signal ends the process at once, also while it
		// waits for a configuration file or a log file that is a pipe.
		// The process ends with the proxy, so nothing releases ctx or waits for the
		// metrics server: that would let it log after the error that ends the program.
		ctx, _ := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		_, err = serve(ctx, app, cfg)
	}
	return exitCode(err)
}

// Run runs app with args, which do not include the program's name, until ctx is
// cancelled or an error occurs. It is Main without the subcommands, the signals
// and the console format of the log, and it returns the error that Main logs;
// after -h that error wraps flag.ErrHelp. The deadline of ctx is an error, its
// cancellation is not. ctx does not interrupt the reading of the configuration.
//
// Run is for tests, one call at a time: it reads the environment of the process,
// writes to os.Stdout and os.Stderr, and sets the level and, with a log file, the
// destination of the default logger of pkg/log, which stay set after it returns.
func Run(ctx context.Context, app App, args []string) error {
	cfg, err := loadConfigWithOverrides(app, app.Name, args)
	if err != nil || cfg == nil {
		return err
	}
	logStartupBanner(cfg)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	metricsStopped, err := serve(ctx, app, cfg)
	if metricsStopped != nil {
		cancel()
		<-metricsStopped
	}
	return err
}

// serve runs the proxy of cfg until ctx ends, and its metrics server, which ends
// with ctx and then closes metricsStopped (metricshttp.Start). That is nil when it
// was not started.
func serve(ctx context.Context, app App, cfg *config.Config) (metricsStopped <-chan struct{}, err error) {
	p, err := housegate.New(housegate.Options{Config: cfg, Modules: app.Modules})
	if err != nil {
		return nil, &failure{"init housegate", err}
	}
	// Construct the proxy first so the metrics server can gather its dedicated
	// collector registry alongside the default registry's init() globals.
	metricsStopped = metricshttp.Start(ctx, cfg.MetricsListen, p.MetricsRegistry(), cfg.Observability.Pprof)
	if err := p.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
		return metricsStopped, &failure{"housegate stopped", err}
	}
	return metricsStopped, nil
}

func logStartupBanner(cfg *config.Config) {
	log.Infow("housegate starting",
		"mode", cfg.Mode(), "listen", cfg.Listen, "upstream", cfg.Upstream,
		"dial_timeout", cfg.DialTimeout, "idle_timeout", cfg.IdleTimeout,
		"stats_interval", cfg.StatsInterval,
		"log_queries", cfg.Logging.Queries, "log_data", cfg.Logging.Data,
		"auth_enabled", cfg.Auth.Enabled,
	)
	if cfg.Mode() == config.ModeServer && cfg.Shard == nil && cfg.Upstream == "" {
		log.Info("router-only server: no upstream/shard configured, requests will be forwarded to bound proxies via NetworkState")
	}
	if cfg.Shard != nil && cfg.Upstream != "" {
		log.Warn("both 'shard' and 'upstream' configured; 'shard' takes priority, 'upstream' will be ignored for routing")
	}
}

// usageError is an error of the flag set, which printed it with the usage text.
type usageError struct{ error }

func (e usageError) Unwrap() error { return e.error }

// failure is an error that ends the program. msg names the step that failed.
type failure struct {
	msg string
	err error
}

func (f *failure) Error() string { return f.msg + ": " + f.err.Error() }
func (f *failure) Unwrap() error { return f.err }

// exitCode returns the exit code for an error of loadConfigWithOverrides or serve
// and logs it unless it was printed before.
func exitCode(err error) int {
	var usage usageError
	switch {
	case err == nil:
		return 0
	case errors.As(err, &usage):
		if errors.Is(usage, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	f := &failure{"housegate failed", err}
	errors.As(err, &f)
	log.Default().Slog().Log(context.Background(), log.LevelFatal, f.msg, "error", f.err)
	return 1
}
