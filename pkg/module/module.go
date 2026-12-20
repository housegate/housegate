// Package module defines the interface through which an optional part of
// housegate adds its plugins and ports to a server or an agent (internal design
// doc 2026-12-16-repo-consolidation). Core owns the interface, calls it in the
// order given below and imports no storage-integrity package; the storage-integrity module
// (github.com/sentioxyz/sentio-network/si/simodule) implements it.
//
// housegate.New calls the modules of housegate.Options in the order in which
// the host lists them, and finishes each of the steps below for all of them
// before it goes on to the next one. Teardown alone runs in the reverse order.
//
// A server build calls:
//
//  1. BeginServer, after the network state is loaded, and RewriterOptions of the
//     same module right after it. Then core builds the SQL rewriter and probes
//     it, builds the cluster manager and dials Redis.
//  2. Contribute, after core registered its query guards and before it builds
//     the forward and the rewrite plugin, which take ports from the module.
//  3. PreServe, first of all work done between binding the listeners and serving
//     them.
//  4. Teardown, when the server stops or when its build fails after Contribute.
//
// An agent build calls:
//
//  1. BeginAgent, before core builds the signer, the materializer and the
//     upstream dialer.
//  2. Contribute, after the materializer and the upstream dialer.
//  3. Teardown, when the agent stops or when its build fails after Contribute.
//
// Each step runs at most once per build, on the goroutine that called New, or
// Run or RunWith for PreServe and the last Teardown. A build that fails skips
// the steps that follow. An error that a module returns stops the startup and
// reaches the caller of New (of Run or RunWith, for PreServe) with its text
// unchanged, so it has to say what it is about.
//
// A process does not start when its configuration asks for a part of storage
// integrity that no module brings. Beyond that core trusts a module as it trusts
// itself: the rules below catch mistakes, they do not confine hostile code.
package module

import (
	"context"

	"github.com/housegate/housegate/pkg/auth"
	"github.com/housegate/housegate/pkg/chproto"
	"github.com/housegate/housegate/pkg/config"
	"github.com/housegate/housegate/pkg/plugin"
	"github.com/housegate/housegate/pkg/plugins/forward"
	"github.com/housegate/housegate/pkg/plugins/rewrite"
	"github.com/housegate/housegate/pkg/registry"
	"github.com/housegate/housegate/pkg/rewriter"
)

// Module is one optional part of housegate. A host passes its modules in
// housegate.Options.Modules. One Module may serve several builds, so a build
// keeps its state in the ServerModule or the AgentModule, not here.
type Module interface {
	// Name identifies the module in errors. It is not empty, no two modules of
	// one process share it, and it does not change.
	Name() string
	// BeginServer starts the server build. It checks the configuration and
	// decides what the rewriter needs to know; nothing releases what it opens, so
	// it opens nothing. A nil ServerModule means that the module adds nothing to
	// a server.
	BeginServer(ServerEnv) (ServerModule, error)
	// BeginAgent starts the agent build, under the same rules.
	BeginAgent(AgentEnv) (AgentModule, error)
}

// ServerEnv is what a server build has when it calls BeginServer.
type ServerEnv struct {
	// Config is the configuration of the process. Modules do not change it.
	Config *config.Config
	// NetworkState is the registry the host injected, as it is, or the one core
	// loaded from the configuration. It is never wrapped, so a type assertion
	// finds every interface the host's type has.
	NetworkState registry.Registry
	// IndexerAddress is the address of the signer the host injected. It is the
	// identity a validator has to know to accept the maintenance and the driver
	// markers. It is empty without an injected signer, also when the
	// configuration has a relay key, and both markers are then refused.
	IndexerAddress string
}

// ServerModule is a module in one server build.
type ServerModule interface {
	// RewriterOptions is the storage-integrity part of the rewriter's options, or
	// nil when the module does not need the rewriter. At most one module may
	// return options. With Enabled set, which needs Args, core starts the server
	// only with a rewriter that has the V2 contract and passes the
	// storage-integrity probe, never fails open, and expects the plugins
	// sireserved and sitablestate, and with a rewriter.physical_database also
	// sipeerguard, from the modules. InsertLaneEnabled lifts the rewriter's refusal
	// of every INSERT into a storage-integrity table, so core expects si_ingress,
	// which then decides on them, and si_ingress is useless without it.
	RewriterOptions() *rewriter.StorageIntegrityOptions
	// Contribute builds what the module adds. When it fails, it has itself
	// released what it opened.
	Contribute() (ServerContribution, error)
}

// ServerContribution is what a module adds to a server. The zero value adds
// nothing. At most one module may set RewriteExtension, and at most one
// LocalServing.
type ServerContribution struct {
	// Plugins fill the places that the server manifest has for modules
	// (housegate.ServerManifest). The name of a core plugin, a name that another
	// registration has, and a name the manifest does not know stop the startup. So
	// does a registration without an event for which the manifest lists the plugin;
	// sitablestate alone may leave out query_complete and close.
	Plugins []plugin.Registration
	// RewriteExtension is the extension of the rewrite plugin. It is not used
	// when the server has no rewriter.
	RewriteExtension rewrite.QueryExtension
	// LocalServing tells the forward plugin which databases of other indexers
	// this host serves itself. Nil means none.
	LocalServing forward.LocalServing
	// GrantsReadOnlyDatabases are databases on which the upstream grants check
	// expects the upstream user to have read privileges only. The lists of all
	// modules are joined.
	GrantsReadOnlyDatabases []string
	// KeepsSessionOnException and MarkPreInputRefusal are the hooks of the same
	// names on every proxy.Server of the build. A session is kept when the hook
	// of any module says so. The marks are applied in the order of the modules,
	// each to the error the one before returned. When no module sets a hook, the
	// servers have none: they then close the session on every exception the hook
	// would excuse, and mark no refusal, and report neither.
	KeepsSessionOnException func(*chproto.Exception) bool
	MarkPreInputRefusal     func(*chproto.Query, error) error
	// PreServe runs once the listeners are bound and before they serve. ctx ends
	// when the server stops, before Teardown runs, also when the startup fails. An
	// error stops the startup. Nil means nothing to do.
	PreServe func(ctx context.Context) error
	// Teardown releases what Contribute opened and what PreServe started, also
	// when PreServe failed or never ran. It is called once. Nil means nothing to
	// release.
	Teardown func()
}

// AgentEnv is what an agent build has when it calls BeginAgent.
type AgentEnv struct {
	// Config is the configuration of the process. Modules do not change it.
	Config *config.Config
}

// AgentModule is a module in one agent build.
type AgentModule interface {
	// Contribute builds what the module adds. When it fails, it has itself
	// released what it opened.
	Contribute(AgentChainEnv) (AgentContribution, error)
}

// AgentChainEnv is what an agent build has when it calls Contribute. Every
// function in it is set.
type AgentChainEnv struct {
	// NetworkState returns the registry the host injected, as it is, or else
	// loads one from the configuration. Each call loads another one, so a module
	// that needs the same registry twice keeps it. It fails when the agent has no
	// network state, which a pinned agent.upstream allows.
	NetworkState func() (registry.Registry, error)
	// HostNetworkState reports whether the host injected the registry.
	HostNetworkState bool
	// Signer signs the agent's queries.
	Signer auth.Signer
	// DialUpstream dials address, a housegate that the network state advertises,
	// the way the agent dials its own upstream: with the same timeout and over TLS
	// exactly when the agent uses it. With a pinned agent.upstream it dials only
	// that address, because the TLS settings of the pin say nothing about another
	// one. Conn of the codec is a net.Conn with the method UpstreamAddress()
	// string, which returns address as it was given, like the connection of a
	// session does.
	DialUpstream func(ctx context.Context, address string) (*chproto.Codec, error)
	// MaterializerDegraded is true when the configuration asks for an optional
	// materializer and it could not be built. The agent then runs without one.
	MaterializerDegraded bool
}

// AgentContribution is what a module adds to an agent. The zero value adds
// nothing. At most one module may set MaterializeScope, and at most one
// UpstreamFailover.
type AgentContribution struct {
	// Plugins fill the places that the agent manifest has for modules
	// (housegate.AgentManifest), under the rules of ServerContribution.Plugins.
	Plugins []plugin.Registration
	// Enlist makes plugins of core join further events. The keys are the names of
	// core plugins that this agent has, or sessionstate, which an agent with a
	// pinned upstream has only when it is enlisted (an agent that discovers its
	// upstream has it at hello already). Any other name stops the startup. An event that the
	// plugin joins already changes nothing.
	Enlist map[string][]plugin.Event
	// MaterializeScope selects the statements that an implicit materializer
	// (materialize.implicit) rewrites. An agent with an implicit materializer
	// does not start when no module sets it. An explicit materializer rewrites
	// every statement and does not use it.
	MaterializeScope func(sql string) bool
	// UpstreamFailover moves a session to another host when its upstream refuses
	// a read or cannot be reached. Nil means never. An agent with a pinned
	// agent.upstream does not start with one.
	UpstreamFailover plugin.UpstreamFailover
	// KeepsSessionOnException and MarkPreInputRefusal work as in
	// ServerContribution.
	KeepsSessionOnException func(*chproto.Exception) bool
	MarkPreInputRefusal     func(*chproto.Query, error) error
	// Teardown releases what Contribute opened. It is called once. Nil means
	// nothing to release.
	Teardown func()
}
