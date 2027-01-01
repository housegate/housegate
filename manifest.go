package housegate

import (
	"maps"
	"slices"

	"github.com/housegate/housegate/pkg/plugin"
)

// The two manifests below are the only place that decides in which order the
// plugins of a chain run (internal design doc 2026-12-16-repo-consolidation).
// They name every plugin a chain can have; build.go and the modules register the
// ones that the configuration asks for, in any order, and plugin.Assemble puts
// them here. The order is a security property: a guard that runs after the plugin
// it protects protects nothing. The comments say why a plugin is where it is, and
// TestManifest_SecurityOrderInvariants holds the rules.
//
// Adding a plugin: .claude/skills/add-housegate-plugin/SKILL.md.

// serverManifest is the chain of a server. The external and the internal
// listener share one chain.
var serverManifest = plugin.Manifest{
	plugin.EventConn: {"metrics", "rewrite"},
	plugin.EventHello: {
		// First: a routed session skips credential replacement and auth, so the
		// route is validated and marked before anything else.
		"route_stripper",
		// Before forward, which leaves an authenticated peer login alone.
		"credential",
		// Before rewrite: it looks up the database that the client named.
		"forward",
		// Before rewrite, which replaces the database the client named with the
		// physical one.
		"sessionstate",
		"rewrite",
	},
	plugin.EventHandshakeComplete: {"metrics"},
	plugin.EventQuery: {
		// First: it sets the identity and the session flags that later plugins
		// read.
		"auth",
		"usage",
		// The guards of the sessions that skip tablerefguard and rewrite:
		// sireserved for maintenance, platform-operator and peer sessions,
		// sipeerguard for peer sessions. A session that a peer forwarded for a
		// user is none of these: it runs the ordinary checks.
		"sireserved",
		"sipeerguard",
		// Spec 2026-09-26 T9: before forward and rewrite, on the SQL as the
		// client sent it.
		"tablerefguard",
		// Spec 2026-09-26 §9.7: after auth sets the session flags, and before
		// forward and rewrite, because the settings it refuses change how
		// ClickHouse reads the SQL and no rewriter looks for them in the native
		// Query packet.
		"querysettings",
		// After auth, which sets the user it counts by, and after usage, so that a
		// cheap refusal takes no permit. Before rewrite, so that a query refused by
		// its quota costs no rewrite call, and before lthash, so that such a query
		// starts no commitment.
		"concurrency",
		"lthash",
		// Before rewrite: a USE can move the session to a peer, which then owns
		// the SQL.
		"forward",
		// Only an executing host separates the database authorization.
		// Keep its bearer bytes away from both rewrite backends.
		"database_authorization",
		// Maintenance and peer reads bypass logical rewrite. Only the
		// execution host may acquire a permit for their physical names.
		"physical_table_policy",
		"rewrite",
		"table_policy",
		// Right after rewrite, whose classification and table snapshot it reads,
		// and before si_ingress and commitgate (spec 2026-09-24 §7.1).
		"sitablestate",
		"si_ingress",
		// After rewrite, which fills in the statement type and the accessed
		// tables it reports.
		"indexing_usage",
		// After every gate above: its observers can change host state.
		"commitgate",
		"route_signer",
		// Last: it counts the queries that passed every other plugin.
		"metrics",
	},
	plugin.EventStrictData:               {"si_ingress"},
	plugin.EventData:                     {"lthash"},
	plugin.EventException:                {"rewrite", "commitgate", "table_policy", "sipeerguard", "sitablestate", "metrics"},
	plugin.EventQueryInputCompleteStrict: {"si_ingress"},
	plugin.EventQueryInputComplete:       {"si_ingress"},
	plugin.EventQueryAbort:               {"si_ingress", "table_policy", "sipeerguard", "sitablestate"},
	plugin.EventQuerySuccess:             {"forward", "commitgate", "table_policy", "sipeerguard", "sitablestate"},
	plugin.EventQueryComplete:            {"concurrency", "lthash", "forward", "sitablestate", "commitgate", "sipeerguard", "table_policy"},
	plugin.EventClose:                    {"concurrency", "lthash", "forward", "sitablestate", "si_ingress", "rewrite", "sipeerguard", "table_policy"},
}

// agentManifest is the chain of an agent.
var agentManifest = plugin.Manifest{
	plugin.EventConn:              {"metrics"},
	plugin.EventHello:             {"sessionstate"},
	plugin.EventHandshakeComplete: {"sistatement", "metrics"},
	plugin.EventQuery: {
		// First, before both signers, so that the signed and the forwarded SQL
		// are identical: non-deterministic functions are already constants when
		// either JWS binds the query body.
		"materialize",
		// Before the signers, so that they see the query with the settings it is
		// sent with.
		"si_read_mode",
		// After si_read_mode, so that the USE it asks the new host first carries
		// the settings the client's is sent with. Before sistatement, which takes
		// the session's database from the USEs that reach it, and before agent,
		// which signs the query without the setting rehome drops.
		"rehome",
		// After materialize, so that it signs the final SQL, and before agent, so
		// that both tokens bind the same body.
		"sistatement",
		"agent",
		// Last: it counts the queries that passed every other plugin.
		"metrics",
	},
	plugin.EventStrictData: {"sistatement"},
	// sistatement is first: it matches the unspent marker as a suffix of the
	// server's text, and the hints it adds are part of what later plugins see.
	plugin.EventException: {"sistatement", "metrics"},
	// sistatement reserves client_seq and writes the statement id here (spec
	// 2026-10-09 D16). Collecting a deferred payload can outlive the auth token,
	// which does not bind the query id, so agent refreshes it after sistatement.
	plugin.EventQueryInputCompleteStrict: {"sistatement", "agent"},
	plugin.EventQueryAbort:               {"sistatement"},
	plugin.EventQuerySuccess:             {"rehome", "sistatement"},
	plugin.EventQueryComplete:            {"sistatement"},
	plugin.EventClose:                    {"rehome", "sistatement"},
}

// serverModuleSlots and agentModuleSlots are the names that a module may
// register (Options.Modules). Every other name belongs to core, whether or not
// this process runs the plugin.
var (
	serverModuleSlots = []string{"sireserved", "sipeerguard", "lthash", "sitablestate", "si_ingress"}
	agentModuleSlots  = []string{"si_read_mode", "sistatement"}
)

// moduleOptionalEvents are the events that a plugin of a module may leave out
// although the manifest lists it there. Older modules do not own query
// permits. A module taking permits must subscribe to their terminal events.
var moduleOptionalEvents = map[string][]plugin.Event{
	"sitablestate": {plugin.EventQueryComplete, plugin.EventClose, plugin.EventQueryAbort, plugin.EventQuerySuccess, plugin.EventException},
	"sipeerguard":  {plugin.EventQueryComplete, plugin.EventClose, plugin.EventQueryAbort, plugin.EventQuerySuccess, plugin.EventException},
}

// ServerManifest returns a copy of the ordered plugin names of a server's
// chain, every optional plugin included.
func ServerManifest() plugin.Manifest { return copyManifest(serverManifest) }

// AgentManifest returns a copy of the ordered plugin names of an agent's chain,
// every optional plugin included.
func AgentManifest() plugin.Manifest { return copyManifest(agentManifest) }

func copyManifest(m plugin.Manifest) plugin.Manifest {
	out := maps.Clone(m)
	for event, names := range out {
		out[event] = slices.Clone(names)
	}
	return out
}
