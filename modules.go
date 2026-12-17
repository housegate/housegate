package housegate

import (
	"context"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"

	"github.com/housegate/housegate/pkg/chproto"
	"github.com/housegate/housegate/pkg/config"
	"github.com/housegate/housegate/pkg/module"
	"github.com/housegate/housegate/pkg/plugin"
	"github.com/housegate/housegate/pkg/rewriter"
)

// Module is one optional part of housegate; see package module for what it can
// add and when it is called. Options.Modules takes them.
type Module = module.Module

// storageIntegrityModuleName is the name of the storage-integrity module. A
// module of this name in Options.Modules takes the place of the built-in one.
const storageIntegrityModuleName = "storage-integrity"

// buildModules returns the modules of one build: Options.Modules, then the
// built-in storage-integrity module made from the Options.StorageIntegrity*
// fields, unless the host passes a module of that name. It refuses the host's
// module together with one of these fields, which that module would not see.
func buildModules(opts Options, newEvaluator inlineValuesEvaluatorBuilder) ([]Module, error) {
	var names []string
	for i, m := range opts.Modules {
		if isNilInterface(m) {
			return nil, fmt.Errorf("Options.Modules[%d] is nil", i)
		}
		name := m.Name()
		if name == "" {
			return nil, fmt.Errorf("Options.Modules[%d] (%T) has no name", i, m)
		}
		if slices.Contains(names, name) {
			return nil, fmt.Errorf("Options.Modules has two modules named %q", name)
		}
		names = append(names, name)
	}
	siOpts, set := storageIntegrityOptions(opts)
	if !slices.Contains(names, storageIntegrityModuleName) {
		return append(slices.Clone(opts.Modules), &storageIntegrityModule{opts: siOpts, newEvaluator: newEvaluator}), nil
	}
	if len(set) > 0 {
		return nil, fmt.Errorf("%s cannot be combined with a module named %q in Options.Modules, which would not see it: configure that module instead", strings.Join(set, ", "), storageIntegrityModuleName)
	}
	return opts.Modules, nil
}

// storageIntegrityOptions returns an Options with only the StorageIntegrity*
// fields of opts, so that the storage-integrity module gets everything else
// through the module interface, and the names of those that are set.
func storageIntegrityOptions(opts Options) (only Options, set []string) {
	from, to := reflect.ValueOf(opts), reflect.ValueOf(&only).Elem()
	for i := range from.NumField() {
		name := from.Type().Field(i).Name
		if !strings.HasPrefix(name, "StorageIntegrity") || isNilInterface(from.Field(i).Interface()) {
			continue // a nil pointer in an interface counts as not set
		}
		to.Field(i).Set(from.Field(i))
		if !from.Field(i).IsZero() {
			set = append(set, "Options."+name)
		}
	}
	return only, set
}

// moduleClaims records which module set a thing that only one may set.
type moduleClaims map[string]string

func (c moduleClaims) claim(what, name string) error {
	if owner, taken := c[what]; taken {
		return fmt.Errorf("the modules %q and %q both set %s, which at most one module may set", owner, name, what)
	}
	c[what] = name
	return nil
}

// checkModulePlugins refuses two registrations of module name that
// plugin.Assemble accepts: one under a name that slots does not have, such as
// the name of a core plugin that this process does not run, and one that leaves
// out an event of manifest, such as an ingress that does not join the query event
// and so lets every INSERT pass.
func checkModulePlugins(name string, regs []plugin.Registration, slots []string, manifest plugin.Manifest) error {
	for _, reg := range regs {
		if !slices.Contains(slots, reg.Name) {
			return fmt.Errorf("module %q registers the plugin %q, but a module can only fill the places %q of the manifest", name, reg.Name, slots)
		}
		for _, event := range slices.Sorted(maps.Keys(manifest)) { // sorted, so the error does not vary
			if slices.Contains(manifest[event], reg.Name) && !slices.Contains(reg.Events, event) && !slices.Contains(moduleOptionalEvents[reg.Name], event) {
				return fmt.Errorf("module %q registers the plugin %q without the event %q, which it has to join", name, reg.Name, event)
			}
		}
	}
	return nil
}

// namedModule is a started module with the name that errors use.
type namedModule[T any] struct {
	name string
	mod  T
}

// beginServerModules starts every module and returns them with the rewriter
// options of the one that has any. It refuses a server that configures storage
// integrity when no module enables it: the server would run without its guards.
func beginServerModules(mods []Module, env module.ServerEnv) ([]namedModule[module.ServerModule], rewriter.StorageIntegrityOptions, error) {
	var started []namedModule[module.ServerModule]
	var options rewriter.StorageIntegrityOptions
	claims := moduleClaims{}
	for _, m := range mods {
		sm, err := m.BeginServer(env)
		if err != nil {
			return nil, options, err
		}
		if isNilInterface(sm) {
			continue
		}
		started = append(started, namedModule[module.ServerModule]{m.Name(), sm})
		own := sm.RewriterOptions()
		if own == nil {
			continue
		}
		if err := claims.claim("RewriterOptions", m.Name()); err != nil {
			return nil, options, err
		}
		options = *own
		if isNilInterface(options.Args) {
			options.Args = nil // the rewriter compares it with nil
			if options.Enabled {
				return nil, options, fmt.Errorf("module %q enables storage integrity in the rewriter without RewriterOptions.Args", m.Name())
			}
		}
	}
	if env.Config.StorageIntegrity.IsEnabled() && !options.Enabled {
		return nil, options, missingModule("storage_integrity.enabled")
	}
	if env.Config.StorageIntegrity.Ingress.Enabled && !options.InsertLaneEnabled {
		// The rewriter would refuse every INSERT that the ingress admits.
		return nil, options, missingModule("storage_integrity.ingress.enabled")
	}
	return started, options, nil
}

// missingModule is the refusal of a process whose configuration sets setting
// while no module does what it asks for.
func missingModule(setting string) error {
	return fmt.Errorf("%s is set, but no module of this process provides it: it needs the module %q", setting, storageIntegrityModuleName)
}

// requirePlugins refuses a process in which a setting is on and the plugin it
// needs is missing from what the modules registered. wanted has pairs of a
// plugin and the setting, which is empty when it is off.
func requirePlugins(regs []plugin.Registration, wanted ...[2]string) error {
	for _, want := range wanted {
		name, setting := want[0], want[1]
		if setting != "" && !slices.ContainsFunc(regs, func(reg plugin.Registration) bool { return reg.Name == name }) {
			return fmt.Errorf("%w, with the plugin %q", missingModule(setting), name)
		}
	}
	return nil
}

// when returns setting if on is true, else "".
func when(on bool, setting string) string {
	if on {
		return setting
	}
	return ""
}

// requireServerPlugins checks what the modules of a server registered against
// the configuration and against the rewriter options that one of them returned.
func requireServerPlugins(cfg *config.Config, options rewriter.StorageIntegrityOptions, regs []plugin.Registration) error {
	return requirePlugins(regs,
		[2]string{"sireserved", when(options.Enabled, "storage_integrity.enabled")},
		// The only guard that keeps a peer from reading the ordinary physical table
		// of a storage-integrity table. Without a physical database there is none.
		[2]string{"sipeerguard", when(options.Enabled && cfg.Rewriter.PhysicalDatabase != "", "storage_integrity.enabled")},
		[2]string{"sitablestate", when(options.Enabled, "storage_integrity.enabled")},
		[2]string{"si_ingress", when(cfg.StorageIntegrity.Ingress.Enabled, "storage_integrity.ingress.enabled")},
		// Without the ingress nothing would decide on the INSERTs that the
		// rewriter then lets pass.
		[2]string{"si_ingress", when(options.InsertLaneEnabled, "RewriterOptions.InsertLaneEnabled")},
		[2]string{"lthash", when(cfg.LtHash.Enabled, "lthash.enabled")},
	)
}

// requireAgentPlugins is requireServerPlugins for an agent.
func requireAgentPlugins(cfg *config.Config, regs []plugin.Registration) error {
	return requirePlugins(regs,
		[2]string{"sistatement", when(cfg.StorageIntegrity.Agent.Enabled, "storage_integrity.agent.enabled")},
		[2]string{"si_read_mode", when(cfg.StorageIntegrity.Agent.ReadMode != "", "storage_integrity.agent.read_mode")},
	)
}

// beginAgentModules starts every module for an agent.
func beginAgentModules(mods []Module, env module.AgentEnv) ([]namedModule[module.AgentModule], error) {
	var started []namedModule[module.AgentModule]
	for _, m := range mods {
		am, err := m.BeginAgent(env)
		if err != nil {
			return nil, err
		}
		if !isNilInterface(am) {
			started = append(started, namedModule[module.AgentModule]{m.Name(), am})
		}
	}
	return started, nil
}

// contributeServer joins the contributions of all modules into one. It gives
// every Teardown to pushTeardown as soon as its module returned it, so the
// caller releases those modules also when a later step fails; the joined
// contribution has none.
func contributeServer(mods []namedModule[module.ServerModule], pushTeardown func(func())) (module.ServerContribution, error) {
	var all module.ServerContribution
	claims := moduleClaims{}
	var preServe []func(context.Context) error
	for _, m := range mods {
		own, err := m.mod.Contribute()
		if err != nil {
			return all, err
		}
		if own.Teardown != nil {
			pushTeardown(own.Teardown)
		}
		if err := checkModulePlugins(m.name, own.Plugins, serverModuleSlots, serverManifest); err != nil {
			return all, err
		}
		all.Plugins = append(all.Plugins, own.Plugins...)
		if !isNilInterface(own.RewriteExtension) {
			if err := claims.claim("RewriteExtension", m.name); err != nil {
				return all, err
			}
			all.RewriteExtension = own.RewriteExtension
		}
		if !isNilInterface(own.LocalServing) {
			if err := claims.claim("LocalServing", m.name); err != nil {
				return all, err
			}
			all.LocalServing = own.LocalServing
		}
		all.GrantsReadOnlyDatabases = append(all.GrantsReadOnlyDatabases, own.GrantsReadOnlyDatabases...)
		all.KeepsSessionOnException = anyKeepsSession(all.KeepsSessionOnException, own.KeepsSessionOnException)
		all.MarkPreInputRefusal = markInOrder(all.MarkPreInputRefusal, own.MarkPreInputRefusal)
		if own.PreServe != nil {
			preServe = append(preServe, own.PreServe)
		}
	}
	all.PreServe = func(ctx context.Context) error {
		for _, run := range preServe {
			if err := run(ctx); err != nil {
				return err
			}
		}
		return nil
	}
	return all, nil
}

// contributeAgent joins the contributions of all modules into one, under the
// rules of contributeServer. core holds the registrations of core: their Events
// grow by what the modules enlist, so the joined contribution has no Enlist.
func contributeAgent(mods []namedModule[module.AgentModule], env module.AgentChainEnv, core []plugin.Registration, pushTeardown func(func())) (module.AgentContribution, error) {
	var all module.AgentContribution
	claims := moduleClaims{}
	for _, m := range mods {
		own, err := m.mod.Contribute(env)
		if err != nil {
			return all, err
		}
		if own.Teardown != nil {
			pushTeardown(own.Teardown)
		}
		if err := checkModulePlugins(m.name, own.Plugins, agentModuleSlots, agentManifest); err != nil {
			return all, err
		}
		all.Plugins = append(all.Plugins, own.Plugins...)
		if err := enlist(m.name, own.Enlist, core); err != nil {
			return all, err
		}
		if own.MaterializeScope != nil {
			if err := claims.claim("MaterializeScope", m.name); err != nil {
				return all, err
			}
			all.MaterializeScope = own.MaterializeScope
		}
		if !isNilInterface(own.UpstreamFailover) {
			if err := claims.claim("UpstreamFailover", m.name); err != nil {
				return all, err
			}
			all.UpstreamFailover = own.UpstreamFailover
		}
		all.KeepsSessionOnException = anyKeepsSession(all.KeepsSessionOnException, own.KeepsSessionOnException)
		all.MarkPreInputRefusal = markInOrder(all.MarkPreInputRefusal, own.MarkPreInputRefusal)
	}
	return all, nil
}

// enlist adds the events that module name asks for to the registrations of
// core.
func enlist(name string, wanted map[string][]plugin.Event, core []plugin.Registration) error {
	for _, target := range slices.Sorted(maps.Keys(wanted)) { // sorted, so the error does not vary
		i := slices.IndexFunc(core, func(reg plugin.Registration) bool { return reg.Name == target })
		if i < 0 {
			return fmt.Errorf("module %q enlists the plugin %q, which core does not have in this agent", name, target)
		}
		for _, event := range wanted[target] {
			if !slices.Contains(core[i].Events, event) {
				core[i].Events = append(slices.Clone(core[i].Events), event)
			}
		}
	}
	return nil
}

// anyKeepsSession keeps the session when a or b does; nil never does.
func anyKeepsSession(a, b func(*chproto.Exception) bool) func(*chproto.Exception) bool {
	if a == nil {
		return b
	}
	if b == nil {
		return a
	}
	return func(exc *chproto.Exception) bool { return a(exc) || b(exc) }
}

// markInOrder marks an error with a and then with b; nil leaves it unchanged.
func markInOrder(a, b func(*chproto.Query, error) error) func(*chproto.Query, error) error {
	if a == nil {
		return b
	}
	if b == nil {
		return a
	}
	return func(q *chproto.Query, err error) error { return b(q, a(q, err)) }
}
