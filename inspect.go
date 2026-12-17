package housegate

import "github.com/housegate/housegate/pkg/plugin"

// BuildChains builds the proxy that New(opts) returns and gives the plugin chain
// of each of its ClickHouse listeners by label: "external" and "internal" of a
// server, "agent" of an agent. The proxy does not listen and cannot be run. This
// is for the tests of a module, which see here what the module adds to a process.
//
// The caller calls teardown, which releases what the build opened. With an error
// there is nothing to release and teardown is nil.
func BuildChains(opts Options) (chains map[string]*plugin.PluginChain, teardown func(), err error) {
	p, err := New(opts)
	if err != nil {
		return nil, nil, err
	}
	impl := p.(*proxyImpl)
	chains = map[string]*plugin.PluginChain{}
	for _, listener := range impl.built.listeners {
		if runner, ok := listener.Runner.(*proxyServerRunner); ok {
			chains[listener.Label] = runner.server.Hooks.(*plugin.PluginChain)
		}
	}
	return chains, impl.teardown, nil
}
