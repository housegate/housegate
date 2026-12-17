package testenv

import (
	"time"

	housegate "github.com/housegate/housegate"
	"github.com/housegate/housegate/pkg/cfgtypes"
	"github.com/housegate/housegate/pkg/config"
	"github.com/housegate/housegate/pkg/network"
	authplugin "github.com/housegate/housegate/pkg/plugins/auth"
)

// Distinct 32-byte hex secp256k1 private keys for the two signer
// identities the auth tests need. The trailing decimal byte is just so
// they read as different at a glance — any pair of valid keys works.
const (
	// AuthTestKey1 is the first identity, the allowed signer in most tests.
	AuthTestKey1 = "1111111111111111111111111111111111111111111111111111111111111111"
	// AuthTestKey2 is the second identity, for a signer that must differ from
	// the first.
	AuthTestKey2 = "2222222222222222222222222222222222222222222222222222222222222222"
)

// AuthProxyConfig is the option that turns auth on and pins the allowed signer
// set.
func AuthProxyConfig(addresses []string, allowNoAuth bool) ProxyOption {
	return WithConfigMutator(func(cfg *config.Config) {
		cfg.Auth = authplugin.Config{
			Enabled:          true,
			AllowedAddresses: addresses,
			MaxTokenAge:      cfgtypes.Duration{Duration: 5 * time.Minute},
			AllowNoAuth:      allowNoAuth,
		}
	})
}

// peerSignerIndexerID is the indexer id RegisterPeerSigner files a signer
// under. It is not bound to any endpoint, so it only affects peer trust.
const peerSignerIndexerID uint64 = 9_000_001

// RegisterPeerSigner registers addr as an indexer signer in the proxy's
// in-memory network state. A __peer__ login is accepted only from a
// registered indexer signer; auth.allowed_addresses alone never admits one.
func RegisterPeerSigner(addr string) ProxyOption {
	return func(_ *config.Config, opts *housegate.Options) {
		ns := opts.NetworkState.(*network.InMemoryNetworkState)
		ns.IndexerInfos[peerSignerIndexerID] = network.IndexerInfo{IndexerId: peerSignerIndexerID, Signer: addr}
	}
}
