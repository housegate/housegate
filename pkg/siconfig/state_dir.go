package siconfig

import (
	"path/filepath"
	"strings"
)

// AgentSIStateDir is the SI subtree <base>/si/<network_id>/<signer> that
// holds the legacy client_seq counter when no state_dir is configured (plan
// decision P4). The signer is lowercased, like the counter's file name.
func AgentSIStateDir(base, networkID, signer string) string {
	return filepath.Join(base, "si", networkID, strings.ToLower(signer))
}
