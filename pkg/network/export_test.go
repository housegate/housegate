package network

import "time"

// SetClock replaces the caches' clock. Call it before the state is used.
func (r *RpcNetworkState) SetClock(now func() time.Time) { r.now = now }
