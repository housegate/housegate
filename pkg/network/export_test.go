package network

import "time"

// SetClock replaces the hosting cache's clock. Call it before the state is used.
func (r *RpcNetworkState) SetClock(now func() time.Time) { r.now = now }

// HostingSweepSize is hostingSweepSize.
const HostingSweepSize = hostingSweepSize
