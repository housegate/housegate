package proxy

import (
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/housegate/housegate/pkg/log"
)

// ConnLimits bounds how long one client connection may hold the proxy's
// resources (its goroutines and, after the handshake, an upstream connection
// such as a pooled ClickHouse slot). The client connection is closed when any
// limit is exceeded; the relay then tears the session down as it would for a
// client disconnect. A zero field disables that limit.
type ConnLimits struct {
	// HandshakeTimeout bounds the time from accept until the ClientHello and
	// addendum exchange has completed.
	HandshakeTimeout time.Duration
	// IdleTimeout closes a connection that has neither read nor written a
	// byte on the client side for this long while no query is in flight. A
	// running query never counts as idle, however long it is silent.
	IdleTimeout time.Duration
	// MaxLifetime closes a connection this long after accept, whatever it is
	// doing.
	MaxLifetime time.Duration
}

func (l ConnLimits) enabled() bool {
	return l.HandshakeTimeout > 0 || l.IdleTimeout > 0 || l.MaxLifetime > 0
}

// activityConn records the time of the last successful client read or write.
type activityConn struct {
	net.Conn
	last atomic.Int64 // UnixNano
}

func newActivityConn(c net.Conn, now time.Time) *activityConn {
	a := &activityConn{Conn: c}
	a.last.Store(now.UnixNano())
	return a
}

func (a *activityConn) Read(p []byte) (int, error) {
	n, err := a.Conn.Read(p)
	if n > 0 {
		a.last.Store(time.Now().UnixNano())
	}
	return n, err
}

func (a *activityConn) Write(p []byte) (int, error) {
	n, err := a.Conn.Write(p)
	if n > 0 {
		a.last.Store(time.Now().UnixNano())
	}
	return n, err
}

func (a *activityConn) lastActivity() time.Time { return time.Unix(0, a.last.Load()) }

// connWatchdog enforces ConnLimits for one connection.
type connWatchdog struct {
	limits    ConnLimits
	conn      *activityConn
	start     time.Time
	handshake func() bool // reports whether the handshake has completed
	busy      func() bool // reports whether a query is in flight
	stopOnce  sync.Once
	stop      chan struct{}
	done      chan struct{}
}

// watchdogTick returns how often the watchdog checks its limits: often
// enough to act within a small fraction of the shortest limit, but never in a
// tight loop.
func watchdogTick(l ConnLimits) time.Duration {
	shortest := time.Duration(0)
	for _, d := range []time.Duration{l.HandshakeTimeout, l.IdleTimeout, l.MaxLifetime} {
		if d > 0 && (shortest == 0 || d < shortest) {
			shortest = d
		}
	}
	tick := shortest / 10
	if tick < 10*time.Millisecond {
		tick = 10 * time.Millisecond
	}
	if tick > time.Second {
		tick = time.Second
	}
	return tick
}

func startConnWatchdog(limits ConnLimits, conn *activityConn, start time.Time, handshake, busy func() bool) *connWatchdog {
	w := &connWatchdog{
		limits:    limits,
		conn:      conn,
		start:     start,
		handshake: handshake,
		busy:      busy,
		stop:      make(chan struct{}),
		done:      make(chan struct{}),
	}
	go w.run()
	return w
}

// Stop ends the watchdog and waits for it to exit. Safe to call more than once.
func (w *connWatchdog) Stop() {
	w.stopOnce.Do(func() { close(w.stop) })
	<-w.done
}

func (w *connWatchdog) run() {
	defer close(w.done)
	ticker := time.NewTicker(watchdogTick(w.limits))
	defer ticker.Stop()
	for {
		select {
		case <-w.stop:
			return
		case now := <-ticker.C:
			if reason := w.expired(now); reason != "" {
				log.Infow("closing client connection", "reason", reason, "remote_addr", w.conn.RemoteAddr().String())
				_ = w.conn.Close()
				return
			}
		}
	}
}

// expired returns why the connection must close at now, or "".
func (w *connWatchdog) expired(now time.Time) string {
	if w.limits.MaxLifetime > 0 && now.Sub(w.start) >= w.limits.MaxLifetime {
		return "max connection lifetime reached"
	}
	if !w.handshake() {
		if w.limits.HandshakeTimeout > 0 && now.Sub(w.start) >= w.limits.HandshakeTimeout {
			return "handshake timeout"
		}
		// Idle also covers a client that stalls mid-handshake.
	}
	if w.limits.IdleTimeout > 0 && now.Sub(w.conn.lastActivity()) >= w.limits.IdleTimeout && !w.busy() {
		return "idle timeout"
	}
	return ""
}
