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

// activityConn records when the client side last read or wrote a byte, as a
// monotonic offset from the connection's start so wall-clock steps cannot
// fire or postpone the idle limit.
type activityConn struct {
	net.Conn
	base time.Time    // carries a monotonic reading
	last atomic.Int64 // time.Duration since base
}

func newActivityConn(c net.Conn, now time.Time) *activityConn {
	return &activityConn{Conn: c, base: now}
}

func (a *activityConn) Read(p []byte) (int, error) {
	n, err := a.Conn.Read(p)
	if n > 0 {
		a.touch(time.Now())
	}
	return n, err
}

func (a *activityConn) Write(p []byte) (int, error) {
	n, err := a.Conn.Write(p)
	if n > 0 {
		a.touch(time.Now())
	}
	return n, err
}

func (a *activityConn) touch(now time.Time) { a.last.Store(int64(now.Sub(a.base))) }

// idleFor returns how long the connection has been idle at now.
func (a *activityConn) idleFor(now time.Time) time.Duration {
	return now.Sub(a.base) - time.Duration(a.last.Load())
}

// connWatchdog enforces ConnLimits for one connection.
type connWatchdog struct {
	limits    ConnLimits
	conn      *activityConn
	start     time.Time
	handshake func() bool // reports whether the handshake has completed
	busy      func() bool // reports whether a query is in flight
	// expire tears the connection down: it must unblock everything the
	// session waits on, the upstream side included.
	expire   func()
	stopOnce sync.Once
	stop     chan struct{}
	done     chan struct{}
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

func startConnWatchdog(limits ConnLimits, conn *activityConn, start time.Time, handshake, busy func() bool, expire func()) *connWatchdog {
	w := &connWatchdog{
		limits:    limits,
		conn:      conn,
		start:     start,
		handshake: handshake,
		busy:      busy,
		expire:    expire,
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
				if w.expire != nil {
					w.expire()
				}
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
	if w.limits.IdleTimeout > 0 {
		// A query in flight is never idle, and it restarts the idle clock:
		// once it ends the connection gets a full idle period, so the
		// terminal packet is never raced by a close decided on the time the
		// query spent running.
		if w.busy() {
			w.conn.touch(now)
		} else if w.conn.idleFor(now) >= w.limits.IdleTimeout {
			return "idle timeout"
		}
	}
	return ""
}
