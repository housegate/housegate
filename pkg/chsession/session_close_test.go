package chsession

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/housegate/housegate/pkg/chproto"
)

// A session closed before its upstream is bound (for example by a
// connection limit firing mid-handshake) closes that upstream as soon as it
// is bound, instead of leaking it.
func TestSession_BindAfterCloseClosesUpstream(t *testing.T) {
	client, clientPeer := net.Pipe()
	defer clientPeer.Close()
	sess := New(1, client)
	_ = sess.Close()

	up, upPeer := net.Pipe()
	defer upPeer.Close()
	if err := sess.BindUpstream(context.Background(), chproto.NewCodec(up, chproto.DirToUpstream)); err == nil {
		t.Fatal("BindUpstream on a closed session succeeded")
	}
	_ = upPeer.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := upPeer.Read(make([]byte, 1)); err == nil || errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("upstream still open after binding to a closed session: %v", err)
	}
}

// A peer handshake gives up when its context ends, even if the peer
// accepted the connection and never answers.
func TestSession_RebindToPeerHonoursContext(t *testing.T) {
	client, clientPeer := net.Pipe()
	defer clientPeer.Close()
	sess := New(1, client)
	defer sess.Close()

	up, upPeer := net.Pipe()
	defer upPeer.Close()
	go func() { // a silent peer: read the hello, never answer
		buf := make([]byte, 4096)
		for {
			if _, err := upPeer.Read(buf); err != nil {
				return
			}
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- sess.RebindToPeer(ctx, chproto.NewCodec(up, chproto.DirToUpstream), &chproto.ClientHello{Name: "c", ProtocolVersion: 54453})
	}()
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("RebindToPeer err = %v, want deadline exceeded", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("RebindToPeer ignored its context")
	}
}

func TestSession_RebindUpstreamAfterCloseIsRefused(t *testing.T) {
	client, clientPeer := net.Pipe()
	defer clientPeer.Close()
	sess := New(1, client)
	_ = sess.Close()

	up, upPeer := net.Pipe()
	defer upPeer.Close()
	defer up.Close()
	if err := sess.RebindUpstream(context.Background(), chproto.NewCodec(up, chproto.DirToUpstream), false); !errors.Is(err, ErrRebindDenied) {
		t.Fatalf("RebindUpstream on a closed session: err = %v, want ErrRebindDenied", err)
	}
}

// A switch does not report a move to a session that is closed, or that closes
// while the switch is under way. Either way the new connection is closed.
func TestSession_SwitchUpstreamAfterCloseIsRefused(t *testing.T) {
	const rev = chproto.RevisionMinAddendum
	for name, before := range map[string]bool{"closed before": true, "closed by the time of the confirmation": false} {
		t.Run(name, func(t *testing.T) {
			sess, _ := boundSession(t)
			sess.State().ClientRevision = rev
			old := sess.Upstream()
			serverConn, clientConn := net.Pipe()
			hellos := make(chan *chproto.ClientHello, 1)
			switchServer(t, serverConn, rev, hellos)
			if before {
				_ = sess.Close()
			}
			err := sess.(ConfirmedSwitcher).SwitchUpstreamConfirmed(context.Background(), chproto.NewCodec(clientConn, chproto.DirToUpstream), &chproto.ClientHello{ProtocolVersion: rev, Database: "db2"},
				func(context.Context, *chproto.Codec) error { return sess.Close() })
			if !errors.Is(err, ErrRebindDenied) {
				t.Errorf("err = %v, want ErrRebindDenied", err)
			}
			if sess.Upstream() != old || sess.State().PhysicalDatabaseName() != "" || sess.State().UpstreamHello() != nil {
				t.Errorf("the refused switch left the upstream changed: %t, the database %q and the hello %+v", sess.Upstream() != old, sess.State().PhysicalDatabaseName(), sess.State().UpstreamHello())
			}
			assertConnClosed(t, clientConn)
			if hello := <-hellos; before && hello != nil {
				t.Errorf("the new server got %+v for a session that was closed already", hello)
			}
		})
	}
}
