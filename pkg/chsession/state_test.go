package chsession

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/ClickHouse/ch-go/proto"

	"github.com/housegate/housegate/pkg/chproto"
)

func TestSessionState_MaintenanceFlag(t *testing.T) {
	s := NewSessionState()
	if s.Snapshot().Maintenance {
		t.Fatalf("new session: Snapshot().Maintenance=true, want false")
	}

	s.SetMaintenance(true)
	if !s.Snapshot().Maintenance {
		t.Fatalf("after SetMaintenance(true): Snapshot().Maintenance=false, want true")
	}

	s.SetMaintenance(false)
	if s.Snapshot().Maintenance {
		t.Fatalf("after SetMaintenance(false): Snapshot().Maintenance=true, want false")
	}
}

func TestSessionState_SnapshotIsIsolated(t *testing.T) {
	s := NewSessionState()
	s.SetDatabase("db1")
	s.AddSetting("max_execution_time", chproto.Setting{Key: "max_execution_time", Value: "30"})

	snap := s.Snapshot()
	// Mutate the original; snapshot must not change.
	s.SetDatabase("db2")
	s.AddSetting("max_memory", chproto.Setting{Key: "max_memory", Value: "1G"})

	if snap.Database != "db1" {
		t.Fatalf("snap.Database=%q, want db1", snap.Database)
	}
	if _, exists := snap.Settings["max_memory"]; exists {
		t.Fatalf("snap leaked post-snapshot Settings entry")
	}
}

func TestSessionState_ConcurrentMutateAndSnapshot(t *testing.T) {
	s := NewSessionState()
	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			s.SetDatabase("db")
			s.AddSetting("k", chproto.Setting{Key: "k", Value: "v"})
			s.MarkActiveRewrite(nil)
			s.ClearActiveRewrite()
		}()
		go func() {
			defer wg.Done()
			_ = s.Snapshot()
		}()
	}
	wg.Wait()
	// No panic / race is the assertion; run under -race.
}

func TestSession_BindAndRebindUpstream(t *testing.T) {
	clientConn, _ := net.Pipe()
	sess := New(42, clientConn)

	up1Client, _ := net.Pipe()
	up1 := chproto.NewCodec(up1Client, chproto.DirToUpstream)
	if err := sess.BindUpstream(context.Background(), up1); err != nil {
		t.Fatalf("BindUpstream: %v", err)
	}
	if sess.Upstream() != up1 {
		t.Fatalf("Upstream() did not return bound codec")
	}

	up2Client, _ := net.Pipe()
	up2 := chproto.NewCodec(up2Client, chproto.DirToUpstream)
	// Rebind without replay — MVP path.
	if err := sess.RebindUpstream(context.Background(), up2, false); err != nil {
		t.Fatalf("RebindUpstream: %v", err)
	}
	if sess.Upstream() != up2 {
		t.Fatalf("Upstream() after rebind did not swap")
	}
}

func TestSession_CloseIsIdempotent(t *testing.T) {
	clientConn, _ := net.Pipe()
	sess := New(1, clientConn)
	if err := sess.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := sess.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

// writeCapture is a read+write io.ReadWriter used for test codecs.
type writeCapture struct {
	r *bytes.Buffer
	w *bytes.Buffer
}

func (c *writeCapture) Read(p []byte) (int, error)  { return c.r.Read(p) }
func (c *writeCapture) Write(p []byte) (int, error) { return c.w.Write(p) }

func TestSessionState_Replay_EmitsUseAndSet(t *testing.T) {
	s := NewSessionState()
	s.ClientRevision = 54453
	s.SetDatabase("analytics")
	s.AddSetting("max_execution_time", chproto.Setting{Key: "max_execution_time", Value: "30"})

	cap := &writeCapture{r: &bytes.Buffer{}, w: &bytes.Buffer{}}
	up := chproto.NewCodec(cap, chproto.DirToUpstream)
	up.SetRevision(54453)

	if err := s.Replay(context.Background(), up); err != nil {
		t.Fatalf("Replay: %v", err)
	}

	out := cap.w.String()
	if !bytes.Contains(cap.w.Bytes(), []byte("USE analytics")) {
		t.Fatalf("Replay did not emit USE analytics; out=%q", out)
	}
	if !bytes.Contains(cap.w.Bytes(), []byte("SET max_execution_time=30")) {
		t.Fatalf("Replay did not emit SET; out=%q", out)
	}
}

// TestSession_RebindToPeer verifies that RebindToPeer:
//  1. Writes a ClientHello carrying the peer envelope onto the new codec.
//  2. Reads the peer's ServerHello, negotiating the revision.
//  3. Sends the addendum (forcing notchunked framing).
//  4. Swaps the upstream pointer.
//  5. Does NOT replay Database/Settings. Forward-pivot replay queries are
//     proxy-generated and therefore do not carry the client's JWS auth
//     setting; the peer hello plus the triggering client query carry the
//     database switch instead.
func TestSession_RebindToPeer(t *testing.T) {
	// rev must be >= chproto.RevisionMinAddendum (54458) so SendAddendum fires,
	// and < chproto.RevisionMinChunkedPackets (54470) so the ServerHello the
	// fake peer writes (via proto.ServerHello.EncodeAware) does not need to
	// include proto_send_chunked_srv / proto_recv_chunked_srv fields that
	// ch-go's EncodeAware does not emit.
	const rev = chproto.RevisionMinAddendum

	// Build the session with an initial (placeholder) upstream.
	clientConn, _ := net.Pipe()
	defer clientConn.Close()
	sess := New(1, clientConn)

	placeholder, _ := net.Pipe()
	defer placeholder.Close()
	if err := sess.BindUpstream(context.Background(), chproto.NewCodec(placeholder, chproto.DirToUpstream)); err != nil {
		t.Fatalf("BindUpstream: %v", err)
	}

	// Pre-populate replayable state. RebindToPeer must not emit it on the
	// peer proxy connection because those internal Query packets would not
	// carry the client's per-query JWS auth setting.
	sess.State().SetDatabase("tenant1")
	sess.State().AddSetting("max_execution_time", chproto.Setting{Key: "max_execution_time", Value: "30"})

	// Build the new upstream pipe (peerServer ↔ newUpCodec).
	peerServer, peerClient := net.Pipe()
	newUp := chproto.NewCodec(peerClient, chproto.DirToUpstream)

	// captured holds what the fake peer server received (for assertions).
	var captured bytes.Buffer
	var capturedMu sync.Mutex
	peerHelloUser := make(chan string, 1)
	peerHelloPassword := make(chan string, 1)
	done := make(chan struct{})

	// Fake peer server goroutine: read ClientHello, write ServerHello, drain.
	go func() {
		defer close(done)
		defer peerServer.Close()
		_ = peerServer.SetDeadline(time.Now().Add(5 * time.Second))

		// Read the ClientHello. We use a raw codec in the server direction so
		// ReadPacket decodes it as a ClientHello (DirFromClient).
		srvCodec := chproto.NewCodec(peerServer, chproto.DirFromClient)
		pkt, err := srvCodec.ReadPacket(uint64(chproto.ClientHelloCode))
		if err != nil {
			peerHelloUser <- "READ_ERROR: " + err.Error()
			peerHelloPassword <- ""
			return
		}
		hello, ok := pkt.Decoded.(*chproto.ClientHello)
		if !ok {
			peerHelloUser <- "NOT_CLIENT_HELLO"
			peerHelloPassword <- ""
			return
		}
		peerHelloUser <- hello.User
		peerHelloPassword <- hello.Password

		// Write a stub ServerHello.
		srv := &proto.ServerHello{
			Name:     "peer-proxy",
			Major:    24,
			Minor:    1,
			Revision: rev,
		}
		var buf proto.Buffer
		srv.EncodeAware(&buf, rev)
		if _, err := peerServer.Write(buf.Buf); err != nil {
			return
		}

		// Drain remaining bytes (addendum only; no replay queries) so writes don't block.
		capturedMu.Lock()
		_, _ = io.Copy(&captured, peerServer)
		capturedMu.Unlock()
	}()

	// Build the peer hello with the peer envelope in User/Password.
	peerHello := &chproto.ClientHello{
		Name:            "housegate",
		Major:           24,
		Minor:           1,
		ProtocolVersion: rev,
		User:            "__peer__|self:9000",
		Password:        "fake-jws",
		Database:        "default",
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := sess.RebindToPeer(ctx, newUp, peerHello); err != nil {
		t.Fatalf("RebindToPeer: %v", err)
	}

	// Assert the upstream was swapped.
	if sess.Upstream() != newUp {
		t.Fatalf("Upstream() after RebindToPeer did not point to newUp")
	}

	// Assert PeerServerHelloRaw and PeerRevision were populated.
	if len(sess.State().PeerServerHelloRaw) == 0 {
		t.Error("PeerServerHelloRaw not populated after RebindToPeer")
	}
	if sess.State().PeerRevision != rev {
		t.Errorf("PeerRevision = %d, want %d", sess.State().PeerRevision, rev)
	}

	// Assert the fake peer server received the correct peer envelope.
	gotUser := <-peerHelloUser
	if gotUser != "__peer__|self:9000" {
		t.Fatalf("peer server received User=%q, want __peer__|self:9000", gotUser)
	}
	gotPassword := <-peerHelloPassword
	if gotPassword != "fake-jws" {
		t.Fatalf("peer server received Password=%q, want fake-jws", gotPassword)
	}

	// Close the client end so io.Copy in the goroutine unblocks, then assert
	// no unauthenticated replay content was emitted.
	peerClient.Close()
	<-done // deterministic: wait for the goroutine's io.Copy to finish

	capturedMu.Lock()
	got := captured.Bytes()
	capturedMu.Unlock()

	if bytes.Contains(got, []byte("USE tenant1")) {
		t.Fatalf("RebindToPeer must not replay USE tenant1; captured=%q", got)
	}
	if bytes.Contains(got, []byte("SET max_execution_time=30")) {
		t.Fatalf("RebindToPeer must not replay SET max_execution_time; captured=%q", got)
	}
}

// TestSessionState_IsRouted_ExcludesForwardPivot is the regression for
// the ProxyB-sees-ProxyA-as-user-identity bug found 2026-04-29:
// forward.Plugin.pivotToPeer calls SetRouteTarget to memoize the current
// peer for OnQuery USE detection, but the side effect IsRouted()=true
// would cause routeplugin.Signer (RouteAware-opt-in) to fire on
// forward-pivoted sessions and overwrite the agent's per-query JWS in
// settings with the relay's JWS. The receiving proxy's auth plugin then
// validated the relay JWS instead of the agent's, recovering the wrong
// account.
//
// IsRouted() must return false for forward-pivoted sessions even though
// RouteTarget is non-empty — they are conceptually "forwarding" not
// "routed".
func TestSessionState_IsRouted_ExcludesForwardPivot(t *testing.T) {
	tests := []struct {
		name        string
		routeTarget string
		forwarding  bool
		want        bool
	}{
		{name: "fresh session", routeTarget: "", forwarding: false, want: false},
		{name: "stripper-routed (real __route__)", routeTarget: "peer:9001", forwarding: false, want: true},
		{name: "forward-pivoted", routeTarget: "peer:9001", forwarding: true, want: false},
		{name: "forwarding without route target", routeTarget: "", forwarding: true, want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := NewSessionState()
			if tt.routeTarget != "" {
				s.SetRouteTarget(tt.routeTarget)
			}
			if tt.forwarding {
				s.SetForwarding(true)
			}
			if got := s.IsRouted(); got != tt.want {
				t.Errorf("IsRouted()=%v want %v (route=%q forwarding=%v)",
					got, tt.want, tt.routeTarget, tt.forwarding)
			}
		})
	}
}

// TestSession_RebindToLocal verifies the remote→local pivot path used
// by forward.Plugin when a USE statement targets a database hosted on
// THIS proxy after a previous USE pivoted the session to a peer.
// Mirrors RebindToPeer but with three differences:
//   - hello carries no peer envelope (regular CH credentials)
//   - PeerServerHelloRaw / PeerRevision are NOT populated (peer state
//     belongs to the peer-rebind code path, not local)
//   - IsForwarding and RouteTarget are CLEARED so the chain stops
//     treating the session as forwarded
func TestSession_RebindToLocal(t *testing.T) {
	const rev = chproto.RevisionMinAddendum

	clientConn, _ := net.Pipe()
	defer clientConn.Close()
	sess := New(1, clientConn)

	placeholder, _ := net.Pipe()
	defer placeholder.Close()
	if err := sess.BindUpstream(context.Background(), chproto.NewCodec(placeholder, chproto.DirToUpstream)); err != nil {
		t.Fatalf("BindUpstream: %v", err)
	}

	// Pre-conditions: session was previously forwarded to a peer.
	sess.State().SetForwarding(true)
	sess.State().SetRouteTarget("peer.internal:9001")
	// Also pre-populate replayable state so we can verify RebindToLocal
	// replaces stale logical DB state with the physical DB from the local
	// hello before replaying.
	sess.State().SetDatabase("stale_logical_db")
	sess.State().AddSetting("max_execution_time", chproto.Setting{Key: "max_execution_time", Value: "30"})

	localServer, localClient := net.Pipe()
	newUp := chproto.NewCodec(localClient, chproto.DirToUpstream)

	var captured bytes.Buffer
	var capturedMu sync.Mutex
	helloUser := make(chan string, 1)
	done := make(chan struct{})

	go func() {
		defer close(done)
		defer localServer.Close()
		_ = localServer.SetDeadline(time.Now().Add(5 * time.Second))

		srvCodec := chproto.NewCodec(localServer, chproto.DirFromClient)
		pkt, err := srvCodec.ReadPacket(uint64(chproto.ClientHelloCode))
		if err != nil {
			helloUser <- "READ_ERROR: " + err.Error()
			return
		}
		hello := pkt.Decoded.(*chproto.ClientHello)
		helloUser <- hello.User

		srv := &proto.ServerHello{Name: "local-ch", Major: 24, Minor: 1, Revision: rev}
		var buf proto.Buffer
		srv.EncodeAware(&buf, rev)
		if _, err := localServer.Write(buf.Buf); err != nil {
			return
		}

		capturedMu.Lock()
		_, _ = io.Copy(&captured, localServer)
		capturedMu.Unlock()
	}()

	localHello := &chproto.ClientHello{
		Name:            "housegate",
		Major:           24,
		Minor:           1,
		ProtocolVersion: rev,
		User:            "default", // regular CH creds — NO peer envelope
		Password:        "",
		Database:        "physical_db",
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := sess.RebindToLocal(ctx, newUp, localHello); err != nil {
		t.Fatalf("RebindToLocal: %v", err)
	}

	// Upstream was swapped.
	if sess.Upstream() != newUp {
		t.Fatalf("Upstream() did not swap to newUp")
	}

	// Forward state cleared.
	if sess.State().IsForwarding {
		t.Errorf("IsForwarding still true after RebindToLocal")
	}
	if got := sess.State().GetRouteTarget(); got != "" {
		t.Errorf("RouteTarget=%q after RebindToLocal, want empty", got)
	}
	if got := sess.State().Database; got != "physical_db" {
		t.Errorf("Database=%q after RebindToLocal, want physical_db", got)
	}

	// Peer-specific state must NOT be populated by a local rebind.
	if len(sess.State().PeerServerHelloRaw) != 0 {
		t.Errorf("PeerServerHelloRaw must not be populated by RebindToLocal")
	}

	// Hello must carry the regular user, not a peer envelope.
	gotUser := <-helloUser
	if gotUser != "default" {
		t.Fatalf("local CH received User=%q, want %q", gotUser, "default")
	}

	// Verify RebindToLocal did not emit an internal USE query. The local
	// hello already selected physical_db, and the triggering client USE
	// still flows through the normal query path after rebind; replaying a
	// second USE here can surface an unauthenticated internal query through
	// proxy upstreams.
	localClient.Close()
	<-done
	capturedMu.Lock()
	got := captured.Bytes()
	capturedMu.Unlock()
	if bytes.Contains(got, []byte("USE stale_logical_db")) {
		t.Errorf("Replay used stale logical database; captured=%q", got)
	}
	if bytes.Contains(got, []byte("USE physical_db")) {
		t.Errorf("RebindToLocal must not replay USE physical_db; captured=%q", got)
	}
	if !bytes.Contains(got, []byte("SET max_execution_time=30")) {
		t.Errorf("Replay missing SET max_execution_time; captured=%q", got)
	}
}

// switchServer answers one ClientHello with a ServerHello advertising rev and
// then drains everything else; it reports the hello it saw.
func switchServer(t *testing.T, conn net.Conn, rev int, hellos chan<- *chproto.ClientHello) {
	t.Helper()
	switchServerWith(t, conn, proto.ServerHello{Name: "switch-target", Major: 24, Minor: 1, Revision: rev}, hellos)
}

// switchServerWith answers one ClientHello with srv. Like ClickHouse, it
// encodes the hello at min(advertised, client) revision.
func switchServerWith(t *testing.T, conn net.Conn, srv proto.ServerHello, hellos chan<- *chproto.ClientHello) {
	t.Helper()
	go func() {
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
		codec := chproto.NewCodec(conn, chproto.DirFromClient)
		pkt, err := codec.ReadPacket(uint64(chproto.ClientHelloCode))
		if err != nil {
			hellos <- nil
			return
		}
		got := pkt.Decoded.(*chproto.ClientHello)
		hellos <- got
		var buf proto.Buffer
		srv.EncodeAware(&buf, min(srv.Revision, int(got.ProtocolVersion)))
		if _, err := conn.Write(buf.Buf); err != nil {
			return
		}
		_, _ = io.Copy(io.Discard, conn)
	}()
}

// assertConnClosed proves the client side of a pipe was closed by the session.
// The peer keeps draining, so a write would succeed on an open conn.
func assertConnClosed(t *testing.T, conn net.Conn) {
	t.Helper()
	if _, err := conn.Write([]byte{0}); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("write on the new conn: err = %v, want io.ErrClosedPipe (the switch must close it)", err)
	}
}

// assertSwitchRefused checks a refused switch left the old upstream bound and
// the session state untouched.
func assertSwitchRefused(t *testing.T, sess Session, old *chproto.Codec, before SessionStateSnapshot, beforeHello *chproto.ClientHello) {
	t.Helper()
	if sess.Upstream() != old {
		t.Fatal("the old upstream must stay bound after a refusal")
	}
	if after := sess.State().Snapshot(); !reflect.DeepEqual(after, before) {
		t.Fatalf("state changed on refusal:\n before %+v\n after  %+v", before, after)
	}
	if after := sess.State().UpstreamHello(); !reflect.DeepEqual(after, beforeHello) {
		t.Fatalf("stored hello changed on refusal: before %+v after %+v", beforeHello, after)
	}
}

func boundSession(t *testing.T) (Session, *chproto.Codec) {
	t.Helper()
	clientConn, _ := net.Pipe()
	t.Cleanup(func() { clientConn.Close() })
	sess := New(1, clientConn)
	placeholder, _ := net.Pipe()
	t.Cleanup(func() { placeholder.Close() })
	old := chproto.NewCodec(placeholder, chproto.DirToUpstream)
	if err := sess.BindUpstream(context.Background(), old); err != nil {
		t.Fatal(err)
	}
	return sess, old
}

func TestSession_SwitchUpstreamReplaysHelloVerbatim(t *testing.T) {
	const rev = chproto.RevisionMinAddendum
	sess, _ := boundSession(t)
	sess.State().ClientRevision = rev
	sess.State().SetForwarding(false)
	sess.State().SetDatabase("before")
	serverConn, clientConn := net.Pipe()
	hellos := make(chan *chproto.ClientHello, 1)
	switchServer(t, serverConn, rev, hellos)
	newUp := chproto.NewCodec(clientConn, chproto.DirToUpstream)
	hello := &chproto.ClientHello{Name: "clickhouse-client", Major: 26, Minor: 3, ProtocolVersion: rev, User: "default", Password: "pw", Database: "devuser1"}

	if err := sess.SwitchUpstream(context.Background(), newUp, hello); err != nil {
		t.Fatalf("SwitchUpstream: %v", err)
	}
	got := <-hellos
	if got == nil || got.User != "default" || got.Password != "pw" || got.Database != "devuser1" || got.Name != "clickhouse-client" {
		t.Fatalf("upstream saw hello %+v, want the verbatim replay", got)
	}
	if sess.Upstream() != newUp || newUp.Revision() != rev {
		t.Fatalf("upstream not swapped (rev=%d)", newUp.Revision())
	}
	if stored := sess.State().UpstreamHello(); stored == nil || stored.Database != "devuser1" {
		t.Fatalf("stored upstream hello = %+v", stored)
	}
	snap := sess.State().Snapshot()
	if snap.IsForwarding || snap.IsPeerTrusted || snap.RouteTarget != "" || len(sess.State().PeerServerHelloRaw) != 0 {
		t.Fatalf("SwitchUpstream must not write peer/forward state: %+v", snap)
	}
	// The database of the previous server may not exist on this one: the relay
	// opens its completion probes in Database.
	if snap.Database != "devuser1" {
		t.Errorf("Database = %q after the switch, want the one the new upstream was opened in", snap.Database)
	}
}

func TestSession_SwitchUpstreamRefusesALowerRevision(t *testing.T) {
	const clientRev = chproto.RevisionMinAddendum
	sess, old := boundSession(t)
	sess.State().ClientRevision = clientRev
	sess.State().SetUpstreamHello(&chproto.ClientHello{Database: "before"})
	serverConn, clientConn := net.Pipe()
	hellos := make(chan *chproto.ClientHello, 1)
	switchServer(t, serverConn, clientRev-1, hellos)
	newUp := chproto.NewCodec(clientConn, chproto.DirToUpstream)

	before := sess.State().Snapshot()
	err := sess.SwitchUpstream(context.Background(), newUp, &chproto.ClientHello{ProtocolVersion: clientRev, Database: "after"})
	if !errors.Is(err, ErrUpstreamRevisionTooLow) {
		t.Fatalf("err = %v, want ErrUpstreamRevisionTooLow", err)
	}
	if sess.Upstream() != old {
		t.Fatal("the old upstream must stay bound after a refusal")
	}
	if stored := sess.State().UpstreamHello(); stored == nil || stored.Database != "before" {
		t.Fatalf("stored hello changed to %+v on refusal", stored)
	}
	if after := sess.State().Snapshot(); !reflect.DeepEqual(after, before) {
		t.Fatalf("state changed on refusal:\n before %+v\n after  %+v", before, after)
	}
	assertConnClosed(t, clientConn)
}

func TestSession_SwitchUpstreamClosesNewConnOnHandshakeFailure(t *testing.T) {
	const rev = chproto.RevisionMinAddendum
	sess, old := boundSession(t)
	sess.State().ClientRevision = rev
	sess.State().SetUpstreamHello(&chproto.ClientHello{Database: "before"})
	before, beforeHello := sess.State().Snapshot(), sess.State().UpstreamHello()
	serverConn, clientConn := net.Pipe()
	go func() {
		defer serverConn.Close()
		_ = serverConn.SetDeadline(time.Now().Add(5 * time.Second))
		codec := chproto.NewCodec(serverConn, chproto.DirFromClient)
		if _, err := codec.ReadPacket(uint64(chproto.ClientHelloCode)); err != nil {
			return
		}
		codec.SetRevision(rev)
		if err := codec.WriteException(&chproto.Exception{Code: 516, Name: "DB::Exception", Message: "authentication failed"}); err != nil {
			return
		}
		_, _ = io.Copy(io.Discard, serverConn)
	}()

	err := sess.SwitchUpstream(context.Background(), chproto.NewCodec(clientConn, chproto.DirToUpstream), &chproto.ClientHello{ProtocolVersion: rev})
	if err == nil {
		t.Fatal("SwitchUpstream succeeded against an upstream that rejected the handshake")
	}
	assertSwitchRefused(t, sess, old, before, beforeHello)
	assertConnClosed(t, clientConn)
}

func TestSession_SwitchUpstreamRefusesNilHello(t *testing.T) {
	sess, old := boundSession(t)
	sess.State().ClientRevision = chproto.RevisionMinAddendum
	before, beforeHello := sess.State().Snapshot(), sess.State().UpstreamHello()
	serverConn, clientConn := net.Pipe()
	go func() { _, _ = io.Copy(io.Discard, serverConn) }()
	t.Cleanup(func() { serverConn.Close() })

	err := sess.SwitchUpstream(context.Background(), chproto.NewCodec(clientConn, chproto.DirToUpstream), nil)
	if !errors.Is(err, ErrRebindDenied) {
		t.Fatalf("err = %v, want ErrRebindDenied", err)
	}
	assertSwitchRefused(t, sess, old, before, beforeHello)
	assertConnClosed(t, clientConn)
}

func TestSession_SwitchUpstreamClampsHelloToClientRevision(t *testing.T) {
	const clientRev = chproto.RevisionMinAddendum
	sess, _ := boundSession(t)
	sess.State().ClientRevision = clientRev
	serverConn, clientConn := net.Pipe()
	hellos := make(chan *chproto.ClientHello, 1)
	switchServer(t, serverConn, chproto.MaxSupportedRevision, hellos)
	newUp := chproto.NewCodec(clientConn, chproto.DirToUpstream)
	hello := &chproto.ClientHello{Name: "clickhouse-client", ProtocolVersion: chproto.MaxSupportedRevision, User: "default", Database: "devuser1"}

	if err := sess.SwitchUpstream(context.Background(), newUp, hello); err != nil {
		t.Fatalf("SwitchUpstream: %v", err)
	}
	if got := <-hellos; got == nil || got.ProtocolVersion != clientRev {
		t.Fatalf("upstream saw hello %+v, want ProtocolVersion clamped to %d", got, clientRev)
	}
	if sess.Upstream() != newUp || newUp.Revision() != clientRev {
		t.Fatalf("upstream not switched at exactly the client revision (rev=%d)", newUp.Revision())
	}
	if stored := sess.State().UpstreamHello(); stored == nil || stored.ProtocolVersion != clientRev {
		t.Fatalf("stored upstream hello = %+v, want the clamped hello", stored)
	}
	if hello.ProtocolVersion != chproto.MaxSupportedRevision {
		t.Fatalf("caller's hello mutated: ProtocolVersion = %d", hello.ProtocolVersion)
	}
}

func TestSession_SwitchUpstreamRefusesADifferentTimezone(t *testing.T) {
	const rev = chproto.RevisionMinAddendum
	sess, old := boundSession(t)
	sess.State().ClientRevision = rev
	sess.State().Timezone = "UTC"
	sess.State().SetUpstreamHello(&chproto.ClientHello{Database: "before"})
	before, beforeHello := sess.State().Snapshot(), sess.State().UpstreamHello()
	serverConn, clientConn := net.Pipe()
	hellos := make(chan *chproto.ClientHello, 1)
	switchServerWith(t, serverConn, proto.ServerHello{Name: "switch-target", Major: 24, Minor: 1, Revision: rev, Timezone: "Asia/Tokyo"}, hellos)

	err := sess.SwitchUpstream(context.Background(), chproto.NewCodec(clientConn, chproto.DirToUpstream), &chproto.ClientHello{ProtocolVersion: rev, Database: "after"})
	if !errors.Is(err, ErrUpstreamTimezoneMismatch) {
		t.Fatalf("err = %v, want ErrUpstreamTimezoneMismatch", err)
	}
	assertSwitchRefused(t, sess, old, before, beforeHello)
	assertConnClosed(t, clientConn)
}

func TestSession_SwitchUpstreamAcceptsTheSameTimezone(t *testing.T) {
	const rev = chproto.RevisionMinAddendum
	for _, timezone := range []string{"UTC", "Etc/UTC"} {
		t.Run(timezone, func(t *testing.T) {
			sess, _ := boundSession(t)
			sess.State().ClientRevision = rev
			sess.State().Timezone = "UTC"
			serverConn, clientConn := net.Pipe()
			hellos := make(chan *chproto.ClientHello, 1)
			switchServerWith(t, serverConn, proto.ServerHello{Name: "switch-target", Major: 24, Minor: 1, Revision: rev, Timezone: timezone}, hellos)
			newUp := chproto.NewCodec(clientConn, chproto.DirToUpstream)

			if err := sess.SwitchUpstream(context.Background(), newUp, &chproto.ClientHello{ProtocolVersion: rev}); err != nil {
				t.Fatalf("SwitchUpstream: %v", err)
			}
			if sess.Upstream() != newUp {
				t.Fatal("upstream not switched")
			}
		})
	}
}

func TestSessionStateSnapshot_AcceptsTimezone(t *testing.T) {
	// What system.time_zones of ClickHouse lists for UTC.
	utc := []string{"UTC", "UCT", "Universal", "Zulu", "Etc/UTC", "Etc/UCT", "Etc/Universal", "Etc/Zulu"}
	for _, client := range utc {
		for _, server := range utc {
			if !(SessionStateSnapshot{Timezone: client}).AcceptsTimezone(server) {
				t.Errorf("a client in %s is refused by a server in %s", client, server)
			}
		}
	}
	for _, tc := range []struct {
		client, server string
		want           bool
	}{
		{client: "Asia/Tokyo", server: "Asia/Tokyo", want: true},
		{client: "", server: "Asia/Tokyo", want: true}, // the session recorded none
		{client: "UTC", server: "Asia/Tokyo"},
		{client: "Asia/Tokyo", server: "Etc/UTC"},
		{client: "UTC", server: "Europe/London"}, // the same clock in winter only
		{client: "UTC", server: ""},
	} {
		if got := (SessionStateSnapshot{Timezone: tc.client}).AcceptsTimezone(tc.server); got != tc.want {
			t.Errorf("client %q, server %q: accepted = %v, want %v", tc.client, tc.server, got, tc.want)
		}
	}
}

func TestSession_SwitchUpstreamHonoursContext(t *testing.T) {
	const rev = chproto.RevisionMinAddendum
	for _, tc := range []struct {
		name string
		ctx  func() (context.Context, context.CancelFunc)
		want error
	}{
		{"deadline", func() (context.Context, context.CancelFunc) {
			return context.WithTimeout(context.Background(), 100*time.Millisecond)
		}, context.DeadlineExceeded},
		{"cancel", func() (context.Context, context.CancelFunc) {
			ctx, cancel := context.WithCancel(context.Background())
			time.AfterFunc(100*time.Millisecond, cancel)
			return ctx, cancel
		}, context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sess, old := boundSession(t)
			sess.State().ClientRevision = rev
			sess.State().SetUpstreamHello(&chproto.ClientHello{Database: "before"})
			before, beforeHello := sess.State().Snapshot(), sess.State().UpstreamHello()
			serverConn, clientConn := net.Pipe()
			t.Cleanup(func() { serverConn.Close() })
			// The upstream accepts the hello and never answers.
			go func() { _, _ = io.Copy(io.Discard, serverConn) }()
			ctx, cancel := tc.ctx()
			defer cancel()

			start := time.Now()
			err := sess.SwitchUpstream(ctx, chproto.NewCodec(clientConn, chproto.DirToUpstream), &chproto.ClientHello{ProtocolVersion: rev})
			if !errors.Is(err, tc.want) {
				t.Fatalf("err = %v, want %v", err, tc.want)
			}
			if elapsed := time.Since(start); elapsed > 3*time.Second {
				t.Fatalf("SwitchUpstream took %v; the context should have ended it", elapsed)
			}
			assertSwitchRefused(t, sess, old, before, beforeHello)
			assertConnClosed(t, clientConn)
		})
	}
}

// confirmRefusal is an error a caller's confirm returns.
type confirmRefusal struct{ code int }

func (e *confirmRefusal) Error() string { return "refused by the new server" }

// The session moves only after confirm returned nil: until then the old
// upstream stays bound, and the new server has completed its handshake.
func TestSession_SwitchUpstreamConfirmedMovesAfterTheConfirmation(t *testing.T) {
	const rev = chproto.RevisionMinAddendum
	sess, old := boundSession(t)
	sess.State().ClientRevision = rev
	serverConn, clientConn := net.Pipe()
	hellos := make(chan *chproto.ClientHello, 1)
	switchServer(t, serverConn, rev, hellos)
	newUp := chproto.NewCodec(clientConn, chproto.DirToUpstream)

	calls := 0
	confirm := func(_ context.Context, up *chproto.Codec) error {
		calls++
		if up != newUp || up.Revision() != rev {
			t.Errorf("confirm got codec %p at revision %d, want the new upstream after its handshake", up, up.Revision())
		}
		if sess.Upstream() != old {
			t.Error("the session moved before the confirmation returned")
		}
		if stored := sess.State().UpstreamHello(); stored != nil {
			t.Errorf("stored upstream hello = %+v before the confirmation returned", stored)
		}
		return nil
	}
	if err := sess.(ConfirmedSwitcher).SwitchUpstreamConfirmed(context.Background(), newUp, &chproto.ClientHello{ProtocolVersion: rev, Database: "after"}, confirm); err != nil {
		t.Fatalf("SwitchUpstreamConfirmed: %v", err)
	}
	if got := <-hellos; got == nil || got.Database != "after" {
		t.Fatalf("upstream saw hello %+v, want database after", got)
	}
	if calls != 1 {
		t.Fatalf("confirm ran %d times, want once", calls)
	}
	if sess.Upstream() != newUp {
		t.Fatal("the session did not move after the confirmation")
	}
	if stored := sess.State().UpstreamHello(); stored == nil || stored.Database != "after" {
		t.Fatalf("stored upstream hello = %+v", stored)
	}
}

func TestSession_SwitchUpstreamConfirmedStaysWhenTheConfirmationFails(t *testing.T) {
	const rev = chproto.RevisionMinAddendum
	sess, old := boundSession(t)
	sess.State().ClientRevision = rev
	sess.State().SetUpstreamHello(&chproto.ClientHello{Database: "before"})
	before, beforeHello := sess.State().Snapshot(), sess.State().UpstreamHello()
	serverConn, clientConn := net.Pipe()
	switchServer(t, serverConn, rev, make(chan *chproto.ClientHello, 1))

	err := sess.(ConfirmedSwitcher).SwitchUpstreamConfirmed(context.Background(), chproto.NewCodec(clientConn, chproto.DirToUpstream), &chproto.ClientHello{ProtocolVersion: rev, Database: "after"},
		func(context.Context, *chproto.Codec) error { return &confirmRefusal{code: 7} })
	var refusal *confirmRefusal
	if !errors.As(err, &refusal) || refusal.code != 7 {
		t.Fatalf("err = %v, want the confirmation's own error", err)
	}
	assertSwitchRefused(t, sess, old, before, beforeHello)
	assertConnClosed(t, clientConn)
}

// A server the client leg cannot talk to is refused before anything is asked
// of it.
func TestSession_SwitchUpstreamConfirmedChecksTheServerFirst(t *testing.T) {
	const rev = chproto.RevisionMinAddendum
	sess, old := boundSession(t)
	sess.State().ClientRevision = rev
	sess.State().Timezone = "UTC"
	before, beforeHello := sess.State().Snapshot(), sess.State().UpstreamHello()
	serverConn, clientConn := net.Pipe()
	switchServerWith(t, serverConn, proto.ServerHello{Name: "switch-target", Major: 24, Minor: 1, Revision: rev, Timezone: "Asia/Tokyo"}, make(chan *chproto.ClientHello, 1))

	err := sess.(ConfirmedSwitcher).SwitchUpstreamConfirmed(context.Background(), chproto.NewCodec(clientConn, chproto.DirToUpstream), &chproto.ClientHello{ProtocolVersion: rev},
		func(context.Context, *chproto.Codec) error {
			t.Error("confirm ran on a server whose timezone was refused")
			return nil
		})
	if !errors.Is(err, ErrUpstreamTimezoneMismatch) {
		t.Fatalf("err = %v, want ErrUpstreamTimezoneMismatch", err)
	}
	assertSwitchRefused(t, sess, old, before, beforeHello)
	assertConnClosed(t, clientConn)
}

// The context of the switch bounds the confirmation too: a server that never
// answers it cannot hold the session.
func TestSession_SwitchUpstreamConfirmedBoundsTheConfirmation(t *testing.T) {
	const rev = chproto.RevisionMinAddendum
	sess, old := boundSession(t)
	sess.State().ClientRevision = rev
	before, beforeHello := sess.State().Snapshot(), sess.State().UpstreamHello()
	serverConn, clientConn := net.Pipe()
	switchServer(t, serverConn, rev, make(chan *chproto.ClientHello, 1))
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	start := time.Now()
	err := sess.(ConfirmedSwitcher).SwitchUpstreamConfirmed(ctx, chproto.NewCodec(clientConn, chproto.DirToUpstream), &chproto.ClientHello{ProtocolVersion: rev},
		func(_ context.Context, up *chproto.Codec) error {
			_, err := up.ReadPacket(uint64(chproto.ServerExceptionCode)) // never answered
			return err
		})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want context.DeadlineExceeded", err)
	}
	if elapsed := time.Since(start); elapsed > 3*time.Second {
		t.Fatalf("the switch took %v; its context should have ended it", elapsed)
	}
	assertSwitchRefused(t, sess, old, before, beforeHello)
	assertConnClosed(t, clientConn)
}
