package proxy

import (
	"context"
	"errors"
	"io"
	"net"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"weak"

	"github.com/ClickHouse/ch-go/proto"

	"github.com/housegate/housegate/pkg/chproto"
	"github.com/housegate/housegate/pkg/chsession"
	"github.com/housegate/housegate/pkg/plugin"
)

// Spec 2026-10-09 §6.5, the relay's half: when Relay terminates a signed INSERT
// before WriteQuery begins, its abort carries the proof that the Query never
// left (QueryContext.UpstreamQueryUnsent); once the write started, it carries
// none. What sistatement does with the proof, releasing or burning the
// client_seq it reserved, is tested with the real plugin through a real relay
// in the storage-integrity module (relay_presend_seq_test.go of its
// plugins/sistatement package).

// presendSession hides its upstream once drop is set, the shape of a session
// whose upstream went away between the strict hook and the forward.
type presendSession struct {
	chsession.Session
	drop atomic.Bool
}

func (s *presendSession) Upstream() *chproto.Codec {
	if s.drop.Load() {
		return nil
	}
	return s.Session.Upstream()
}

// forgedQueryID holds the active-query slot in the "active query race" case.
const forgedQueryID = "someone-else"

// signedStatementID is the query ID the strict hook of these tests gives the
// INSERT, as a plugin does when it signs the statement.
const signedStatementID = "signed-statement"

// presendRelay runs one signed INSERT through a Relay whose planPlugin puts it
// on a signed lane. site is the outcome of the strict input-complete hook, the
// point at which a plugin has signed the statement: it may refuse, or break
// what the forward that follows needs.
type presendRelay struct {
	*deferredHarness
	inline   bool
	hooks    *planPlugin
	sess     *presendSession
	upWrites *failDeferredClientWriteConn                      // the relay's end of the upstream connection
	signed   atomic.Pointer[weak.Pointer[plugin.QueryContext]] // never a strong reference
}

func accepted(*presendRelay) error { return nil }

func newPresendRelay(t *testing.T, inline bool, site func(*presendRelay) error) *presendRelay {
	t.Helper()
	p := &presendRelay{inline: inline, hooks: newPlanPlugin(installDeferredInsert)}
	if inline {
		p.hooks.plan = installSynthesizedInsert
	}
	p.hooks.strict = func(qctx *plugin.QueryContext) error {
		wp := weak.Make(qctx)
		p.signed.Store(&wp)
		qctx.Query.ID = signedStatementID
		return site(p)
	}

	clientProxy, proxyClient := net.Pipe()
	upstreamProxy, proxyUpstream := net.Pipe()
	p.sess = &presendSession{Session: chsession.New(1, proxyClient)}
	p.sess.Client().SetRevision(deferredTestRev)
	p.upWrites = &failDeferredClientWriteConn{Conn: proxyUpstream}
	up := chproto.NewCodec(p.upWrites, chproto.DirToUpstream)
	up.SetRevision(deferredTestRev)
	if err := p.sess.BindUpstream(context.Background(), up); err != nil {
		t.Fatalf("BindUpstream: %v", err)
	}
	r := withRefusalHooks(&Relay{sess: p.sess, hooks: p.hooks})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	p.deferredHarness = &deferredHarness{clientProxy: clientProxy, proxyClient: proxyClient, upstreamProxy: upstreamProxy, proxyUpstream: proxyUpstream, relay: r, loopErr: make(chan error, 2), cancel: cancel}
	go func() { p.loopErr <- r.clientToUpstream(ctx) }()
	go func() { p.loopErr <- r.upstreamToClient(ctx) }()
	go func() { _, _ = io.Copy(io.Discard, clientProxy) }()
	t.Cleanup(func() {
		cancel()
		_ = clientProxy.Close()
		_ = upstreamProxy.Close()
	})
	return p
}

// run sends the INSERT, waits until the relay completed it and stops the relay.
func (p *presendRelay) run(t *testing.T) {
	t.Helper()
	writeAllConn(t, p.clientProxy, encodeInsertQuery(t, "client-id", synthesizedBody))
	writeAllConn(t, p.clientProxy, encodeEmptyClientData(t))
	if !p.inline {
		writeAllConn(t, p.clientProxy, encodeNonEmptyClientDataPacket(t, deferredTestRev))
		writeAllConn(t, p.clientProxy, encodeEmptyClientData(t))
	}
	select {
	case <-p.hooks.completed:
	case <-time.After(10 * time.Second):
		t.Fatalf("the INSERT never completed; hooks fired: %q", p.hooks.recorded())
	}
	if id, active := p.relay.currentActiveQuery(); active && id == forgedQueryID {
		// No query owns the forged slot; teardown must not complete it.
		p.relay.takeActiveQuery()
	}
	p.close(t)
}

// requireCalls checks every hook the relay fired: those that lead to the strict
// hook on the lane, then want.
func (p *presendRelay) requireCalls(t *testing.T, want ...string) {
	t.Helper()
	admitted := []string{"query", "data", "strict"}
	if p.inline {
		admitted = []string{"query", "strict"}
	}
	if got, want := p.hooks.recorded(), append(admitted, want...); !slices.Equal(got, want) {
		t.Fatalf("hooks fired = %q, want %q", got, want)
	}
}

var signedLanes = []struct {
	name   string
	inline bool
}{{"deferred", false}, {"synthesized", true}}

func TestRelay_SignedInsertPreSendTerminationCarriesTheUnsentProof(t *testing.T) {
	for _, lane := range signedLanes {
		for name, site := range map[string]func(*presendRelay) error{
			"later strict hook refuses (close)": func(*presendRelay) error { return errors.New("agent-sign: key unavailable") },
			"later strict hook refuses (keep)": func(*presendRelay) error {
				return &chproto.ClientError{Code: chproto.CodeTooManyParts, Message: "retry later", KeepSession: true}
			},
			"no upstream after strict hook": func(p *presendRelay) error { p.sess.drop.Store(true); return nil },
			// Unreachable in production: clientToUpstream refuses a new Query while
			// currentActiveQuery reports one in flight (relay.go "client sent query
			// ... before upstream completed query"), so nothing else can hold the
			// active slot when forwardSignedInsert calls beginActiveQuery. The test
			// forges the slot to cover that defensive branch.
			"active query race": func(p *presendRelay) error {
				p.relay.queryMu.Lock()
				p.relay.activeQuery, p.relay.activeQueryID = true, forgedQueryID
				p.relay.queryMu.Unlock()
				return nil
			},
		} {
			t.Run(lane.name+"/"+name, func(t *testing.T) {
				p := newPresendRelay(t, lane.inline, site)
				p.run(t)
				p.requireCalls(t, "abort "+signedStatementID+" unsent", "complete")
			})
		}
	}
}

// Once the write of the Query began, bytes may have reached the upstream, so
// neither a failed write nor an upstream that refuses the INSERT where the lane
// expects the sample block carries the proof.
func TestRelay_SignedInsertTerminationAfterQueryWriteCarriesNoUnsentProof(t *testing.T) {
	for _, lane := range signedLanes {
		t.Run(lane.name+"/the Query write fails", func(t *testing.T) {
			p := newPresendRelay(t, lane.inline, func(p *presendRelay) error { p.upWrites.fail.Store(true); return nil })
			p.run(t)
			p.requireCalls(t, "abort "+signedStatementID, "complete")
		})
		t.Run(lane.name+"/upstream refuses at the sample step", func(t *testing.T) {
			p := newPresendRelay(t, lane.inline, accepted)
			upDone := make(chan error, 1)
			go func() {
				up := chproto.NewCodec(p.upstreamProxy, chproto.DirFromClient)
				up.SetRevision(deferredTestRev)
				up.SetCompression(proto.CompressionDisabled)
				upDone <- func() error {
					if _, err := up.ReadPacket(uint64(chproto.ClientQueryCode)); err != nil {
						return err
					}
					if _, err := up.ReadPacket(); err != nil { // external-tables marker
						return err
					}
					// An Exception that overtakes the relay's note that the marker is
					// out takes the path of a backpressured writer instead.
					for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(time.Millisecond) {
						if gate := p.relay.currentDeferredInput(); gate == nil || gate.markerWritten() {
							break
						}
						if time.Now().After(deadline) {
							return errors.New("the relay did not note that the marker is out")
						}
					}
					return up.WriteException(&chproto.Exception{Code: 60, Name: "DB::Exception", Message: "Table db.t does not exist"})
				}()
			}()
			p.run(t)
			if err := <-upDone; err != nil {
				t.Fatalf("upstream: %v", err)
			}
			p.requireCalls(t, "abort "+signedStatementID, "exception", "complete")
		})
	}
}

// abortUnsentQuery enforces its pre-send-only contract: called for a query
// whose upstream WriteQuery has begun (a reject closure reached after the
// write), it must not vouch for the query. The abort then carries no proof, on
// which a plugin burns the seq it reserved.
func TestRelay_AbortUnsentAfterQueryWriteBeganBurnsClientSeq(t *testing.T) {
	for _, lane := range signedLanes {
		for _, tc := range []struct {
			name    string
			written bool
			abort   string
		}{
			{"before write (released)", false, "abort " + signedStatementID + " unsent"},
			{"after write began (burned)", true, "abort " + signedStatementID},
		} {
			t.Run(lane.name+"/"+tc.name, func(t *testing.T) {
				client, proxyClient := net.Pipe()
				defer client.Close()
				hooks := newPlanPlugin(nil)
				r := NewRelay(chsession.New(1, proxyClient), hooks, nil, nil)
				qctx := &plugin.QueryContext{Session: r.sess, Query: &chproto.Query{ID: signedStatementID}}
				if lane.inline {
					installSynthesizedInsert(qctx)
				} else {
					installDeferredInsert(qctx)
				}
				if tc.written {
					defer r.markSignedQueryWriteBegun(qctx.Query.ID)()
				}
				r.abortUnsentQuery(context.Background(), qctx)
				if got, want := hooks.recorded(), []string{tc.abort, "complete"}; !slices.Equal(got, want) {
					t.Fatalf("hooks fired = %q, want %q", got, want)
				}
				// A plugin may settle the statement after the hook returned.
				if qctx.UpstreamQueryUnsent == tc.written {
					t.Fatalf("UpstreamQueryUnsent = %v after the abort, want %v", qctx.UpstreamQueryUnsent, !tc.written)
				}
			})
		}
	}
}

// unsentRecordingPrepareHooks records the unsent proof every abort carries.
type unsentRecordingPrepareHooks struct {
	relayPrepareHooks
	mu     sync.Mutex
	aborts []bool
}

func (h *unsentRecordingPrepareHooks) OnQueryAbort(_ context.Context, qctx *plugin.QueryContext) {
	h.mu.Lock()
	h.aborts = append(h.aborts, qctx.UpstreamQueryUnsent)
	h.mu.Unlock()
}

// A preparation continuation can install a DeferredInsert plan after the
// AgentPrepare lane already began the active query and may have sequenced the
// statement. Relay refuses that ownership conflict like the synthesized lane
// does: unmarked, and without the unsent proof.
func TestRelay_DeferredInsertAfterAgentPrepareIsAnOwnershipConflict(t *testing.T) {
	signedPrepared := plugin.PreparedAgentQuery{Query: &chproto.Query{ID: "prepared", Body: "INSERT INTO db.t FORMAT Native", Settings: signedSettings()}}
	hooks := &unsentRecordingPrepareHooks{relayPrepareHooks: relayPrepareHooks{
		prepare:   func(context.Context) (plugin.PreparedAgentQuery, error) { return signedPrepared, nil },
		intent:    func(context.Context, plugin.PreparedAgentQuery) error { return nil },
		authorize: func(context.Context, plugin.PreparedAgentQuery) error { return nil },
		unknown:   func(context.Context, plugin.PreparedAgentQuery) error { return nil },
		onResume: func(qctx *plugin.QueryContext) error {
			qctx.DeferredInsert = &plugin.DeferredInsertPlan{SampleColumns: []chproto.SampleColumn{{Name: "v", Type: "UInt64"}}, MaxPayloadBytes: 1 << 20}
			return nil
		},
	}}
	clientPeer, clientProxy := net.Pipe()
	upstreamPeer, upstreamProxy := net.Pipe()
	defer clientPeer.Close()
	defer upstreamPeer.Close()
	const rev = chproto.MaxSupportedRevision
	sess := chsession.New(1, clientProxy)
	sess.Client().SetRevision(rev)
	up := chproto.NewCodec(upstreamProxy, chproto.DirToUpstream)
	up.SetRevision(rev)
	if err := sess.BindUpstream(context.Background(), up); err != nil {
		t.Fatalf("BindUpstream: %v", err)
	}
	r := withRefusalHooks(NewRelay(sess, hooks, nil, nil))
	client := chproto.NewCodec(clientPeer, chproto.DirToUpstream)
	client.SetRevision(rev)
	run := make(chan error, 1)
	go func() { run <- r.clientToUpstream(context.Background()) }()
	if err := client.WriteQuery(&chproto.Query{ID: "signed", Body: "INSERT INTO db.t FORMAT Native", Settings: signedSettings()}); err != nil {
		t.Fatalf("write query: %v", err)
	}
	_ = clientPeer.SetReadDeadline(time.Now().Add(2 * time.Second))
	pkt, err := client.ReadPacket(uint64(chproto.ServerExceptionCode))
	if err != nil {
		t.Fatalf("read exception: %v", err)
	}
	exc, ok := pkt.Decoded.(*chproto.Exception)
	if !ok || !strings.Contains(exc.Message, "DeferredInsert conflicts with another ownership plan") {
		t.Fatalf("client got packet %d %#v, want the ownership-conflict Exception", pkt.Type, pkt.Decoded)
	}
	if chproto.HasSeqUnspentSuffix(exc.Message) {
		t.Fatalf("post-preparation conflict carries the unspent marker: %q", exc.Message)
	}
	_ = clientPeer.Close()
	select {
	case <-run:
	case <-time.After(2 * time.Second):
		t.Fatal("relay did not finish")
	}
	hooks.mu.Lock()
	defer hooks.mu.Unlock()
	if len(hooks.aborts) != 1 || hooks.aborts[0] {
		t.Fatalf("aborts (unsent proof) = %v, want exactly one abort without the proof", hooks.aborts)
	}
	if _, active := r.currentActiveQuery(); active {
		t.Fatal("the prepared query's active slot was not released")
	}
}

// The write-boundary guard must not keep a completed signed INSERT's
// QueryContext reachable: on the synthesized lane it owns the typed blocks and
// the encoded payload, which would otherwise stay pinned on every idle agent
// session for the connection's lifetime.
func TestRelay_SignedInsertQueryContextIsNotRetainedAfterCompletion(t *testing.T) {
	for _, lane := range signedLanes {
		t.Run(lane.name, func(t *testing.T) {
			p := newPresendRelay(t, lane.inline, accepted)
			payload := encodeNonEmptyClientDataPacket(t, deferredTestRev)
			if lane.inline {
				payload = synthesizedPacket(t, deferredTestRev)
			}
			upDone := make(chan error, 1)
			go func() {
				up := chproto.NewCodec(p.upstreamProxy, chproto.DirFromClient)
				up.SetRevision(deferredTestRev)
				up.SetCompression(proto.CompressionDisabled)
				upDone <- func() error {
					if _, err := up.ReadPacket(uint64(chproto.ClientQueryCode)); err != nil {
						return err
					}
					if _, err := up.ReadPacket(); err != nil { // external-tables marker
						return err
					}
					if _, err := p.upstreamProxy.Write(encodeServerSampleDataPacket(t, deferredTestRev)); err != nil {
						return err
					}
					if err := readPayloadAndTerminator(up, payload); err != nil {
						return err
					}
					select { // as a real server, answer only a finished input
					case <-p.hooks.inputDone:
					case <-time.After(10 * time.Second):
						return errors.New("relay never completed the input")
					}
					_, err := p.upstreamProxy.Write([]byte{byte(chproto.ServerEndOfStreamCode)})
					return err
				}()
			}()
			p.run(t)
			if err := <-upDone; err != nil {
				t.Fatalf("upstream: %v", err)
			}
			p.requireCalls(t, "input", "success "+signedStatementID, "complete")
			// The guard keeps only a statement ID, and only until the terminal.
			var record *string = p.relay.signedQueryWriteID.Load()
			if record != nil {
				t.Fatalf("write-boundary record %q survived the completed query", *record)
			}
			wp := p.signed.Load()
			if wp == nil {
				t.Fatal("the strict hook never saw the signed query")
			}
			for i := 0; i < 5 && wp.Value() != nil; i++ {
				runtime.GC()
			}
			if wp.Value() != nil {
				t.Fatal("the completed signed INSERT's QueryContext is still reachable from the relay")
			}
			runtime.KeepAlive(p.relay)
		})
	}
}
