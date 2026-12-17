package sistatement_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"weak"

	"github.com/ClickHouse/ch-go/proto"

	"github.com/housegate/housegate/pkg/auth"
	"github.com/housegate/housegate/pkg/chproto"
	"github.com/housegate/housegate/pkg/chsession"
	"github.com/housegate/housegate/pkg/lthash"
	"github.com/housegate/housegate/pkg/network"
	"github.com/housegate/housegate/pkg/plugin"
	"github.com/housegate/housegate/pkg/plugins/sistatement"
	"github.com/housegate/housegate/pkg/proxy"
	"github.com/housegate/housegate/pkg/replay/nativepayload"
	"github.com/housegate/housegate/pkg/replay/payloadexec"
	"github.com/housegate/housegate/pkg/siauth"
	"github.com/housegate/housegate/pkg/sinetwork"
)

// Spec 2026-10-09 §6.5: a client_seq reserved by the real sistatement plugin
// in OnQueryInputCompleteStrict is released when Relay terminates the signed
// INSERT before WriteQuery begins, and stays burned once the write started.
// These tests drive the real plugin through a real proxy.Relay, from the
// client's hello on, on both signed lanes. The relay's half alone is tested in
// pkg/proxy/relay_presend_seq_test.go, including the lost active-query race,
// which needs the relay's internals.

const (
	presendKey       = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	presendNetworkID = "testnet-v2"
	presendDeferred  = "INSERT INTO shop.orders FORMAT Native"
	presendInline    = "INSERT INTO shop.orders (id, region, amount) VALUES (1, 'eu', 1.5)"

	// presendRev is below the addendum, so the hello is one packet each way.
	presendRev = 54453
)

func presendSchema() payloadexec.TableSchema {
	return payloadexec.TableSchema{
		TableID:     "shop.orders",
		PartitionBy: "region",
		Columns: []lthash.Column{
			{Name: "id", Type: "UInt64"},
			{Name: "region", Type: "String"},
			{Name: "amount", Type: "Float64"},
		},
	}
}

// presendBlock is the row of presendInline in native columns.
func presendBlock() []proto.InputColumn {
	id, region, amount := &proto.ColUInt64{}, &proto.ColStr{}, &proto.ColFloat64{}
	id.Append(1)
	region.Append("eu")
	amount.Append(1.5)
	return []proto.InputColumn{{Name: "id", Data: id}, {Name: "region", Data: region}, {Name: "amount", Data: amount}}
}

type presendSeqMetrics struct {
	mu       sync.Mutex
	recycled int
	burned   map[string]int
}

func (*presendSeqMetrics) InlineValuesSynthesized()      {}
func (*presendSeqMetrics) InlineValuesEvaluationFailed() {}
func (*presendSeqMetrics) InlineValuesClosureRefused()   {}
func (m *presendSeqMetrics) SeqRecycled()                { m.mu.Lock(); m.recycled++; m.mu.Unlock() }
func (m *presendSeqMetrics) SeqBurned(reason string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.burned == nil {
		m.burned = map[string]int{}
	}
	m.burned[reason]++
}

func (m *presendSeqMetrics) snapshot() (int, map[string]int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.recycled, maps.Clone(m.burned)
}

type presendEvaluator struct{}

func (presendEvaluator) Evaluate(context.Context, sistatement.ValuesEvaluation) ([][]proto.InputColumn, error) {
	return [][]proto.InputColumn{presendBlock()}, nil
}

// materializedMarker stands in for the agent's materialize plugin, which the
// inline lane requires to have run.
type materializedMarker struct{}

func (materializedMarker) OnQuery(_ context.Context, qctx *plugin.QueryContext) error {
	qctx.Values[plugin.ValuesKeyMaterialized] = plugin.MaterializeOutcomeNoop
	return nil
}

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

// presendUpstreamConn is the relay's end of the upstream connection; its
// writes fail once fail is set.
type presendUpstreamConn struct {
	net.Conn
	fail atomic.Bool
}

func (c *presendUpstreamConn) Write(p []byte) (int, error) {
	if c.fail.Load() {
		return 0, errors.New("injected upstream write failure")
	}
	return c.Conn.Write(p)
}

type presendSite int

const (
	siteStrictHookClose presendSite = iota
	siteStrictHookKeep
	siteNoUpstream
	siteWriteQueryFailed
	siteNone // the strict hook succeeds; the outcome is decided upstream
)

// seqOutcome is what the plugin counted when the query's hooks had run.
type seqOutcome struct {
	recycled int
	burned   map[string]int
}

// presendSiteHook runs after sistatement's strict hook, i.e. after the seq was
// reserved and the statement signed, and induces one termination site. It also
// runs after sistatement's OnQueryComplete and reports the outcome there:
// the session's close, which follows on most sites, would burn a reservation
// that the query's own hooks left unsettled.
type presendSiteHook struct {
	site     presendSite
	metrics  *presendSeqMetrics
	signed   atomic.Pointer[weak.Pointer[plugin.QueryContext]] // never a strong reference
	input    chan struct{}                                     // OnQueryInputComplete fired
	outcome  chan seqOutcome                                   // OnQueryComplete fired
	sess     *presendSession
	upstream *presendUpstreamConn
}

func (h *presendSiteHook) OnQueryInputCompleteStrict(_ context.Context, qctx *plugin.QueryContext) error {
	if qctx.DeferredInsert == nil && qctx.SynthesizedInsert == nil {
		return nil
	}
	wp := weak.Make(qctx)
	h.signed.Store(&wp)
	switch h.site {
	case siteStrictHookClose:
		return errors.New("agent-sign: key unavailable")
	case siteStrictHookKeep:
		return &chproto.ClientError{Code: 252, Message: "retry later", KeepSession: true}
	case siteNoUpstream:
		h.sess.drop.Store(true)
	case siteWriteQueryFailed:
		h.upstream.fail.Store(true)
	}
	return nil
}

// OnQueryInputComplete lets an upstream script answer EndOfStream only after
// Relay finished writing the input, as a real server does.
func (h *presendSiteHook) OnQueryInputComplete(context.Context, *plugin.QueryContext) {
	h.input <- struct{}{}
}

func (h *presendSiteHook) OnQueryComplete(context.Context, chsession.Session) {
	recycled, burned := h.metrics.snapshot()
	h.outcome <- seqOutcome{recycled, burned}
}

type presendFixture struct {
	seq      *sistatement.SeqCounter
	site     *presendSiteHook
	relay    *proxy.Relay
	client   *chproto.Codec
	conn     net.Conn // the client end
	upstream net.Conn // the peer end of the upstream connection
	run      chan error
	laneDir  string // non-empty: the plugin reserves on a client lane here
}

func newPresendFixture(t *testing.T, site presendSite, inline bool) *presendFixture {
	t.Helper()
	return newPresendFixtureWith(t, site, inline, false)
}

// newPresendFixtureWith builds the fixture and completes the client's hello;
// laned makes the network report client lanes enabled, so every statement
// reserves on a client lane.
func newPresendFixtureWith(t *testing.T, site presendSite, inline, laned bool) *presendFixture {
	t.Helper()
	ns := network.NewInMemoryNetworkState()
	schema := presendSchema()
	js, err := json.Marshal(schema)
	if err != nil {
		t.Fatal(err)
	}
	ns.TableSchemas["shop/orders@1"] = network.TableSchemaInfo{
		DatabaseId: "shop", TableId: "orders", Version: 1,
		SchemaHash: payloadexec.TableSchemaHash(presendNetworkID, schema), SchemaJson: string(js),
	}
	signer, err := auth.NewRelaySigner(presendKey)
	if err != nil {
		t.Fatal(err)
	}
	seq, err := sistatement.OpenSeqCounter(t.TempDir(), signer.Address())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = seq.Close() })
	metrics := &presendSeqMetrics{}
	opts := sistatement.Options{Signer: siauth.NewSigner(signer), Schemas: &sinetwork.InMemorySchemas{InMemoryNetworkState: ns}, NetworkID: presendNetworkID, Seq: seq, MaxPayloadBytes: 1 << 20, Observer: metrics}
	var laneDir string
	if laned {
		laneDir = t.TempDir()
		opts.Lanes = sistatement.LaneModeAuto
		opts.ClientLanesEnabled = func() bool { return true }
		opts.LaneDir = func(string) (string, error) { return laneDir, nil }
	}
	if inline {
		opts.Evaluator = presendEvaluator{}
		opts.InlineValues = sistatement.InlineValuesOptions{Enabled: true, EvaluationTimeout: 5 * time.Second, MaxRows: 1000}
	}
	si, err := sistatement.New(opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = si.Close() })

	clientEnd, proxyClient := net.Pipe()
	upstreamEnd, proxyUpstream := net.Pipe()
	siteHook := &presendSiteHook{
		site: site, metrics: metrics, input: make(chan struct{}, 1), outcome: make(chan seqOutcome, 1),
		sess:     &presendSession{Session: chsession.New(1, proxyClient)},
		upstream: &presendUpstreamConn{Conn: proxyUpstream},
	}
	chain := &plugin.PluginChain{
		QueryPlugins:                    []plugin.QueryPlugin{materializedMarker{}, si},
		StrictDataPlugins:               []plugin.StrictDataPlugin{si},
		ExceptionPlugins:                []plugin.ExceptionPlugin{si},
		QueryInputCompleteStrictPlugins: []plugin.QueryInputCompleteStrictPlugin{si, siteHook},
		QueryInputCompletePlugins:       []plugin.QueryInputCompletePlugin{siteHook},
		QueryAbortPlugins:               []plugin.QueryAbortPlugin{si},
		QuerySuccessPlugins:             []plugin.QuerySuccessPlugin{si},
		QueryCompletePlugins:            []plugin.QueryCompletePlugin{si, siteHook},
		ClosePlugins:                    []plugin.ClosePlugin{si},
	}
	f := &presendFixture{seq: seq, site: siteHook, client: chproto.NewCodec(clientEnd, chproto.DirToUpstream), conn: clientEnd, upstream: upstreamEnd, run: make(chan error, 1), laneDir: laneDir}
	f.relay = proxy.NewRelay(siteHook.sess, chain, nil, func(context.Context, chsession.Session) (*chproto.Codec, error) {
		return chproto.NewCodec(siteHook.upstream, chproto.DirToUpstream), nil
	})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(func() {
		cancel()
		_ = clientEnd.Close()
		_ = upstreamEnd.Close()
	})
	deadline := time.Now().Add(20 * time.Second)
	_ = clientEnd.SetDeadline(deadline)
	_ = upstreamEnd.SetDeadline(deadline)
	go func() { f.run <- f.relay.Run(ctx) }()
	f.hello(t)
	return f
}

// hello completes the handshake between the client, the relay and an upstream
// that speaks presendRev.
func (f *presendFixture) hello(t *testing.T) {
	t.Helper()
	answered := make(chan error, 1)
	go func() {
		answered <- func() error {
			if _, err := chproto.NewCodec(f.upstream, chproto.DirFromClient).ReadPacket(uint64(chproto.ClientHelloCode)); err != nil {
				return err
			}
			var b proto.Buffer
			(&proto.ServerHello{Name: "upstream", Major: 24, Minor: 1, Revision: presendRev, Timezone: "UTC", DisplayName: "upstream"}).EncodeAware(&b, presendRev)
			_, err := f.upstream.Write(b.Buf)
			return err
		}()
	}()
	if err := f.client.WriteClientHello(&chproto.ClientHello{Name: "client", Major: 24, Minor: 1, ProtocolVersion: presendRev, Database: "shop", User: "writer"}); err != nil {
		t.Fatalf("write hello: %v", err)
	}
	f.client.SetServerHelloRevisionHint(presendRev)
	if pkt, err := f.client.ReadPacket(uint64(chproto.ServerHelloCode)); err != nil || pkt.Type != uint64(chproto.ServerHelloCode) {
		t.Fatalf("hello answered %+v (%v), want a ServerHello", pkt, err)
	}
	if err := <-answered; err != nil {
		t.Fatalf("upstream hello: %v", err)
	}
	f.client.SetRevision(presendRev)
	f.client.SetCompression(proto.CompressionDisabled)
}

// presendPayload is the client Data packet a deferred INSERT streams, and the
// one the synthesized lane must encode from the evaluated row.
func presendPayload(t *testing.T) []byte {
	t.Helper()
	raw, err := nativepayload.EncodeClientDataPacket(presendRev, presendBlock())
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

// insert sends the INSERT, checks that it made exactly one reservation and
// returns the outcome of that reservation. The relay has stopped by then.
func (f *presendFixture) insert(t *testing.T, inline bool) seqOutcome {
	t.Helper()
	go func() { // the client reads whatever the relay answers
		for {
			if _, err := f.client.ReadPacket(); err != nil {
				return
			}
		}
	}()
	sql := presendDeferred
	if inline {
		sql = presendInline
	}
	query := &chproto.Query{
		ID: "client-id", Body: sql, Stage: proto.StageComplete, Compression: proto.CompressionDisabled,
		Info: proto.ClientInfo{ProtocolVersion: presendRev, Major: 24, Minor: 1, Interface: proto.InterfaceTCP, Query: proto.ClientQueryInitial},
	}
	steps := []func() error{func() error { return f.client.WriteQuery(query) }, f.client.WriteEmptyDataBlock}
	if !inline {
		payload := presendPayload(t)
		steps = append(steps, func() error { return f.client.WriteRawPacket(payload) }, f.client.WriteEmptyDataBlock)
	}
	for i, step := range steps {
		if err := step(); err != nil {
			t.Fatalf("client packet %d: %v", i, err)
		}
	}
	var outcome seqOutcome
	select {
	case outcome = <-f.site.outcome:
	case <-time.After(10 * time.Second):
		t.Fatalf("the INSERT never completed (client_seq high watermark %d)", f.seq.Last())
	}
	_ = f.conn.Close()
	_ = f.upstream.Close()
	select {
	case <-f.run:
	case <-time.After(10 * time.Second):
		t.Fatal("the relay did not end after both connections closed")
	}
	if f.laneDir != "" {
		if lane := f.onlyLane(t); f.seq.Last() != 0 || lane.Next != 2 {
			t.Fatalf("legacy high watermark = %d, lane %s next = %d; want exactly one reservation, on the client lane", f.seq.Last(), lane.Lane, lane.Next)
		}
	} else if f.seq.Last() != 1 {
		t.Fatalf("client_seq high watermark = %d, want exactly one reservation", f.seq.Last())
	}
	return outcome
}

// serveInsert plays the upstream after the hello: it reads the signed Query and
// the external-tables marker and then runs rest.
func (f *presendFixture) serveInsert(rest func(up *chproto.Codec) error) <-chan error {
	done := make(chan error, 1)
	go func() {
		up := chproto.NewCodec(f.upstream, chproto.DirFromClient)
		up.SetRevision(presendRev)
		up.SetCompression(proto.CompressionDisabled)
		done <- func() error {
			pkt, err := up.ReadPacket(uint64(chproto.ClientQueryCode))
			if err != nil {
				return err
			}
			if q, ok := pkt.Decoded.(*chproto.Query); !ok || !strings.Contains(q.ID, ":1:") {
				return errors.New("upstream did not receive the signed statement")
			}
			if err := readEmptyBlock(up); err != nil {
				return fmt.Errorf("external-tables marker: %w", err)
			}
			return rest(up)
		}()
	}()
	return done
}

func readEmptyBlock(up *chproto.Codec) error {
	pkt, err := up.ReadPacket()
	if err != nil {
		return err
	}
	if empty, err := chproto.ClientDataPacketIsEmpty(pkt.Raw, proto.CompressionDisabled); err != nil || !empty {
		return fmt.Errorf("packet %x is not an empty block (%v)", pkt.Raw, err)
	}
	return nil
}

// presendLaneFile is the on-disk state of a client lane.
type presendLaneFile struct {
	Lane      string   `json:"lane"`
	Next      uint64   `json:"next"`
	Free      []uint64 `json:"free"`
	Abandoned bool     `json:"abandoned"`
}

// onlyLane reads the single client lane the laned fixture's plugin acquired.
func (f *presendFixture) onlyLane(t *testing.T) presendLaneFile {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join(f.laneDir, "lanes", "*.json"))
	if err != nil || len(paths) != 1 {
		t.Fatalf("lane files = %v (%v), want exactly one", paths, err)
	}
	raw, err := os.ReadFile(paths[0])
	if err != nil {
		t.Fatal(err)
	}
	var lane presendLaneFile
	if err := json.Unmarshal(raw, &lane); err != nil {
		t.Fatal(err)
	}
	return lane
}

var signedLanes = []struct {
	name   string
	inline bool
}{{"deferred", false}, {"synthesized", true}}

var preSendSites = map[string]presendSite{
	"later strict hook refuses (close)": siteStrictHookClose,
	"later strict hook refuses (keep)":  siteStrictHookKeep,
	"no upstream after strict hook":     siteNoUpstream,
}

func TestRelay_SignedInsertPreSendTerminationReleasesClientSeq(t *testing.T) {
	for _, lane := range signedLanes {
		for name, site := range preSendSites {
			t.Run(lane.name+"/"+name, func(t *testing.T) {
				f := newPresendFixture(t, site, lane.inline)
				if got := f.insert(t, lane.inline); got.recycled != 1 || len(got.burned) != 0 {
					t.Fatalf("outcome = %+v; want the pre-send seq released", got)
				}
				if got, err := f.seq.Reserve(); err != nil || got != 1 {
					t.Fatalf("next Reserve = %d (err %v), want the released seq 1", got, err)
				}
			})
		}
	}
}

func TestRelay_SignedInsertFailedQueryWriteBurnsClientSeq(t *testing.T) {
	for _, lane := range signedLanes {
		t.Run(lane.name, func(t *testing.T) {
			f := newPresendFixture(t, siteWriteQueryFailed, lane.inline)
			if got := f.insert(t, lane.inline); got.recycled != 0 || got.burned["unknown_outcome"] != 1 {
				t.Fatalf("outcome = %+v; want the seq burned once WriteQuery began", got)
			}
			if got, err := f.seq.Reserve(); err != nil || got != 2 {
				t.Fatalf("next Reserve = %d (err %v), want a fresh seq 2", got, err)
			}
		})
	}
}

// Spec 2026-10-09 §6.5: once WriteQuery succeeded, an abort before the
// terminal (here the upstream refusing the INSERT where the lane expects the
// sample block, without the unspent marker) carries no unsent proof, so the
// seq stays burned.
func TestRelay_SignedInsertAbortAfterQueryWriteBurnsClientSeq(t *testing.T) {
	for _, lane := range signedLanes {
		t.Run(lane.name, func(t *testing.T) {
			f := newPresendFixture(t, siteNone, lane.inline)
			upDone := f.serveInsert(func(up *chproto.Codec) error {
				return up.WriteException(&chproto.Exception{Code: 60, Name: "DB::Exception", Message: "Table shop.orders does not exist"})
			})
			got := f.insert(t, lane.inline)
			if err := <-upDone; err != nil {
				t.Fatalf("upstream: %v", err)
			}
			if got.recycled != 0 || got.burned["unknown_outcome"] != 1 {
				t.Fatalf("outcome = %+v; want the seq burned after the Query was sent", got)
			}
			if got, err := f.seq.Reserve(); err != nil || got != 2 {
				t.Fatalf("next Reserve = %d (err %v), want a fresh seq 2", got, err)
			}
		})
	}
}

// A signed INSERT the upstream accepts spends its seq: the success hook settles
// the reservation, which is then neither recycled nor burned. On the
// synthesized lane the payload the upstream receives is the output of the
// encoder the plugin installed, spliced by the relay as one packet between the
// sample block and the terminator. Neither the plugin nor the relay keeps the
// QueryContext, which owns that payload, reachable afterwards.
func TestRelay_SignedInsertSuccessSpendsClientSeqAndReleasesTheQueryContext(t *testing.T) {
	for _, lane := range signedLanes {
		t.Run(lane.name, func(t *testing.T) {
			f := newPresendFixture(t, siteNone, lane.inline)
			want := presendPayload(t)
			upDone := f.serveInsert(func(up *chproto.Codec) error {
				if err := up.WriteSampleBlock([]chproto.SampleColumn{{Name: "id", Type: "UInt64"}, {Name: "region", Type: "String"}, {Name: "amount", Type: "Float64"}}); err != nil {
					return err
				}
				payload, err := up.ReadPacket()
				if err != nil {
					return err
				}
				if !bytes.Equal(payload.Raw, want) {
					return fmt.Errorf("payload = %x, want %x", payload.Raw, want)
				}
				if err := readEmptyBlock(up); err != nil {
					return fmt.Errorf("terminator: %w", err)
				}
				select {
				case <-f.site.input:
				case <-time.After(10 * time.Second):
					return errors.New("relay never completed the input")
				}
				return up.WriteRawPacket([]byte{byte(chproto.ServerEndOfStreamCode)})
			})
			got := f.insert(t, lane.inline)
			if err := <-upDone; err != nil {
				t.Fatalf("upstream: %v", err)
			}
			if got.recycled != 0 || len(got.burned) != 0 {
				t.Fatalf("outcome = %+v; want a sequenced (spent) seq", got)
			}
			if got, err := f.seq.Reserve(); err != nil || got != 2 {
				t.Fatalf("next Reserve = %d (err %v), want a fresh seq 2", got, err)
			}
			wp := f.site.signed.Load()
			if wp == nil {
				t.Fatal("the strict hook never saw the signed query")
			}
			for i := 0; i < 5 && wp.Value() != nil; i++ {
				runtime.GC()
			}
			if wp.Value() != nil {
				t.Fatal("the completed signed INSERT's QueryContext is still reachable")
			}
			runtime.KeepAlive(f)
		})
	}
}
