package proxy

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"

	"github.com/ClickHouse/ch-go/proto"

	"github.com/housegate/housegate/pkg/chproto"
	"github.com/housegate/housegate/pkg/chsession"
	"github.com/housegate/housegate/pkg/plugin"
)

// The relay runs its INSERT lanes, its query values and its refusals for
// plugins and hooks it does not know. The fixtures of this file stand in for
// them, so that a relay test states what it relies on and imports no plugin
// that a host may leave out. The external tests of the storage-integrity
// packages drive the real plugins and hooks through the same relay.

// planPlugin is a plugin chain that changes every query with plan and records
// the hooks of its life that Relay fires, in order (the observing OnClientData
// is not one of them). An abort is recorded with what a plugin needs to settle
// what it reserved for the statement: the query ID, " unsent" when it carries
// Relay's proof that the Query never left, and " without session" when the
// session is missing. It keeps no reference to a QueryContext.
type planPlugin struct {
	plugin.NoopHooks
	plan   func(*plugin.QueryContext)
	strict func(*plugin.QueryContext) error // the outcome of OnQueryInputCompleteStrict; nil accepts

	inputDone chan struct{} // receives once OnQueryInputComplete fired
	completed chan struct{} // receives once OnQueryComplete fired

	mu    sync.Mutex
	calls []string
}

func newPlanPlugin(plan func(*plugin.QueryContext)) *planPlugin {
	return &planPlugin{plan: plan, inputDone: make(chan struct{}, 1), completed: make(chan struct{}, 1)}
}

func (p *planPlugin) record(call string) {
	p.mu.Lock()
	p.calls = append(p.calls, call)
	p.mu.Unlock()
}

func (p *planPlugin) recorded() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.calls)
}

func (p *planPlugin) OnQuery(_ context.Context, qctx *plugin.QueryContext) error {
	p.record("query")
	p.plan(qctx)
	return nil
}

func (p *planPlugin) OnClientDataStrict(context.Context, *plugin.QueryContext, []byte) error {
	p.record("data")
	return nil
}

func (p *planPlugin) OnQueryInputCompleteStrict(_ context.Context, qctx *plugin.QueryContext) error {
	p.record("strict")
	if p.strict == nil {
		return nil
	}
	return p.strict(qctx)
}

func (p *planPlugin) OnQueryInputComplete(context.Context, *plugin.QueryContext) {
	p.record("input")
	signal(p.inputDone)
}

func (p *planPlugin) OnException(context.Context, chsession.Session, *chproto.Exception) error {
	p.record("exception")
	return nil
}

func (p *planPlugin) OnQueryAbort(_ context.Context, qctx *plugin.QueryContext) {
	call := "abort " + qctx.Query.ID
	if qctx.UpstreamQueryUnsent {
		call += " unsent"
	}
	if qctx.Session == nil {
		call += " without session"
	}
	p.record(call)
}

func (p *planPlugin) OnQuerySuccess(_ context.Context, _ chsession.Session, queryID string) {
	p.record("success " + queryID)
}

func (p *planPlugin) OnQueryComplete(context.Context, chsession.Session) {
	p.record("complete")
	signal(p.completed)
}

func signal(c chan struct{}) {
	select {
	case c <- struct{}{}:
	default:
	}
}

// installDeferredInsert puts a query on the deferred-INSERT lane, for the
// column encodeNonEmptyClientDataPacket sends.
func installDeferredInsert(qctx *plugin.QueryContext) {
	qctx.DeferredInsert = &plugin.DeferredInsertPlan{
		SampleColumns:   []chproto.SampleColumn{{Name: "v", Type: "UInt64"}},
		MaxPayloadBytes: 1 << 20,
	}
}

// installSynthesizedInsert puts a query on the synthesized-INSERT lane, with
// synthesizedBlock as its rows.
func installSynthesizedInsert(qctx *plugin.QueryContext) {
	qctx.SynthesizedInsert = &plugin.SynthesizedInsertPlan{
		Blocks:        [][]proto.InputColumn{synthesizedBlock()},
		SampleColumns: []chproto.SampleColumn{{Name: "v", Type: "UInt64"}},
		Rows:          3,
		Encode:        stubEncoder,
	}
}

// stubEncoder is a chproto.ClientDataEncoder that frames cols as ch-go does
// for revision and admits every column type.
// TestStubEncoderFramesLikeTheRealEncoder pins its bytes.
func stubEncoder(revision int, cols []proto.InputColumn) ([]byte, error) {
	if len(cols) == 0 {
		return nil, errors.New("stub encoder: no columns")
	}
	var buf proto.Buffer
	buf.PutUVarInt(uint64(proto.ClientCodeData))
	buf.PutString("")
	block := proto.Block{Info: proto.BlockInfo{BucketNum: -1}, Columns: len(cols), Rows: cols[0].Data.Rows()}
	if err := block.EncodeBlock(&buf, revision, cols); err != nil {
		return nil, fmt.Errorf("stub encoder: %w", err)
	}
	return buf.Buf, nil
}

// The expected bytes are those TestEncodeClientDataPacket_HeaderBytesPerRevisionTier
// pins for the encoder the agent of the storage-integrity module installs (its
// replay/nativepayload package), so a relay
// test that splices a stub packet splices what that encoder would have produced.
// The two revisions are the ones the lane tests use; they lie on either side of
// the per-column custom-serialization flag (54454).
func TestStubEncoderFramesLikeTheRealEncoder(t *testing.T) {
	for rev, want := range map[int]string{
		deferredTestRev: "0200010002ffffffff00010101760655496e7436340100000000000000",
		54470:           "0200010002ffffffff00010101760655496e743634000100000000000000",
	} {
		raw, err := stubEncoder(rev, []proto.InputColumn{{Name: "v", Data: &proto.ColUInt64{1}}})
		if err != nil {
			t.Fatal(err)
		}
		if got := hex.EncodeToString(raw); got != want {
			t.Errorf("revision %d: packet bytes\n got %s\nwant %s", rev, got, want)
		}
	}
}

// withRefusalHooks gives r the two refusal hooks a host may set on a Server.
// Both decide on what the test sends and on nothing else, and both are ready to
// say yes, so a test that expects a closed session or an unmarked refusal does
// not pass because nothing is wired: keepsSession accepts exactly the
// Exceptions of sessionPreservingRefusals, and the marking hook marks the
// refusal of every query that carries signedSettings.
func withRefusalHooks(r *Relay) *Relay {
	r.keepsSessionHook = func(exc *chproto.Exception) bool {
		code, ok := sessionPreservingRefusals[exc.Message]
		return ok && int32(exc.Code) == code
	}
	r.markRefusalHook = func(q *chproto.Query, err error) error {
		for _, setting := range q.Settings {
			if setting.Key == signedSettings()[0].Key {
				return chproto.MarkSeqUnspent(err)
			}
		}
		return err
	}
	return r
}

// sessionPreservingRefusals lists, by message, the code of every upstream
// Exception the hook of withRefusalHooks keeps the session for.
var sessionPreservingRefusals = map[string]int32{
	backpressureRefusal:          chproto.CodeTooManyParts,
	copiesBackpressureRefusal:    chproto.CodeTooManyParts,
	tableActivatingRefusal:       chproto.CodeTableIsBeingRestarted,
	sourceUnavailableRefusal:     chproto.CodeTableIsBeingRestarted,
	verifiersUnavailableRefusal:  chproto.CodeTableIsBeingRestarted,
	noLongerAcceptsWritesRefusal: chproto.CodeQueryIsProhibited,
	indexerQuarantinedRefusal:    chproto.CodeQueryIsProhibited,
}
