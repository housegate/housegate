package storageintegrity_test

import (
	"context"
	"errors"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/ClickHouse/ch-go/proto"

	"github.com/housegate/housegate/pkg/auth"
	"github.com/housegate/housegate/pkg/chproto"
	"github.com/housegate/housegate/pkg/chsession"
	"github.com/housegate/housegate/pkg/plugin"
	"github.com/housegate/housegate/pkg/proxy"
	"github.com/housegate/housegate/pkg/replay/nativepayload"
	"github.com/housegate/housegate/pkg/storageintegrity"
)

// These tests put KeepsSessionOnIngressRefusal and MarkUnspentIfSigned on a
// proxy.Server, as a storage-integrity build does, and read their effect off
// the client's end of the wire. The relay tests of pkg/proxy run with hooks of
// their own and prove nothing about this pair.

// refusalRev is below the addendum, so the hello is one packet each way.
const refusalRev = 54453

const (
	refusedInOnQuery     = "storage_integrity: refused in OnQuery"
	refusedInStrictInput = "storage_integrity: refused at the strict input-complete hook"
)

// refusalChain puts every INSERT on the deferred lane. It refuses a query that
// starts with "REFUSE" in OnQuery, and every INSERT at the strict
// input-complete hook when refuseStrict is set. With limitData an INSERT takes
// the ordinary lane and may send one byte of Data.
type refusalChain struct {
	plugin.NoopHooks
	refuseStrict bool
	limitData    bool
}

func (h refusalChain) ClientDataReadLimit(qctx *plugin.QueryContext) (uint64, bool) {
	return 1, h.limitData && qctx != nil
}

func (h refusalChain) OnQuery(_ context.Context, qctx *plugin.QueryContext) error {
	switch {
	case strings.HasPrefix(qctx.Query.Body, "REFUSE"):
		return errors.New(refusedInOnQuery)
	case strings.HasPrefix(qctx.Query.Body, "INSERT") && !h.limitData:
		qctx.DeferredInsert = &plugin.DeferredInsertPlan{SampleColumns: []chproto.SampleColumn{{Name: "v", Type: "UInt64"}}, MaxPayloadBytes: 1 << 20}
	}
	return nil
}

func (h refusalChain) OnQueryInputCompleteStrict(context.Context, *plugin.QueryContext) error {
	if h.refuseStrict {
		return errors.New(refusedInStrictInput)
	}
	return nil
}

// startRefusalServer serves one client connection through a server that carries
// the real pair of hooks. Its upstream answers a complete INSERT with refusal
// and every other query with EndOfStream. It returns the client after its hello.
func startRefusalServer(t *testing.T, chain refusalChain, refusal *chproto.Exception) *chproto.Codec {
	t.Helper()
	upstreamEnd, proxyUpstream := net.Pipe()
	go serveRefusal(upstreamEnd, refusal)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := proxy.NewServerWithObserver(chain, func(context.Context, chsession.Session) (*chproto.Codec, error) {
		return chproto.NewCodec(proxyUpstream, chproto.DirToUpstream), nil
	}, nil)
	srv.KeepsSessionOnException = storageintegrity.KeepsSessionOnIngressRefusal
	srv.MarkPreInputRefusal = storageintegrity.MarkUnspentIfSigned
	ctx, cancel := context.WithCancel(context.Background())
	served := make(chan struct{})
	go func() { _ = srv.Serve(ctx, ln); close(served) }()
	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cancel()
		_ = conn.Close()
		_ = upstreamEnd.Close()
		<-served
	})
	_ = conn.SetDeadline(time.Now().Add(20 * time.Second))
	client := chproto.NewCodec(conn, chproto.DirToUpstream)
	if err := client.WriteClientHello(&chproto.ClientHello{Name: "client", Major: 24, Minor: 1, ProtocolVersion: refusalRev, Database: "db1", User: "default"}); err != nil {
		t.Fatal(err)
	}
	client.SetServerHelloRevisionHint(refusalRev)
	if pkt, err := client.ReadPacket(uint64(chproto.ServerHelloCode)); err != nil || pkt.Type != uint64(chproto.ServerHelloCode) {
		t.Fatalf("hello answered %+v (%v), want a ServerHello", pkt, err)
	}
	client.SetRevision(refusalRev)
	client.SetCompression(proto.CompressionDisabled)
	return client
}

// serveRefusal plays the upstream until the first error.
func serveRefusal(conn net.Conn, refusal *chproto.Exception) {
	up := chproto.NewCodec(conn, chproto.DirFromClient)
	if _, err := up.ReadPacket(uint64(chproto.ClientHelloCode)); err != nil {
		return
	}
	var b proto.Buffer
	(&proto.ServerHello{Name: "upstream", Major: 24, Minor: 1, Revision: refusalRev, Timezone: "UTC", DisplayName: "upstream"}).EncodeAware(&b, refusalRev)
	if _, err := conn.Write(b.Buf); err != nil {
		return
	}
	up.SetRevision(refusalRev)
	up.SetCompression(proto.CompressionDisabled)
	for {
		pkt, err := up.ReadPacket(uint64(chproto.ClientQueryCode))
		if err != nil || pkt.Type != uint64(chproto.ClientQueryCode) {
			return
		}
		if _, err := up.ReadPacket(); err != nil { // external-tables marker
			return
		}
		if !strings.HasPrefix(pkt.Decoded.(*chproto.Query).Body, "INSERT") {
			err = up.WriteRawPacket([]byte{byte(chproto.ServerEndOfStreamCode)})
		} else if err = up.WriteSampleBlock([]chproto.SampleColumn{{Name: "v", Type: "UInt64"}}); err == nil {
			for range 2 { // payload and terminator
				if _, err := up.ReadPacket(); err != nil {
					return
				}
			}
			err = up.WriteException(refusal)
		}
		if err != nil {
			return
		}
	}
}

// writeRefusalQuery writes the Query packet alone.
func writeRefusalQuery(client *chproto.Codec, sql string, settings ...chproto.Setting) error {
	return client.WriteQuery(&chproto.Query{
		ID: "q", Body: sql, Settings: settings, Stage: proto.StageComplete, Compression: proto.CompressionDisabled,
		Info: proto.ClientInfo{ProtocolVersion: refusalRev, Major: 24, Minor: 1, Interface: proto.InterfaceTCP, Query: proto.ClientQueryInitial},
	})
}

// sendRefusalQuery writes one query and the packets that complete its input.
func sendRefusalQuery(client *chproto.Codec, sql string, settings ...chproto.Setting) error {
	if err := writeRefusalQuery(client, sql, settings...); err != nil {
		return err
	}
	if err := client.WriteEmptyDataBlock(); err != nil || !strings.HasPrefix(sql, "INSERT") {
		return err
	}
	payload, err := nativepayload.EncodeClientDataPacket(refusalRev, []proto.InputColumn{{Name: "v", Data: &proto.ColUInt64{1, 2, 3}}})
	if err != nil {
		return err
	}
	if err := client.WriteRawPacket(payload); err != nil {
		return err
	}
	return client.WriteEmptyDataBlock()
}

// readRefusalAnswer reads up to the next terminal packet and returns its
// Exception, if it is one.
func readRefusalAnswer(client *chproto.Codec) (*chproto.Exception, error) {
	for {
		pkt, err := client.ReadPacket(uint64(chproto.ServerExceptionCode))
		if err != nil {
			return nil, err
		}
		switch pkt.Type {
		case uint64(chproto.ServerEndOfStreamCode):
			return nil, nil
		case uint64(chproto.ServerExceptionCode):
			return pkt.Decoded.(*chproto.Exception), nil
		}
	}
}

func mustRefusal(t *testing.T, client *chproto.Codec, sql string, settings ...chproto.Setting) *chproto.Exception {
	t.Helper()
	if err := sendRefusalQuery(client, sql, settings...); err != nil {
		t.Fatal(err)
	}
	exc, err := readRefusalAnswer(client)
	if err != nil || exc == nil {
		t.Fatalf("answer = %v, %v; want an Exception", exc, err)
	}
	return exc
}

// An agent's session outlives the refusals with which a server-mode Housegate
// ends an INSERT it consumed completely, and no other late Exception. The
// messages are spelled out as they cross the wire, so that a change of the text
// builders and their matchers together does not pass.
func TestKeepsSessionOnIngressRefusal_ThroughRelay(t *testing.T) {
	for _, tc := range []struct {
		name    string
		code    int32
		message string
		keeps   bool
	}{
		{"back-pressure", 252, "storage_integrity: back-pressure: unsafe parts over limit", true},
		{"copies back-pressure", 252, "storage_integrity: back-pressure: table db1.t waits for its replica copies to catch up; retry later (retryable)", true},
		{"table activating", 733, "storage_integrity: table db1.t is being activated; retry shortly (retryable)", true},
		{"source unavailable", 733, "storage_integrity: the source of table db1.t is not active yet; retry shortly (retryable)", true},
		{"verifiers unavailable", 733, "storage_integrity: the verifiers of table db1.t are not available yet; retry shortly (retryable)", true},
		{"no longer accepts writes", 392, "storage_integrity: table db1.t no longer accepts writes", true},
		{"indexer quarantined", 392, "storage_integrity: the indexer that owns table db1.t is quarantined; writes to it are refused until the indexer is released (not retryable)", true},
		{"write budget", 201, "storage_integrity: the network write budget is exhausted (bytes); retry in 5s (retryable)", true},
		{"marked unspent", 733, "storage_integrity: table db1.t is being activated; retry shortly (retryable) [client_seq unspent]", true},
		{"account quota, refused before the payload", 201, "storage_integrity: account 0xabc exceeded its write quota (bytes); retry in 5s (retryable)", false},
		{"native too many parts", 252, "too many parts", false},
		{"late parse failure", 27, "late payload parse failure", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := startRefusalServer(t, refusalChain{}, &chproto.Exception{Code: proto.Error(tc.code), Name: "DB::Exception", Message: tc.message})
			if exc := mustRefusal(t, client, "INSERT INTO db1.t FORMAT Native"); int32(exc.Code) != tc.code || exc.Message != tc.message {
				t.Fatalf("client got %d %q, want the upstream's refusal unchanged", exc.Code, exc.Message)
			}
			err := sendRefusalQuery(client, "SELECT 1")
			if err == nil {
				var exc *chproto.Exception
				if exc, err = readRefusalAnswer(client); exc != nil {
					t.Fatalf("next query refused: %v", exc)
				}
			}
			if errors.Is(err, os.ErrDeadlineExceeded) {
				t.Fatalf("the session neither ended nor answered: %v", err)
			}
			if kept := err == nil; kept != tc.keeps {
				t.Fatalf("session kept = %v (%v), want %v", kept, err, tc.keeps)
			}
		})
	}
}

// A refusal of a signed statement raised before its strict input-complete hook
// reaches the client marked unspent; one of an unsigned query does not. A
// refusal raised by that hook is unmarked although the query is signed, because
// the relay does not pass it to MarkUnspentIfSigned.
func TestMarkUnspentIfSigned_ThroughRelay(t *testing.T) {
	signed := chproto.Setting{Key: auth.StatementTokenSettingKey, Value: "'tok'", Custom: true}
	for _, tc := range []struct {
		name     string
		sql      string
		settings []chproto.Setting
		want     string
	}{
		{"signed, refused in OnQuery", "REFUSE", []chproto.Setting{signed}, refusedInOnQuery + " [client_seq unspent]"},
		{"unsigned, refused in OnQuery", "REFUSE", nil, refusedInOnQuery},
		{"signed, refused at the strict hook", "INSERT INTO db1.t FORMAT Native", []chproto.Setting{signed}, "query input complete strict hook: " + refusedInStrictInput},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := startRefusalServer(t, refusalChain{refuseStrict: true}, nil)
			if exc := mustRefusal(t, client, tc.sql, tc.settings...); exc.Message != tc.want {
				t.Fatalf("message = %q, want %q", exc.Message, tc.want)
			}
		})
	}
}

// The relay raises some refusals itself, with no plugin involved. The real hook
// marks those of a signed statement too, whatever the error is.
func TestMarkUnspentIfSigned_MarksTheRelaysOwnRefusals(t *testing.T) {
	const insert = "INSERT INTO db1.t FORMAT Native"
	signed := chproto.Setting{Key: auth.StatementTokenSettingKey, Value: "'tok'", Custom: true}
	requireMarked := func(t *testing.T, client *chproto.Codec, want string) {
		t.Helper()
		exc, err := readRefusalAnswer(client)
		if err != nil || exc == nil {
			t.Fatalf("answer = %v, %v; want an Exception", exc, err)
		}
		if !strings.Contains(exc.Message, want) || !strings.HasSuffix(exc.Message, " [client_seq unspent]") {
			t.Fatalf("message = %q, want %q and the unspent marker", exc.Message, want)
		}
	}

	t.Run("payload over the limit", func(t *testing.T) {
		client := startRefusalServer(t, refusalChain{limitData: true}, nil)
		if err := writeRefusalQuery(client, insert, signed); err != nil {
			t.Fatal(err)
		}
		payload, err := nativepayload.EncodeClientDataPacket(refusalRev, []proto.InputColumn{{Name: "v", Data: &proto.ColUInt64{1, 2, 3}}})
		if err != nil {
			t.Fatal(err)
		}
		// The relay may refuse before it read the whole packet.
		go func() { _ = client.WriteRawPacket(payload) }()
		requireMarked(t, client, "exceeds remaining payload limit")
	})
	t.Run("sent before the input of a refused query was complete", func(t *testing.T) {
		client := startRefusalServer(t, refusalChain{}, nil)
		if err := writeRefusalQuery(client, "REFUSE "+insert); err != nil {
			t.Fatal(err)
		}
		if exc, err := readRefusalAnswer(client); err != nil || exc == nil || exc.Message != refusedInOnQuery {
			t.Fatalf("first answer = %v, %v; want the unmarked refusal", exc, err)
		}
		if err := writeRefusalQuery(client, insert, signed); err != nil {
			t.Fatal(err)
		}
		requireMarked(t, client, "before completing rejected input")
	})
}
