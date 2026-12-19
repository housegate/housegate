package sistatement

import (
	"context"
	"encoding/json"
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
	"github.com/housegate/housegate/pkg/network"
	"github.com/housegate/housegate/pkg/plugin"
	"github.com/housegate/housegate/pkg/replay"
	"github.com/housegate/housegate/pkg/replay/payloadexec"
	"github.com/housegate/housegate/pkg/siauth"
	"github.com/housegate/housegate/pkg/sinetwork"
	sicore "github.com/housegate/housegate/pkg/storageintegrity"
)

const (
	testKey       = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	testNetworkID = "testnet-v2"
	testRevision  = 54460
)

type fakeSession struct {
	upstream  *chproto.Codec
	id        int64
	state     *chsession.SessionState
	switched  []*chproto.ClientHello
	switchErr error
}

func (s *fakeSession) ID() int64                                          { return s.id }
func (s *fakeSession) State() *chsession.SessionState                     { return s.state }
func (s *fakeSession) Client() *chproto.Codec                             { return nil }
func (s *fakeSession) Upstream() *chproto.Codec                           { return s.upstream }
func (s *fakeSession) RemoteAddr() net.Addr                               { return nil }
func (s *fakeSession) Close() error                                       { return nil }
func (s *fakeSession) BindUpstream(context.Context, *chproto.Codec) error { return nil }
func (s *fakeSession) RebindUpstream(context.Context, *chproto.Codec, bool) error {
	return nil
}
func (s *fakeSession) RebindToPeer(context.Context, *chproto.Codec, *chproto.ClientHello) error {
	return nil
}
func (s *fakeSession) RebindToLocal(context.Context, *chproto.Codec, *chproto.ClientHello) error {
	return nil
}

func (s *fakeSession) SwitchUpstream(_ context.Context, newUp *chproto.Codec, hello *chproto.ClientHello) error {
	if s.switchErr != nil {
		return s.switchErr
	}
	cloned := *hello
	s.switched = append(s.switched, &cloned)
	// Production negotiates exactly the client leg's revision (Task 10); the
	// fake fixes it to that value.
	newUp.SetRevision(s.state.ClientRevision)
	s.upstream = newUp
	return nil
}

func newSession(id int64, logicalDB string) *fakeSession {
	st := chsession.NewSessionState()
	st.ClientRevision = testRevision
	if logicalDB != "" {
		st.SetLogicalDatabase(logicalDB)
	}
	return &fakeSession{id: id, state: st}
}

func declareSchema(t *testing.T, ns *network.InMemoryNetworkState, schema payloadexec.TableSchema) string {
	t.Helper()
	db, table, ok := strings.Cut(schema.TableID, ".")
	if !ok {
		t.Fatalf("schema table id %q", schema.TableID)
	}
	return declareSchemaAt(t, ns, schema, db, table)
}

func declareSchemaAt(t *testing.T, ns *network.InMemoryNetworkState, schema payloadexec.TableSchema, db, table string) string {
	t.Helper()
	js, err := json.Marshal(schema)
	if err != nil {
		t.Fatal(err)
	}
	hash := payloadexec.TableSchemaHash(testNetworkID, schema)
	ns.TableSchemas[db+"/"+table+"@1"] = network.TableSchemaInfo{DatabaseId: db, TableId: table, Version: 1, SchemaHash: hash, SchemaJson: string(js)}
	return hash
}

func newTestPlugin(t *testing.T, ns *network.InMemoryNetworkState, stateDir string) (*Plugin, *auth.RelaySigner) {
	t.Helper()
	signer, err := auth.NewRelaySigner(testKey)
	if err != nil {
		t.Fatal(err)
	}
	seq, err := OpenSeqCounter(stateDir, signer.Address())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = seq.Close() })
	p, err := New(Options{Signer: siauth.NewSigner(signer), Schemas: &sinetwork.InMemorySchemas{InMemoryNetworkState: ns}, NetworkID: testNetworkID, KeeperShardID: 0, Seq: seq, MaxPayloadBytes: 1 << 20})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return p, signer
}

func insertQctx(sess *fakeSession, sql string) *plugin.QueryContext {
	return &plugin.QueryContext{
		Session:     sess,
		OriginalSQL: sql,
		Query:       &chproto.Query{ID: "client-uuid-1", Body: sql, Compression: proto.CompressionDisabled},
		Values:      map[string]any{},
	}
}

func encodeRows(t *testing.T) []byte {
	t.Helper()
	id := proto.ColUInt64{1, 2}
	region := proto.ColStr{}
	region.Append("eu")
	region.Append("us")
	amount := proto.ColFloat64{1.5, 2.5}
	var buf proto.Buffer
	buf.PutUVarInt(uint64(proto.ClientCodeData))
	buf.PutString("")
	if err := (proto.Block{Rows: 2, Columns: 3}).EncodeBlock(&buf, testRevision, proto.Input{{Name: "id", Data: &id}, {Name: "region", Data: &region}, {Name: "amount", Data: &amount}}); err != nil {
		t.Fatal(err)
	}
	return append([]byte(nil), buf.Buf...)
}

func TestPlugin_HappyPathSignsStatementTokenAfterPayload(t *testing.T) {
	ns := network.NewInMemoryNetworkState()
	schemaHash := declareSchema(t, ns, testSchema())
	p, signer := newTestPlugin(t, ns, t.TempDir())
	sess := newSession(7, "")
	sql := "INSERT INTO shop.orders FORMAT Native"
	qctx := insertQctx(sess, sql)

	if err := p.OnQuery(context.Background(), qctx); err != nil {
		t.Fatalf("OnQuery: %v", err)
	}
	if qctx.DeferredInsert == nil || len(qctx.DeferredInsert.SampleColumns) != 3 || qctx.DeferredInsert.SampleColumns[1] != (chproto.SampleColumn{Name: "region", Type: "String"}) {
		t.Fatalf("DeferredInsert = %#v", qctx.DeferredInsert)
	}
	if qctx.DeferredInsert.MaxPayloadBytes != 1<<20 {
		t.Fatalf("MaxPayloadBytes = %d", qctx.DeferredInsert.MaxPayloadBytes)
	}
	if qctx.Query.ID != "client-uuid-1" {
		t.Fatalf("OnQuery replaced the client query id: %q", qctx.Query.ID)
	}
	payload := encodeRows(t)
	if err := p.OnClientDataStrict(context.Background(), qctx, payload); err != nil {
		t.Fatalf("OnClientDataStrict: %v", err)
	}
	if limit, enforce := p.ClientDataReadLimit(qctx); !enforce || limit != (1<<20)-uint64(len(payload)) {
		t.Fatalf("ClientDataReadLimit = %d/%v", limit, enforce)
	}
	if err := p.OnQueryInputCompleteStrict(context.Background(), qctx); err != nil {
		t.Fatalf("OnQueryInputCompleteStrict: %v", err)
	}
	account, seq, nonce, err := sicore.ParseFlatStatementID(qctx.Query.ID)
	if err != nil || account != signer.Address() || seq != 1 || len(nonce) != 32 {
		t.Fatalf("statement id %q: account=%s seq=%d nonce=%q err=%v", qctx.Query.ID, account, seq, nonce, err)
	}
	var token string
	for _, s := range qctx.Query.Settings {
		if s.Key == auth.StatementTokenSettingKey {
			token = s.Value
			if !s.Custom || !strings.HasPrefix(s.Value, "'") {
				t.Fatalf("statement token setting must be Custom and quoted: %#v", s)
			}
		}
	}
	if token == "" {
		t.Fatal("SQL_x_statement_token missing")
	}
	validator := auth.NewEthValidator([]string{signer.Address()}, time.Minute, true, false, "", nil)
	want := siauth.JWSStatementPayloadV2{
		NetworkID:      testNetworkID,
		KeeperShardID:  0,
		StatementID:    qctx.Query.ID,
		SQLHash:        replay.DigestString(sql),
		SettingsHash:   sicore.EmptySettingsHash,
		SchemaHash:     schemaHash,
		PayloadHash:    replay.DigestBytes(payload),
		PayloadLength:  uint64(len(payload)),
		PayloadFormat:  sicore.PayloadEncodingClickHouseNativeData,
		ClientRevision: testRevision,
		TargetTableID:  "shop.orders",
		RowIDProfileID: payloadexec.RowIDProfileID,
		StatementKind:  sicore.StatementKindCodeInsert,
	}
	if got, err := siauth.NewValidator(validator).ValidateStatementV2(token, want); err != nil || got != signer.Address() {
		t.Fatalf("token does not bind the envelope: got=%s err=%v", got, err)
	}
	// After signing the per-session state is released; the next INSERT gets seq 2.
	next := insertQctx(sess, sql)
	if err := p.OnQuery(context.Background(), next); err != nil {
		t.Fatalf("second OnQuery: %v", err)
	}
	if _, seq, _, _ := sicore.ParseFlatStatementID(signDeferred(t, p, next)); seq != 2 {
		t.Fatalf("second seq = %d, want 2", seq)
	}
}

func TestPlugin_SeqSurvivesRestart(t *testing.T) {
	ns := network.NewInMemoryNetworkState()
	declareSchema(t, ns, testSchema())
	dir := t.TempDir()
	p, _ := newTestPlugin(t, ns, dir)
	q := insertQctx(newSession(1, ""), "INSERT INTO shop.orders FORMAT Native")
	if err := p.OnQuery(context.Background(), q); err != nil {
		t.Fatal(err)
	}
	signDeferred(t, p, q)
	if err := p.seq.Close(); err != nil {
		t.Fatal(err)
	}
	p2, _ := newTestPlugin(t, ns, dir)
	q2 := insertQctx(newSession(2, ""), "INSERT INTO shop.orders FORMAT Native")
	if err := p2.OnQuery(context.Background(), q2); err != nil {
		t.Fatal(err)
	}
	if _, seq, _, _ := sicore.ParseFlatStatementID(signDeferred(t, p2, q2)); seq != 2 {
		t.Fatalf("seq after restart = %d, want 2", seq)
	}
}

func TestPluginRejectsBackslashEscapedInsertTarget(t *testing.T) {
	ns := network.NewInMemoryNetworkState()
	p, _ := newTestPlugin(t, ns, t.TempDir())
	qctx := insertQctx(newSession(1, "shop"), "INSERT INTO `foo\\nbar` FORMAT Native")

	err := p.OnQuery(context.Background(), qctx)
	if !errors.Is(err, sicore.ErrBackslashEscapedIdentifier) {
		t.Fatalf("OnQuery = %v, want ErrBackslashEscapedIdentifier", err)
	}
	if qctx.DeferredInsert != nil {
		t.Fatalf("ambiguous target entered deferred SI lane: %#v", qctx.DeferredInsert)
	}
}

func TestPluginRejectsBackslashEscapedUseDatabase(t *testing.T) {
	ns := network.NewInMemoryNetworkState()
	p, _ := newTestPlugin(t, ns, t.TempDir())
	sess := newSession(1, "shop")
	qctx := insertQctx(sess, "USE `foo\\nbar`")

	err := p.OnQuery(context.Background(), qctx)
	if !errors.Is(err, sicore.ErrBackslashEscapedIdentifier) {
		t.Fatalf("OnQuery = %v, want ErrBackslashEscapedIdentifier", err)
	}
	p.mu.Lock()
	_, pending := p.useNext[sess.ID()]
	p.mu.Unlock()
	if pending {
		t.Fatal("ambiguous USE left a pending database transition")
	}
}

func TestPlugin_ClientSuppliedStatementIDIsKeptOnlyForOwnAccount(t *testing.T) {
	ns := network.NewInMemoryNetworkState()
	declareSchema(t, ns, testSchema())
	p, signer := newTestPlugin(t, ns, t.TempDir())
	own := insertQctx(newSession(1, ""), "INSERT INTO shop.orders FORMAT Native")
	own.Query.ID = "0x" + strings.ToUpper(strings.TrimPrefix(signer.Address(), "0x")) + ":41:sdk-nonce"
	if err := p.OnQuery(context.Background(), own); err != nil {
		t.Fatal(err)
	}
	if id := signDeferred(t, p, own); id != signer.Address()+":41:sdk-nonce" {
		t.Fatalf("own-account id must be kept: id=%q", id)
	}
	generated := insertQctx(newSession(2, ""), "INSERT INTO shop.orders FORMAT Native")
	if err := p.OnQuery(context.Background(), generated); err != nil {
		t.Fatal(err)
	}
	signDeferred(t, p, generated)
	if account, seq, _, err := sicore.ParseFlatStatementID(generated.Query.ID); err != nil || account != signer.Address() || seq != 42 {
		t.Fatalf("generated id after SDK reservation = %q account=%s seq=%d err=%v, want seq 42", generated.Query.ID, account, seq, err)
	}
	foreign := insertQctx(newSession(3, ""), "INSERT INTO shop.orders FORMAT Native")
	foreign.Query.ID = "0x0000000000000000000000000000000000000001:5:n"
	if err := p.OnQuery(context.Background(), foreign); err != nil {
		t.Fatal(err)
	}
	signDeferred(t, p, foreign)
	if account, _, _, _ := sicore.ParseFlatStatementID(foreign.Query.ID); account != signer.Address() {
		t.Fatalf("foreign-account id must be replaced, got %q", foreign.Query.ID)
	}
}

func TestPlugin_ClientSuppliedSequenceCannotBeSignedTwice(t *testing.T) {
	ns := network.NewInMemoryNetworkState()
	declareSchema(t, ns, testSchema())
	p, signer := newTestPlugin(t, ns, t.TempDir())

	first := insertQctx(newSession(1, ""), "INSERT INTO shop.orders FORMAT Native")
	first.Query.ID = signer.Address() + ":41:first-nonce"
	if err := p.OnQuery(context.Background(), first); err != nil {
		t.Fatalf("first claim: %v", err)
	}
	signDeferred(t, p, first)

	reused := insertQctx(newSession(2, ""), "INSERT INTO shop.orders FORMAT Native")
	reused.Query.ID = signer.Address() + ":41:different-nonce"
	if err := p.OnQuery(context.Background(), reused); err != nil {
		t.Fatalf("second claim: %v", err)
	}
	if err := p.OnClientDataStrict(context.Background(), reused, encodeRows(t)); err != nil {
		t.Fatal(err)
	}
	if err := p.OnQueryInputCompleteStrict(context.Background(), reused); !errors.Is(err, ErrClientSeqReused) {
		t.Fatalf("reused sequence = %v, want ErrClientSeqReused", err)
	}
	if reused.Query.ID != signer.Address()+":41:different-nonce" || hasStatementToken(reused) {
		t.Fatalf("reused sequence signed: id=%q settings=%#v", reused.Query.ID, reused.Query.Settings)
	}
}

func hasStatementToken(q *plugin.QueryContext) bool {
	for _, s := range q.Query.Settings {
		if s.Key == auth.StatementTokenSettingKey {
			return true
		}
	}
	return false
}

func TestPlugin_ConcurrentClientSuppliedSequenceAdmitsExactlyOne(t *testing.T) {
	ns := network.NewInMemoryNetworkState()
	declareSchema(t, ns, testSchema())
	p, signer := newTestPlugin(t, ns, t.TempDir())
	queries := []*plugin.QueryContext{
		insertQctx(newSession(11, ""), "INSERT INTO shop.orders FORMAT Native"),
		insertQctx(newSession(12, ""), "INSERT INTO shop.orders FORMAT Native"),
	}
	queries[0].Query.ID = signer.Address() + ":41:first-nonce"
	queries[1].Query.ID = signer.Address() + ":41:second-nonce"
	for _, q := range queries {
		if err := p.OnQuery(context.Background(), q); err != nil {
			t.Fatalf("claim: %v", err)
		}
		if err := p.OnClientDataStrict(context.Background(), q, encodeRows(t)); err != nil {
			t.Fatal(err)
		}
	}
	start := make(chan struct{})
	results := make(chan error, len(queries))
	for _, q := range queries {
		q := q
		go func() {
			<-start
			results <- p.OnQueryInputCompleteStrict(context.Background(), q)
		}()
	}
	close(start)
	var admitted, reused int
	for range queries {
		err := <-results
		switch {
		case err == nil:
			admitted++
		case errors.Is(err, ErrClientSeqReused):
			reused++
		default:
			t.Fatalf("concurrent reservation returned unexpected error: %v", err)
		}
	}
	if admitted != 1 || reused != 1 {
		t.Fatalf("concurrent same-seq reservations: admitted=%d reused=%d, want 1/1", admitted, reused)
	}
}

func TestPlugin_RejectsRevisionThatCannotCarryStringSettings(t *testing.T) {
	ns := network.NewInMemoryNetworkState()
	declareSchema(t, ns, testSchema())
	p, _ := newTestPlugin(t, ns, t.TempDir())
	sess := newSession(8, "")
	sess.state.ClientRevision = proto.FeatureSettingsSerializedAsStrings.Version() - 1
	q := insertQctx(sess, "INSERT INTO shop.orders FORMAT Native")
	if err := p.OnQuery(context.Background(), q); err == nil || !strings.Contains(err.Error(), "string settings") {
		t.Fatalf("old revision = %v, want string-settings rejection", err)
	}
	if q.DeferredInsert != nil || q.Query.ID != "client-uuid-1" {
		t.Fatalf("old revision admitted: deferred=%#v id=%q", q.DeferredInsert, q.Query.ID)
	}
}

func TestPlugin_ClientSuppliedMaxSequenceIsRejectedWithoutAdvancing(t *testing.T) {
	ns := network.NewInMemoryNetworkState()
	declareSchema(t, ns, testSchema())
	p, signer := newTestPlugin(t, ns, t.TempDir())
	terminal := insertQctx(newSession(1, ""), "INSERT INTO shop.orders FORMAT Native")
	terminal.Query.ID = signer.Address() + ":18446744073709551615:sdk-nonce"
	if err := p.OnQuery(context.Background(), terminal); err != nil {
		t.Fatalf("claim: %v", err)
	}
	if err := p.OnClientDataStrict(context.Background(), terminal, encodeRows(t)); err != nil {
		t.Fatal(err)
	}
	if err := p.OnQueryInputCompleteStrict(context.Background(), terminal); !errors.Is(err, ErrClientSeqExhausted) {
		t.Fatalf("terminal supplied sequence = %v, want ErrClientSeqExhausted", err)
	}
	generated := insertQctx(newSession(2, ""), "INSERT INTO shop.orders FORMAT Native")
	if err := p.OnQuery(context.Background(), generated); err != nil {
		t.Fatal(err)
	}
	signDeferred(t, p, generated)
	if _, seq, _, err := sicore.ParseFlatStatementID(generated.Query.ID); err != nil || seq != 1 {
		t.Fatalf("generated id after rejected terminal reservation = %q seq=%d err=%v, want seq 1", generated.Query.ID, seq, err)
	}
}

func TestPlugin_Rejections(t *testing.T) {
	ns := network.NewInMemoryNetworkState()
	declareSchema(t, ns, testSchema())
	p, _ := newTestPlugin(t, ns, t.TempDir())
	cases := []struct {
		name    string
		mutate  func(*plugin.QueryContext)
		wantErr string
	}{
		{"compressed", func(q *plugin.QueryContext) { q.Query.Compression = proto.CompressionEnabled }, "connect to 127.0.0.1 or pass --compression 0"},
		{"user setting", func(q *plugin.QueryContext) {
			q.Query.Settings = []chproto.Setting{{Key: "SQL_x_payer", Value: "'0xabc'", Custom: true}, {Key: "async_insert", Value: "1"}}
		}, "~/.clickhouse-client/config.xml"},
		{"unqualified without session db", func(q *plugin.QueryContext) { q.Query.Body = "INSERT INTO orders FORMAT Native" }, "database-qualified"},
		{"column subset", func(q *plugin.QueryContext) { q.Query.Body = "INSERT INTO shop.orders (id, region) FORMAT Native" }, "amount"},
		{"unknown revision", func(q *plugin.QueryContext) { q.Session.State().ClientRevision = 0 }, "revision"},
	}
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			q := insertQctx(newSession(int64(10+i), ""), "INSERT INTO shop.orders FORMAT Native")
			tc.mutate(q)
			err := p.OnQuery(context.Background(), q)
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("err = %v, want containing %q", err, tc.wantErr)
			}
			if q.DeferredInsert != nil {
				t.Fatal("rejected query must not carry a deferred plan")
			}
		})
	}
}

func TestPlugin_NonSILaneStatementsPassThrough(t *testing.T) {
	ns := network.NewInMemoryNetworkState()
	p, _ := newTestPlugin(t, ns, t.TempDir())
	for _, sql := range []string{"SELECT 1", "INSERT INTO shop.orders VALUES (1, 'eu', 1.5)", "INSERT INTO shop.orders SELECT * FROM src", "CREATE TABLE x (a UInt8) ENGINE=Memory"} {
		q := insertQctx(newSession(1, ""), sql)
		if err := p.OnQuery(context.Background(), q); err != nil || q.DeferredInsert != nil || q.Query.ID != "client-uuid-1" {
			t.Fatalf("%q: err=%v deferred=%v id=%q", sql, err, q.DeferredInsert, q.Query.ID)
		}
	}
}

func TestPlugin_UseTrackingCommitsOnlyAfterUpstreamSuccess(t *testing.T) {
	ns := network.NewInMemoryNetworkState()
	declareSchema(t, ns, testSchema())
	p, _ := newTestPlugin(t, ns, t.TempDir())
	sess := newSession(3, "other")
	rejectedUse := insertQctx(sess, "USE shop")
	if err := p.OnQuery(context.Background(), rejectedUse); err != nil {
		t.Fatal(err)
	}
	p.OnQueryComplete(context.Background(), sess)
	// The rejected USE leaves the signing database at "other", so the
	// unqualified INSERT resolves to the undeclared (Ordinary) other.orders
	// and passes through unsigned.
	rejectedInsert := insertQctx(sess, "INSERT INTO orders FORMAT Native")
	if err := p.OnQuery(context.Background(), rejectedInsert); err != nil || rejectedInsert.DeferredInsert != nil {
		t.Fatalf("rejected USE must preserve the prior database: err=%v deferred=%v", err, rejectedInsert.DeferredInsert)
	}

	successfulUse := insertQctx(sess, "USE shop")
	if err := p.OnQuery(context.Background(), successfulUse); err != nil {
		t.Fatal(err)
	}
	p.OnQuerySuccess(context.Background(), sess, successfulUse.Query.ID)
	p.OnQueryComplete(context.Background(), sess)
	q := insertQctx(sess, "INSERT INTO orders FORMAT Native")
	if err := p.OnQuery(context.Background(), q); err != nil {
		t.Fatalf("USE-resolved target: %v", err)
	}
	if q.DeferredInsert == nil {
		t.Fatal("expected deferred plan for shop.orders")
	}
}

func TestPlugin_SharedParserBindsRealStructuredTargetAndColumnOrder(t *testing.T) {
	ns := network.NewInMemoryNetworkState()
	schema := testSchema()
	schema.TableID = "`shop-2`.`order.items`"
	declareSchemaAt(t, ns, schema, "shop-2", "order.items")
	p, _ := newTestPlugin(t, ns, t.TempDir())
	sess := newSession(31, "other")
	use := insertQctx(sess, "USE /* switch */ `shop-2`")
	if err := p.OnQuery(context.Background(), use); err != nil {
		t.Fatal(err)
	}
	p.OnQuerySuccess(context.Background(), sess, use.Query.ID)
	p.OnQueryComplete(context.Background(), sess)

	q := insertQctx(sess, "/*lead*/ INSERT /*a*/ INTO TABLE `order.items` /*target*/ (amount, /*c*/ id, region) FORMAT Native")
	if err := p.OnQuery(context.Background(), q); err != nil {
		t.Fatalf("OnQuery: %v", err)
	}
	if q.DeferredInsert == nil {
		t.Fatal("expected deferred plan")
	}
	cols := q.DeferredInsert.SampleColumns
	if len(cols) != 3 || cols[0].Name != "amount" || cols[1].Name != "id" || cols[2].Name != "region" {
		t.Fatalf("sample columns = %#v", cols)
	}
}

func TestPlugin_UsePreservesQuotedDatabaseWhitespaceForUnqualifiedInsert(t *testing.T) {
	ns := network.NewInMemoryNetworkState()
	schema := testSchema()
	schema.TableID = "` shop `.orders"
	declareSchemaAt(t, ns, schema, " shop ", "orders")
	p, _ := newTestPlugin(t, ns, t.TempDir())
	sess := newSession(32, "other")
	use := insertQctx(sess, "USE ` shop `")
	if err := p.OnQuery(context.Background(), use); err != nil {
		t.Fatal(err)
	}
	p.OnQuerySuccess(context.Background(), sess, use.Query.ID)
	p.OnQueryComplete(context.Background(), sess)

	q := insertQctx(sess, "INSERT INTO orders FORMAT Native")
	if err := p.OnQuery(context.Background(), q); err != nil {
		t.Fatalf("exact USE-resolved target: %v", err)
	}
	if q.DeferredInsert == nil {
		t.Fatal("expected deferred plan for exact quoted database")
	}
}

func TestPlugin_RejectsInlineSettingsAndInsertIntoFunction(t *testing.T) {
	ns := network.NewInMemoryNetworkState()
	declareSchema(t, ns, testSchema())
	p, _ := newTestPlugin(t, ns, t.TempDir())
	for _, tc := range []struct {
		sql, want string
	}{
		{"INSERT INTO shop.orders SeTtInGs /*c*/ AsYnC_InSeRt=1 FORMAT Native", "AsYnC_InSeRt"},
		{"INSERT INTO FUNCTION file('x', Native) FORMAT Native", "FUNCTION"},
	} {
		q := insertQctx(newSession(32, "shop"), tc.sql)
		if err := p.OnQuery(context.Background(), q); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("%q: err=%v, want %q rejection", tc.sql, err, tc.want)
		}
		if q.DeferredInsert != nil {
			t.Fatalf("%q admitted deferred plan", tc.sql)
		}
	}
}

func TestPlugin_OversizedPayloadAndAbortAndClose(t *testing.T) {
	ns := network.NewInMemoryNetworkState()
	declareSchema(t, ns, testSchema())
	signer, _ := auth.NewRelaySigner(testKey)
	seq, _ := OpenSeqCounter(t.TempDir(), signer.Address())
	p, err := New(Options{Signer: siauth.NewSigner(signer), Schemas: &sinetwork.InMemorySchemas{InMemoryNetworkState: ns}, NetworkID: testNetworkID, Seq: seq, MaxPayloadBytes: 16})
	if err != nil {
		t.Fatal(err)
	}
	sess := newSession(4, "")
	q := insertQctx(sess, "INSERT INTO shop.orders FORMAT Native")
	if err := p.OnQuery(context.Background(), q); err != nil {
		t.Fatal(err)
	}
	if err := p.OnClientDataStrict(context.Background(), q, encodeRows(t)); err == nil || !strings.Contains(err.Error(), "max_payload_bytes") {
		t.Fatalf("oversized payload must be rejected: %v", err)
	}
	// Rejected capture leaves no state: a new INSERT on the session is accepted.
	q2 := insertQctx(sess, "INSERT INTO shop.orders FORMAT Native")
	if err := p.OnQuery(context.Background(), q2); err != nil {
		t.Fatalf("after oversized rejection: %v", err)
	}
	// A pending INSERT blocks a second one on the same session until abort/close.
	q3 := insertQctx(sess, "INSERT INTO shop.orders FORMAT Native")
	if err := p.OnQuery(context.Background(), q3); err == nil || !strings.Contains(err.Error(), "has not completed") {
		t.Fatalf("second in-flight INSERT: %v", err)
	}
	p.OnQueryAbort(context.Background(), q2)
	if err := p.OnQuery(context.Background(), q3); err != nil {
		t.Fatalf("after abort: %v", err)
	}
	p.OnClose(sess)
	q4 := insertQctx(sess, "INSERT INTO shop.orders FORMAT Native")
	if err := p.OnQuery(context.Background(), q4); err != nil {
		t.Fatalf("after close: %v", err)
	}
	// Input-complete without any payload fails closed.
	if err := p.OnQueryInputCompleteStrict(context.Background(), q4); err == nil || !strings.Contains(err.Error(), "no payload") {
		t.Fatalf("empty payload must be rejected: %v", err)
	}
}

func TestPlugin_SequenceDirectoryDurabilityFailureDoesNotAdmitOrSign(t *testing.T) {
	injected := errors.New("injected directory durability failure")
	tests := []struct {
		name    string
		openDir func(string) (seqDir, error)
	}{
		{
			name: "open",
			openDir: func(string) (seqDir, error) {
				return nil, injected
			},
		},
		{
			name: "sync",
			openDir: func(path string) (seqDir, error) {
				f, err := os.Open(path)
				if err != nil {
					return nil, err
				}
				return &failingSeqDir{file: f, syncErr: injected}, nil
			},
		},
		{
			name: "close",
			openDir: func(path string) (seqDir, error) {
				f, err := os.Open(path)
				if err != nil {
					return nil, err
				}
				return &failingSeqDir{file: f, closeErr: injected}, nil
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ns := network.NewInMemoryNetworkState()
			declareSchema(t, ns, testSchema())
			signer, err := auth.NewRelaySigner(testKey)
			if err != nil {
				t.Fatal(err)
			}
			seq, err := OpenSeqCounter(t.TempDir(), signer.Address())
			if err != nil {
				t.Fatal(err)
			}
			seq.openDir = tc.openDir
			p, err := New(Options{Signer: siauth.NewSigner(signer), Schemas: &sinetwork.InMemorySchemas{InMemoryNetworkState: ns}, NetworkID: testNetworkID, Seq: seq, MaxPayloadBytes: 1 << 20})
			if err != nil {
				t.Fatal(err)
			}
			q := insertQctx(newSession(100, ""), "INSERT INTO shop.orders FORMAT Native")
			if err := p.OnQuery(context.Background(), q); err != nil {
				t.Fatalf("OnQuery = %v; the claim reserves nothing", err)
			}
			if err := p.OnClientDataStrict(context.Background(), q, encodeRows(t)); err != nil {
				t.Fatal(err)
			}
			if err := p.OnQueryInputCompleteStrict(context.Background(), q); !errors.Is(err, injected) {
				t.Fatalf("OnQueryInputCompleteStrict = %v, want injected durability error", err)
			}
			if q.Query.ID != "client-uuid-1" || seq.Last() != 0 {
				t.Fatalf("failed reservation changed the id or advanced the seq: id=%q last=%d", q.Query.ID, seq.Last())
			}
			if hasStatementToken(q) {
				t.Fatalf("failed reservation emitted statement token: %#v", q.Query.Settings)
			}
		})
	}
}

// TestPlugin_SignsInsertKind decodes the token the agent appended and asserts
// the kind is signed, not left at STATEMENT_KIND_UNSPECIFIED.
func TestPlugin_SignsInsertKind(t *testing.T) {
	ns := network.NewInMemoryNetworkState()
	declareSchema(t, ns, testSchema())
	p, _ := newTestPlugin(t, ns, t.TempDir())
	qctx := insertQctx(newSession(9, ""), "INSERT INTO shop.orders FORMAT Native")

	if err := p.OnQuery(context.Background(), qctx); err != nil {
		t.Fatalf("OnQuery: %v", err)
	}
	if err := p.OnClientDataStrict(context.Background(), qctx, encodeRows(t)); err != nil {
		t.Fatalf("OnClientDataStrict: %v", err)
	}
	if err := p.OnQueryInputCompleteStrict(context.Background(), qctx); err != nil {
		t.Fatalf("OnQueryInputCompleteStrict: %v", err)
	}
	var token string
	for _, s := range qctx.Query.Settings {
		if s.Key == auth.StatementTokenSettingKey {
			token = strings.Trim(s.Value, "'")
		}
	}
	if token == "" {
		t.Fatal("SQL_x_statement_token missing")
	}
	payload, err := siauth.DecodeStatementV2Payload(token)
	if err != nil {
		t.Fatalf("DecodeStatementV2Payload: %v", err)
	}
	if payload.StatementKind != sicore.StatementKindCodeInsert {
		t.Fatalf("signed statement_kind = %d, want %d", payload.StatementKind, sicore.StatementKindCodeInsert)
	}
}

// clickhouse-client 26.8 sends `--compression=0` as the query setting
// compression=false next to an uncompressed Query packet; 25.8 sends the same
// packet without the setting. Both must take the SI lane, and the setting must
// not travel on: the statement is signed over the empty settings set.
func TestPlugin_ClientCompressionOffSettingIsDroppedNotRefused(t *testing.T) {
	ns := network.NewInMemoryNetworkState()
	declareSchema(t, ns, testSchema())
	p, _ := newTestPlugin(t, ns, t.TempDir())
	payer := chproto.Setting{Key: "SQL_x_payer", Value: "'0xabc'", Custom: true}
	for i, tc := range []struct {
		name     string
		settings []chproto.Setting
	}{
		{"26.8 --compression=0", []chproto.Setting{payer, {Key: "compression", Value: "false"}}},
		{"hand-built compression=0", []chproto.Setting{{Key: "compression", Value: "0"}, payer}},
		{"25.8 --compression=0", []chproto.Setting{payer}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := insertQctx(newSession(int64(40+i), ""), "INSERT INTO shop.orders FORMAT Native")
			q.Query.Settings = tc.settings
			if err := p.OnQuery(context.Background(), q); err != nil {
				t.Fatalf("OnQuery: %v", err)
			}
			if q.DeferredInsert == nil {
				t.Fatal("statement must take the SI lane")
			}
			for _, s := range q.Query.Settings {
				if s.Key == "compression" {
					t.Fatalf("compression setting must not be forwarded: %+v", q.Query.Settings)
				}
			}
			if len(q.Query.Settings) == 0 || q.Query.Settings[0].Key != "SQL_x_payer" && q.Query.Settings[len(q.Query.Settings)-1].Key != "SQL_x_payer" {
				t.Fatalf("other settings must be kept: %+v", q.Query.Settings)
			}
		})
	}
}

// clickhouse-client 26.8 sends `--database shop` as the query setting
// database=shop on every query; 26.3 and older send nothing. It names the
// session database the unqualified target is resolved in, so the statement
// takes the SI lane and the setting does not travel on.
func TestPlugin_ClientSessionDatabaseSettingIsDroppedNotRefused(t *testing.T) {
	ns := network.NewInMemoryNetworkState()
	declareSchema(t, ns, testSchema())
	p, _ := newTestPlugin(t, ns, t.TempDir())
	payer := chproto.Setting{Key: "SQL_x_payer", Value: "'0xabc'", Custom: true}
	for i, tc := range []struct {
		name     string
		sql      string
		settings []chproto.Setting
	}{
		{"unqualified target", "INSERT INTO orders FORMAT Native", []chproto.Setting{payer, {Key: "database", Value: "shop"}}},
		{"qualified target", "INSERT INTO shop.orders FORMAT Native", []chproto.Setting{{Key: "database", Value: "shop"}, payer}},
		{"with --compression=0", "INSERT INTO orders FORMAT Native", []chproto.Setting{{Key: "compression", Value: "false"}, payer, {Key: "database", Value: "shop"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := insertQctx(newSession(int64(70+i), "shop"), tc.sql)
			q.Query.Settings = tc.settings
			if err := p.OnQuery(context.Background(), q); err != nil {
				t.Fatalf("OnQuery: %v", err)
			}
			if q.DeferredInsert == nil {
				t.Fatal("statement must take the SI lane")
			}
			payerKept := false
			for _, s := range q.Query.Settings {
				if s.Key == "database" || s.Key == "compression" {
					t.Fatalf("restated client setting must not be forwarded: %+v", q.Query.Settings)
				}
				payerKept = payerKept || s.Key == "SQL_x_payer"
			}
			if !payerKept {
				t.Fatalf("other settings must be kept: %+v", q.Query.Settings)
			}
		})
	}
}

func TestPlugin_ClientDatabaseSettingNamingAnotherDatabaseIsRefused(t *testing.T) {
	ns := network.NewInMemoryNetworkState()
	declareSchema(t, ns, testSchema())
	p, _ := newTestPlugin(t, ns, t.TempDir())
	for i, tc := range []struct{ session, value, sql string }{
		{"shop", "other", "INSERT INTO shop.orders FORMAT Native"},
		{"shop", "", "INSERT INTO shop.orders FORMAT Native"},
		{"other", "shop", "INSERT INTO shop.orders FORMAT Native"},
		{"", "shop", "INSERT INTO shop.orders FORMAT Native"},
	} {
		q := insertQctx(newSession(int64(80+i), tc.session), tc.sql)
		q.Query.Settings = []chproto.Setting{{Key: "database", Value: tc.value}}
		err := p.OnQuery(context.Background(), q)
		if err == nil || !strings.Contains(err.Error(), `client query setting "database"`) {
			t.Fatalf("session %q, database=%q: err = %v, want the setting refused by name", tc.session, tc.value, err)
		}
		if q.DeferredInsert != nil {
			t.Fatal("refused query must not carry a deferred plan")
		}
	}
	// The key in an inline SETTINGS clause has no admitted form.
	q := insertQctx(newSession(90, "shop"), "INSERT INTO shop.orders SETTINGS database='shop' FORMAT Native")
	if err := p.OnQuery(context.Background(), q); err == nil || !strings.Contains(err.Error(), `"database"`) {
		t.Fatalf("inline SETTINGS database: err = %v", err)
	}
}

// The setting is matched against the database a succeeded USE moved the
// session to, the one the target is resolved in, not the Hello database.
func TestPlugin_ClientDatabaseSettingFollowsUse(t *testing.T) {
	ns := network.NewInMemoryNetworkState()
	declareSchema(t, ns, testSchema())
	p, _ := newTestPlugin(t, ns, t.TempDir())
	sess := newSession(95, "other")
	use := insertQctx(sess, "USE shop")
	use.Query.ID = "use-1"
	if err := p.OnQuery(context.Background(), use); err != nil {
		t.Fatalf("USE: %v", err)
	}
	p.OnQuerySuccess(context.Background(), sess, use.Query.ID)

	stale := insertQctx(sess, "INSERT INTO orders FORMAT Native")
	stale.Query.Settings = []chproto.Setting{{Key: "database", Value: "other"}}
	if err := p.OnQuery(context.Background(), stale); err == nil || !strings.Contains(err.Error(), `client query setting "database"`) {
		t.Fatalf("database=<Hello database> after USE: err = %v, want the setting refused by name", err)
	}
	both := insertQctx(sess, "INSERT INTO orders FORMAT Native")
	both.Query.Settings = []chproto.Setting{{Key: "database", Value: "shop"}, {Key: "database", Value: "other"}}
	if err := p.OnQuery(context.Background(), both); err == nil || !strings.Contains(err.Error(), `client query setting "database"`) {
		t.Fatalf("a second database setting naming another database: err = %v, want it refused by name", err)
	}
	q := insertQctx(sess, "INSERT INTO orders FORMAT Native")
	q.Query.Settings = []chproto.Setting{{Key: "database", Value: "shop"}}
	if err := p.OnQuery(context.Background(), q); err != nil {
		t.Fatalf("database=<USE database>: %v", err)
	}
	if q.DeferredInsert == nil || len(q.Query.Settings) != 0 {
		t.Fatalf("statement must take the SI lane without the setting: %+v", q.Query.Settings)
	}
}

func TestPlugin_ClientCompressionSettingWithAnyOtherValueIsRefused(t *testing.T) {
	ns := network.NewInMemoryNetworkState()
	declareSchema(t, ns, testSchema())
	p, _ := newTestPlugin(t, ns, t.TempDir())
	for i, value := range []string{"true", "1", "gz", ""} {
		q := insertQctx(newSession(int64(50+i), ""), "INSERT INTO shop.orders FORMAT Native")
		q.Query.Settings = []chproto.Setting{{Key: "compression", Value: value}}
		err := p.OnQuery(context.Background(), q)
		if err == nil || !strings.Contains(err.Error(), `client query setting "compression"`) {
			t.Fatalf("compression=%q: err = %v, want the setting refused by name", value, err)
		}
		if q.DeferredInsert != nil {
			t.Fatal("refused query must not carry a deferred plan")
		}
	}
	// The key in an inline SETTINGS clause has no admitted form.
	q := insertQctx(newSession(60, ""), "INSERT INTO shop.orders SETTINGS compression=false FORMAT Native")
	if err := p.OnQuery(context.Background(), q); err == nil || !strings.Contains(err.Error(), `"compression"`) {
		t.Fatalf("inline SETTINGS compression: err = %v", err)
	}
}
