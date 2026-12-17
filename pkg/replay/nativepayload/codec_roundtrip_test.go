package nativepayload

import (
	"bytes"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ClickHouse/ch-go/proto"

	"github.com/housegate/housegate/pkg/chproto"
	"github.com/housegate/housegate/pkg/lthash"
	"github.com/housegate/housegate/pkg/replay/payloadexec"
)

// codecReferenceFile holds what Codec.EncodeClientDataPacket returned for every
// revision and block shape below while the codec still called
// EncodeClientDataPacket of this package itself, before it took the encoder as
// an argument (internal design doc 2026-12-16-repo-consolidation). The lines
// were captured from that code and are not regenerated: the signed INSERT
// lanes hash these bytes into payload_hash, so a line that has to change is a
// change of the signed wire format.
const codecReferenceFile = "testdata/codec_client_data_packets.txt"

// codecRoundTripRevisions sits on both sides of ch-go's two block-layout
// gates, BlockInfo (51903) and the custom-serialization flag (54454), and ends
// at the revision HouseGate negotiates.
var codecRoundTripRevisions = []int{51802, 51902, 51903, 54058, 54453, 54454, chproto.MaxSupportedRevision}

// codecBlockShape is one block layout. cols builds fresh columns on every call
// because encoding a LowCardinality column prepares it in place. schema is
// sorted by name and want lists the decoded rows in schema order; a shape the
// encoder refuses has neither.
type codecBlockShape struct {
	name   string
	cols   func() []proto.InputColumn
	schema []lthash.Column
	want   [][]any
}

func codecBlockShapes() []codecBlockShape {
	milli := time.Date(2026, time.September, 23, 12, 34, 56, 789000000, time.UTC)
	epoch := time.Unix(0, 0).UTC()
	long := strings.Repeat("x", 300)
	var fixedA, fixedB, fixedC [32]byte
	copy(fixedA[:], strings.Repeat("a", 32))
	copy(fixedB[:], "short")
	copy(fixedC[:], "\x00\xff binary")
	return []codecBlockShape{
		{
			name: "one_uint64_column",
			cols: func() []proto.InputColumn {
				return []proto.InputColumn{{Name: "v", Data: &proto.ColUInt64{1, 2, 3}}}
			},
			schema: []lthash.Column{{Name: "v", Type: "UInt64"}},
			want:   [][]any{{uint64(1)}, {uint64(2)}, {uint64(3)}},
		},
		{
			name: "several_columns",
			cols: func() []proto.InputColumn {
				at := (&proto.ColDateTime64{}).WithPrecision(proto.PrecisionMilli).WithLocation(time.UTC)
				at.Append(milli)
				at.Append(epoch)
				return []proto.InputColumn{
					{Name: "id", Data: &proto.ColUInt64{7, 8}},
					{Name: "n", Data: &proto.ColInt64{-1, 2}},
					{Name: "f", Data: &proto.ColFloat64{1.5, -2.25}},
					{Name: "ok", Data: &proto.ColBool{true, false}},
					{Name: "at", Data: at},
				}
			},
			schema: []lthash.Column{
				{Name: "at", Type: "DateTime64(3, 'UTC')"},
				{Name: "f", Type: "Float64"},
				{Name: "id", Type: "UInt64"},
				{Name: "n", Type: "Int64"},
				{Name: "ok", Type: "Bool"},
			},
			want: [][]any{
				{milli, 1.5, uint64(7), int64(-1), true},
				{epoch, -2.25, uint64(8), int64(2), false},
			},
		},
		{
			name: "string_columns",
			cols: func() []proto.InputColumn {
				s := &proto.ColStr{}
				for _, v := range []string{"", "héllo 世界", long} {
					s.Append(v)
				}
				fixed := &proto.ColFixedStr32{}
				for _, v := range [][32]byte{fixedA, fixedB, fixedC} {
					fixed.Append(v)
				}
				return []proto.InputColumn{{Name: "s", Data: s}, {Name: "fixed", Data: fixed}}
			},
			schema: []lthash.Column{{Name: "fixed", Type: "FixedString(32)"}, {Name: "s", Type: "String"}},
			want:   [][]any{{fixedA[:], ""}, {fixedB[:], "héllo 世界"}, {fixedC[:], long}},
		},
		{
			name: "nullable_columns",
			cols: func() []proto.InputColumn {
				nu := new(proto.ColUInt64).Nullable()
				nu.AppendArr([]proto.Nullable[uint64]{proto.NewNullable[uint64](1), proto.Null[uint64](), proto.NewNullable[uint64](0)})
				ns := new(proto.ColStr).Nullable()
				ns.AppendArr([]proto.Nullable[string]{proto.Null[string](), proto.NewNullable(""), proto.NewNullable("x")})
				return []proto.InputColumn{{Name: "nu", Data: nu}, {Name: "ns", Data: ns}}
			},
			schema: []lthash.Column{{Name: "ns", Type: "Nullable(String)"}, {Name: "nu", Type: "Nullable(UInt64)"}},
			want:   [][]any{{nil, uint64(1)}, {"", nil}, {"x", uint64(0)}},
		},
		{
			name: "low_cardinality_string",
			cols: func() []proto.InputColumn {
				lc := proto.NewLowCardinality(new(proto.ColStr))
				lc.AppendArr([]string{"eu", "us", "eu", ""})
				return []proto.InputColumn{{Name: "lc", Data: lc}, {Name: "id", Data: &proto.ColUInt64{1, 2, 3, 4}}}
			},
			schema: []lthash.Column{{Name: "id", Type: "UInt64"}, {Name: "lc", Type: "LowCardinality(String)"}},
			want:   [][]any{{uint64(1), "eu"}, {uint64(2), "us"}, {uint64(3), "eu"}, {uint64(4), ""}},
		},
		// The encoder has no empty block: a block without columns and a block
		// without rows are both refused, and the reference pins the refusal.
		{name: "no_columns", cols: func() []proto.InputColumn { return nil }},
		{
			name: "no_rows",
			cols: func() []proto.InputColumn {
				return []proto.InputColumn{{Name: "v", Data: &proto.ColUInt64{}}}
			},
		},
	}
}

// codecReference is one line of codecReferenceFile: the packet the codec
// returned, or the text of the error it returned.
type codecReference struct {
	packet  []byte
	refusal string
}

// loadCodecReference reads "<revision> <shape> <hex>" and
// "<revision> <shape> error <text>" lines, keyed by "<revision>/<shape>".
func loadCodecReference(t *testing.T) map[string]codecReference {
	t.Helper()
	data, err := os.ReadFile(codecReferenceFile)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]codecReference{}
	for n, line := range strings.Split(strings.TrimRight(string(data), "\n"), "\n") {
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.SplitN(line, " ", 3)
		if len(fields) != 3 {
			t.Fatalf("%s line %d: want <revision> <shape> <packet>", codecReferenceFile, n+1)
		}
		if _, err := strconv.Atoi(fields[0]); err != nil {
			t.Fatalf("%s line %d: revision: %v", codecReferenceFile, n+1, err)
		}
		key := fields[0] + "/" + fields[1]
		if _, dup := out[key]; dup {
			t.Fatalf("%s line %d: %s is listed twice", codecReferenceFile, n+1, key)
		}
		if text, refused := strings.CutPrefix(fields[2], "error "); refused {
			out[key] = codecReference{refusal: text}
			continue
		}
		packet, err := hex.DecodeString(fields[2])
		if err != nil || len(packet) == 0 {
			t.Fatalf("%s line %d: packet is not hex (%v)", codecReferenceFile, n+1, err)
		}
		out[key] = codecReference{packet: packet}
	}
	return out
}

type codecTestConn struct{ r, w bytes.Buffer }

func (c *codecTestConn) Read(p []byte) (int, error)  { return c.r.Read(p) }
func (c *codecTestConn) Write(p []byte) (int, error) { return c.w.Write(p) }

// TestCodecEncodeClientDataPacket_MatchesEncoder pins the bytes of the
// synthesized-INSERT payload across the change that made the codec take its
// encoder as an argument: for every revision and block shape, the codec given
// EncodeClientDataPacket returns exactly what the codec returned when it
// called EncodeClientDataPacket itself (the captured reference), exactly what
// a direct call returns, and bytes that decode back to the rows.
func TestCodecEncodeClientDataPacket_MatchesEncoder(t *testing.T) {
	reference := loadCodecReference(t)
	shapes := codecBlockShapes()
	if want := len(codecRoundTripRevisions) * len(shapes); len(reference) != want {
		t.Fatalf("%s has %d lines, want one per revision and shape (%d)", codecReferenceFile, len(reference), want)
	}
	for _, rev := range codecRoundTripRevisions {
		for _, shape := range shapes {
			t.Run(fmt.Sprintf("%d/%s", rev, shape.name), func(t *testing.T) {
				ref, ok := reference[fmt.Sprintf("%d/%s", rev, shape.name)]
				if !ok {
					t.Fatalf("%s has no line for this revision and shape", codecReferenceFile)
				}
				conn := &codecTestConn{}
				c := chproto.NewCodec(conn, chproto.DirToUpstream)
				c.SetRevision(rev)
				c.SetCompression(proto.CompressionDisabled)
				got, err := c.EncodeClientDataPacket(EncodeClientDataPacket, shape.cols())
				direct, directErr := EncodeClientDataPacket(rev, shape.cols())
				if conn.r.Len() != 0 || conn.w.Len() != 0 {
					t.Fatal("encoding performed connection I/O")
				}
				if ref.refusal != "" {
					if got != nil || !errors.Is(err, ErrUnsupported) || err.Error() != ref.refusal {
						t.Fatalf("codec returned %x, %v; the reference is the refusal %q", got, err, ref.refusal)
					}
					if direct != nil || !errors.Is(directErr, ErrUnsupported) {
						t.Fatalf("direct call returned %x, %v; want a refusal", direct, directErr)
					}
					return
				}
				if err != nil || directErr != nil {
					t.Fatalf("codec err %v, direct err %v", err, directErr)
				}
				if !bytes.Equal(got, ref.packet) {
					t.Fatalf("codec bytes differ from the captured reference\n got %x\nwant %x", got, ref.packet)
				}
				if !bytes.Equal(got, direct) {
					t.Fatalf("codec bytes differ from the direct call\n got %x\nwant %x", got, direct)
				}
				schema := payloadexec.TableSchema{TableID: "db.t", Columns: shape.schema}
				rows, err := Decode(schema, rev, got)
				if err != nil || len(rows) != len(shape.want) {
					t.Fatalf("Decode returned %d rows (err %v), want %d", len(rows), err, len(shape.want))
				}
				for i, want := range shape.want {
					if len(rows[i].Values) != len(want) {
						t.Fatalf("row %d has %d values, want %d", i, len(rows[i].Values), len(want))
					}
					for j := range want {
						assertValueEqual(t, i, rows[i].Values[j], want[j])
					}
				}
			})
		}
	}
}
