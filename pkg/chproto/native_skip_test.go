package chproto

import (
	"bytes"
	"errors"
	"math/big"
	"strings"
	"testing"
	"time"

	chcompress "github.com/ClickHouse/ch-go/compress"
	"github.com/ClickHouse/ch-go/proto"
	"github.com/ClickHouse/clickhouse-go/v2/lib/chcol"
	chcolumn "github.com/ClickHouse/clickhouse-go/v2/lib/column"
)

// encodeNativeColumn encodes rows as one column of typeName with
// clickhouse-go's encoder for a server of the given version: the state
// prefix, if the type has one, then the values.
func encodeNativeColumn(t *testing.T, typeName string, serverMajor, serverMinor uint64, rows []any) []byte {
	t.Helper()
	sc := &chcolumn.ServerContext{Revision: limitsTestRev, VersionMajor: serverMajor, VersionMinor: serverMinor, Timezone: time.UTC}
	column, err := chcolumn.Type(typeName).Column("c", sc)
	if err != nil {
		t.Fatalf("construct %s: %v", typeName, err)
	}
	for i, row := range rows {
		if err := column.AppendRow(row); err != nil {
			t.Fatalf("%s: append row %d (%T): %v", typeName, i, row, err)
		}
	}
	var buf proto.Buffer
	if stateful, ok := column.(chcolumn.CustomSerialization); ok {
		if err := stateful.WriteStatePrefix(&buf); err != nil {
			t.Fatalf("%s: state prefix: %v", typeName, err)
		}
	}
	column.Encode(&buf)

	// The encoder and the decoder of the library agree on these bytes, or
	// the case would test the skipper against nothing.
	decoded, err := chcolumn.Type(typeName).Column("c", sc)
	if err != nil {
		t.Fatal(err)
	}
	source := bytes.NewReader(buf.Buf)
	reader := proto.NewReader(source)
	if stateful, ok := decoded.(chcolumn.CustomSerialization); ok {
		if err := stateful.ReadStatePrefix(reader); err != nil {
			t.Fatalf("%s: library reads its own state prefix: %v", typeName, err)
		}
	}
	if err := decoded.Decode(reader, len(rows)); err != nil {
		t.Fatalf("%s: library decodes its own values: %v", typeName, err)
	}
	if _, err := reader.ReadByte(); err == nil {
		t.Fatalf("%s: library decoder left bytes of its own encoding", typeName)
	}
	return append([]byte(nil), buf.Buf...)
}

// requireExactFraming reads a block of one column of typeName, then a second
// column that only a walk ending on the right byte can find, uncompressed
// under a wire limit with no byte to spare and compressed in small frames, in
// both directions.
func requireExactFraming(t *testing.T, typeName string, rows int, values []byte) {
	t.Helper()
	var block proto.Buffer
	block.Buf = append(block.Buf, blockHeader(2, rows, typeName)...)
	block.Buf = append(block.Buf, values...)
	block.PutString("sentinel")
	block.PutString("UInt16")
	if proto.FeatureCustomSerialization.In(limitsTestRev) {
		block.PutBool(false)
	}
	block.Buf = append(block.Buf, bytes.Repeat([]byte{0xAB, 0xCD}, rows)...)

	for dirName, dir := range bothDirections {
		plain := append(dataPrefix(dir), block.Buf...)
		var pkt *Packet
		var err error
		if dir == DirFromClient {
			pkt, err = boundsCodec(dir, plain, proto.CompressionDisabled).ReadPacketWithDataLimit(uint64(len(plain)))
		} else {
			pkt, err = boundsCodec(dir, append(plain[:len(plain):len(plain)], 0xFF), proto.CompressionDisabled).ReadPacket()
		}
		if err != nil {
			t.Fatalf("%s, %s, uncompressed: %v", typeName, dirName, err)
		}
		if !bytes.Equal(pkt.Raw, plain) {
			t.Fatalf("%s, %s, uncompressed: read %d of %d bytes", typeName, dirName, len(pkt.Raw), len(plain))
		}

		framed := dataPrefix(dir)
		for rest := block.Buf; len(rest) > 0; {
			n := min(len(rest), 7)
			framed = append(framed, buildCompressedFrame(t, rest[:n], chcompress.LZ4)...)
			rest = rest[n:]
		}
		pkt, err = boundsCodec(dir, framed, proto.CompressionEnabled).ReadPacket()
		if err != nil {
			t.Fatalf("%s, %s, compressed: %v", typeName, dirName, err)
		}
		if !bytes.Equal(pkt.Raw, framed) {
			t.Fatalf("%s, %s, compressed: read %d of %d bytes", typeName, dirName, len(pkt.Raw), len(framed))
		}
	}
}

func big256(v int64) *big.Int { return big.NewInt(v) }

// Every type the skipper walks lands on the byte after the column that
// clickhouse-go's encoder wrote.
func TestNativeSkipper_LandsWhereTheLibraryEncoderEnds(t *testing.T) {
	now := time.Date(2026, 12, 21, 10, 11, 12, 123456789, time.UTC)
	str := func(v string) *string { return &v }
	for typeName, rows := range map[string][]any{
		"UInt8":                         {uint8(1), uint8(2), uint8(3)},
		"UInt16":                        {uint16(1), uint16(2)},
		"UInt32":                        {uint32(1), uint32(2)},
		"UInt64":                        {uint64(1), uint64(2)},
		"Int8":                          {int8(-1)},
		"Int16":                         {int16(-1)},
		"Int32":                         {int32(-1), int32(5)},
		"Int64":                         {int64(-1)},
		"Int128":                        {big256(-7), big256(9)},
		"UInt128":                       {big256(7)},
		"Int256":                        {big256(-7), big256(9), big256(0)},
		"UInt256":                       {big256(7)},
		"Float32":                       {float32(1.5), float32(2)},
		"Float64":                       {1.5, 2.0},
		"Bool":                          {true, false, true},
		"Date":                          {now, now},
		"Date32":                        {now},
		"DateTime":                      {now, now},
		"DateTime('Asia/Tokyo')":        {now},
		"DateTime64(3)":                 {now, now},
		"DateTime64(9, 'Europe/Paris')": {now},
		"Time":                          {time.Hour, time.Minute},
		"Time64(6)":                     {time.Hour, time.Microsecond},
		"UUID":                          {"123e4567-e89b-12d3-a456-426614174000"},
		"IPv4":                          {"10.0.0.1", "10.0.0.2"},
		"IPv6":                          {"2001:db8::1"},
		"Enum8('a' = 1, 'b, (c' = 2)":   {"a", "b, (c", "a"},
		"Enum16('a' = 1, 'b' = 2000)":   {"b", "a"},
		"String":                        {"", "hello", strings.Repeat("x", 5000)},
		"FixedString(5)":                {"hello", "world"},
		"Decimal(9, 2)":                 {"1.25", "2.50"},
		"Decimal(18, 4)":                {"1.25"},
		"Decimal(38, 10)":               {"1.25", "3"},
		"Decimal(76, 20)":               {"1.25"},
		"Nullable(String)":              {nil, "x", nil, str("y")},
		"Nullable(UInt64)":              {nil, uint64(4)},
		"Nullable(FixedString(2))":      {"ab", nil},
		"Array(String)":                 {[]string{}, []string{"a", "bb"}, []string{"ccc"}},
		"Array(Array(UInt8))":           {[][]uint8{{1, 2}, {}}, [][]uint8{}, [][]uint8{{3}}},
		"Array(Nullable(UInt32))":       {[]*uint32{nil}, []*uint32{}},
		"Map(String, UInt64)":           {map[string]uint64{"a": 1, "b": 2}, map[string]uint64{}},
		"Map(String, Array(String))":    {map[string][]string{"a": {"x", "y"}}},
		"Tuple(String, UInt8)":          {[]any{"x", uint8(1)}, []any{"", uint8(2)}},
		"Tuple(a String, b Array(UInt8), c Nullable(String))":           {[]any{"x", []uint8{1, 2}, nil}},
		"Tuple(a Tuple(b UInt8, c String), d UInt16)":                   {[]any{[]any{uint8(1), "z"}, uint16(2)}},
		"Nested(a UInt8, b String)":                                     {[]map[string]any{{"a": uint8(1), "b": "x"}, {"a": uint8(2), "b": "y"}}, []map[string]any{}},
		"LowCardinality(String)":                                        {"a", "b", "a", "a"},
		"LowCardinality(Nullable(String))":                              {nil, "a", nil, "b"},
		"LowCardinality(FixedString(3))":                                {"abc", "abc", "xyz"},
		"LowCardinality(UInt64)":                                        {uint64(9), uint64(9)},
		"Array(LowCardinality(String))":                                 {[]string{"a", "b"}, []string{}, []string{"a"}},
		"Map(LowCardinality(String), LowCardinality(Nullable(String)))": {map[string]*string{"k": str("v"), "n": nil}},
		"Tuple(a LowCardinality(String), b LowCardinality(String))":     {[]any{"x", "y"}, []any{"x", "z"}},
		"SimpleAggregateFunction(any, String)":                          {"a", "bb"},
		"SimpleAggregateFunction(sum, UInt64)":                          {uint64(1)},
		"SimpleAggregateFunction(anyLast, LowCardinality(String))":      {"a", "a"},
		"Variant(String, UInt64)":                                       {"a", uint64(1), nil, "b"},
		"Variant(Array(String), LowCardinality(String), UInt8)":         {[]string{"a"}, nil, uint8(3), chcol.NewVariantWithType("lc", "LowCardinality(String)")},
		"Array(Variant(String, UInt64))":                                {[]any{"a", uint64(1)}, []any{}},
		"QBit(Float32, 16)":                                             {make([]float32, 16), make([]float32, 16)},
		"QBit(Float64, 9)":                                              {make([]float64, 9)},
	} {
		t.Run(typeName, func(t *testing.T) {
			requireExactFraming(t, typeName, len(rows), encodeNativeColumn(t, typeName, 26, 8, rows))
		})
	}
}

// Dynamic and JSON write their structure before their values, in a layout
// that depends on the server the client talks to; the skipper follows both
// the current flat layout and the deprecated one.
func TestNativeSkipper_DynamicAndJSON(t *testing.T) {
	type object = map[string]any
	for typeName, rows := range map[string][]any{
		"Dynamic":                     {"a", int64(1), nil, []string{"x"}, "b", true},
		"Dynamic(max_types=4)":        {int64(1), nil},
		"Array(Dynamic)":              {[]any{"a", int64(1)}, []any{}},
		"Tuple(a Dynamic, b Dynamic)": {[]any{"a", int64(1)}, []any{nil, "z"}},
		"JSON":                        {object{"a": int64(1), "b": "x"}, object{}, object{"c": object{"d": []string{"y"}}}},
		"JSON(max_dynamic_paths=8, max_dynamic_types=4)": {object{"a": int64(1)}},
		"JSON(a.b UInt32, SKIP c, SKIP REGEXP 'x, y', s LowCardinality(String))": {
			object{"a": object{"b": uint32(7)}, "s": "lc", "z": 1.5},
			object{"a": object{"b": uint32(8)}, "s": "lc"},
		},
		"Array(JSON)":            {[]any{object{"a": int64(1)}, object{}}, []any{}},
		"Tuple(a JSON, b UInt8)": {[]any{object{"a": "x"}, uint8(1)}},
	} {
		for name, server := range map[string][2]uint64{"flat": {26, 8}, "deprecated": {25, 3}} {
			t.Run(typeName+"/"+name, func(t *testing.T) {
				requireExactFraming(t, typeName, len(rows), encodeNativeColumn(t, typeName, server[0], server[1], rows))
			})
		}
	}
}

// Types the library's encoder takes no rows for are laid out by hand.
func TestNativeSkipper_HandEncodedLayouts(t *testing.T) {
	point := make([]byte, 16)
	for _, tc := range []struct {
		typeName string
		rows     int
		values   []byte
	}{
		{"Nothing", 3, make([]byte, 3)},
		{"Nullable(Nothing)", 2, make([]byte, 4)},
		{"IntervalDay", 2, make([]byte, 16)},
		{"IntervalNanosecond", 1, make([]byte, 8)},
		{"BFloat16", 3, make([]byte, 6)},
		{"QBit(BFloat16, 8)", 2, make([]byte, 2*16)},
		{"Point", 2, cat(point, point)},
		{"Ring", 2, cat(le64(1), le64(3), point, point, point)},
		{"LineString", 1, cat(le64(2), point, point)},
		{"Polygon", 1, cat(le64(2), le64(1), le64(2), point, point)},
		{"MultiLineString", 1, cat(le64(1), le64(1), point)},
		{"MultiPolygon", 1, cat(le64(1), le64(1), le64(2), point, point)},
		{"Array(Tuple(Point, Point))", 1, cat(le64(1), point, point)},
		// A JSON column whose rows are strings.
		{"JSON", 2, cat(le64(1), []byte{2, '{', '}', 0})},
		// An empty LowCardinality column inside an array writes no keys.
		{"Array(LowCardinality(String))", 2, cat(le64(1), le64(0), le64(0))},
		// LowCardinality keys of every width.
		{"LowCardinality(String)", 2, cat(le64(1), le64(1<<9|1), le64(1), []byte{1, 'a'}, le64(2), make([]byte, 4))},
		{"LowCardinality(String)", 1, cat(le64(1), le64(1<<9|1<<10|3), le64(0), le64(1), make([]byte, 8))},
		// A Variant row with the NULL discriminator has no value.
		{"Variant(String, UInt8)", 3, []byte{0, 0, 0, 0, 0, 0, 0, 0, 255, 1, 255, 9}},
		// A Dynamic column of more than 255 types has discriminators of two
		// bytes, and the number of types marks a NULL.
		{"Dynamic", 3, cat(le64(3), uvarint(256), bytes.Repeat([]byte{5, 'U', 'I', 'n', 't', '8'}, 256),
			[]byte{0, 0, 0, 1, 255, 0}, []byte{7, 8})},
	} {
		t.Run(tc.typeName, func(t *testing.T) {
			requireExactFraming(t, tc.typeName, tc.rows, tc.values)
		})
	}
}

// What the skipper does not know is an unsupported result type, which the
// relay frames by the transport chunk or relays opaquely, and never a guess.
func TestNativeSkipper_UnknownLayoutsAreUnsupported(t *testing.T) {
	for typeName, values := range map[string][]byte{
		"AggregateFunction(sum, UInt64)": make([]byte, 8),
		"Object('json')":                 make([]byte, 8),
		"Tuple()":                        nil,
		"Tuple(a UInt8, b Unknown)":      make([]byte, 8),
		"Array(UInt8":                    make([]byte, 8),
		"Nullable(UInt8, UInt8)":         make([]byte, 8),
		"FixedString(0)":                 nil,
		"Decimal(0, 0)":                  nil,
		"QBit(Int8, 8)":                  nil,
		"LowCardinality(String)":         le64(2), // key version
		"Variant(String, UInt8)":         le64(1), // discriminator version
		"Dynamic":                        le64(2), // serialization version
		"JSON":                           le64(2), // serialization version
		"Array(Dynamic)":                 cat(le64(3), uvarint(1), []byte{3, 'F', 'o', 'o'}),
		"JSON(a UInt8)":                  cat(le64(0), uvarint(1024), uvarint(0), le64(1), []byte{1}, le64(1)), // shared data
	} {
		t.Run(typeName, func(t *testing.T) {
			for dirName, dir := range bothDirections {
				raw := cat(dataPrefix(dir), blockHeader(1, 1, typeName), values, make([]byte, 64))
				if _, err := boundsCodec(dir, raw, proto.CompressionDisabled).ReadPacket(); !errors.Is(err, ErrUnsupportedResultType) {
					t.Fatalf("%s: err = %v, want ErrUnsupportedResultType", dirName, err)
				}
			}
		})
	}

	// A column that says it uses a custom serialization (sparse, for one) is
	// not walked either.
	var custom proto.Buffer
	(proto.BlockInfo{BucketNum: -1}).Encode(&custom)
	custom.PutUVarInt(1)
	custom.PutUVarInt(1)
	custom.PutString("c")
	custom.PutString("UInt8")
	custom.PutBool(true)
	custom.PutUInt8(0)
	for dirName, dir := range bothDirections {
		if _, err := boundsCodec(dir, cat(dataPrefix(dir), custom.Buf), proto.CompressionDisabled).ReadPacket(); !errors.Is(err, ErrUnsupportedResultType) {
			t.Fatalf("custom serialization, %s: err = %v, want ErrUnsupportedResultType", dirName, err)
		}
	}
}

// A malformed layout is refused where it shows.
func TestNativeSkipper_MalformedLayoutsAreRefused(t *testing.T) {
	for name, tc := range map[string]struct {
		typeName string
		values   []byte
	}{
		"low cardinality without additional keys":  {"LowCardinality(String)", cat(le64(1), le64(0), le64(0), le64(1), []byte{0})},
		"low cardinality with a global dictionary": {"LowCardinality(String)", cat(le64(1), le64(1<<9|1<<8), le64(0), le64(1), []byte{0})},
		"low cardinality key width":                {"LowCardinality(String)", cat(le64(1), le64(1<<9|4), le64(0), le64(1), []byte{0})},
		"variant discriminator out of range":       {"Variant(String, UInt8)", cat(le64(0), []byte{2})},
		"dynamic discriminator out of range":       {"Dynamic", cat(le64(3), uvarint(1), []byte{5, 'U', 'I', 'n', 't', '8'}, []byte{2})},
	} {
		t.Run(name, func(t *testing.T) {
			raw := cat(dataPrefix(DirFromClient), blockHeader(1, 1, tc.typeName), tc.values, make([]byte, 64))
			if _, err := boundsCodec(DirFromClient, raw, proto.CompressionDisabled).ReadPacket(); !errors.Is(err, ErrMalformed) {
				t.Fatalf("err = %v, want ErrMalformed", err)
			}
		})
	}
}

// A type name cannot make the skipper build a tree, or recurse, in
// proportion to its length.
func TestNativeSkipper_TypeSizeIsBounded(t *testing.T) {
	deep := strings.Repeat("Array(", maxNativeTypeDepth+1) + "UInt8" + strings.Repeat(")", maxNativeTypeDepth+1)
	wide := "Tuple(" + strings.TrimSuffix(strings.Repeat("UInt8, ", maxNativeTypeNodes+1), ", ") + ")"
	nested := "Tuple(" + strings.TrimSuffix(strings.Repeat("Tuple(UInt8, UInt8, UInt8, UInt8, UInt8, UInt8, UInt8), ", maxNativeTypeNodes/8+1), ", ") + ")"
	for name, typeName := range map[string]string{"deep": deep, "wide": wide, "nested": nested} {
		t.Run(name, func(t *testing.T) {
			raw := cat(dataPrefix(DirToUpstream), blockHeader(1, 1, typeName), make([]byte, 64))
			var err error
			grew := allocatedBy(func() {
				_, err = boundsCodec(DirToUpstream, raw, proto.CompressionDisabled).ReadPacket()
			})
			if !errors.Is(err, ErrPacketTooLarge) {
				t.Fatalf("err = %v, want ErrPacketTooLarge", err)
			}
			if limit := uint64(32<<20) + 4*uint64(len(raw)); grew > limit {
				t.Fatalf("a type name of %d bytes allocated %d bytes, want at most %d", len(typeName), grew, limit)
			}
		})
	}

	// The widest and deepest types within the bounds are walked.
	ok := strings.Repeat("Array(", maxNativeTypeDepth) + "UInt8" + strings.Repeat(")", maxNativeTypeDepth)
	requireExactFraming(t, ok, 1, cat(bytes.Repeat(le64(1), maxNativeTypeDepth), []byte{7}))
	tuple := "Tuple(" + strings.TrimSuffix(strings.Repeat("UInt8, ", 1000), ", ") + ")"
	requireExactFraming(t, tuple, 2, make([]byte, 2000))
}
