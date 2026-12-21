package chproto

import (
	"bytes"
	"errors"
	"fmt"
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
		"QBit(Float32, 16)":                                             {make([]float32, 16), make([]float32, 16)},
		"QBit(Float64, 9)":                                              {make([]float64, 9)},
		"Variant(Array(String), LowCardinality(String), UInt8)":         {[]string{"a"}, nil, uint8(3), chcol.NewVariantWithType("lc", "LowCardinality(String)")},
		"Array(Variant(String, UInt64))":                                {[]any{"a", uint64(1)}, []any{}},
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
		"JSON(max_dynamic_types=4, max_dynamic_paths=8)": {object{"a": int64(1)}},
		"JSON(`a.b` UInt32, s LowCardinality(String), SKIP c, SKIP REGEXP 'x, y')": {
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
		{"Point", 2, cat(point, point)},
		{"Ring", 2, cat(le64(1), le64(3), point, point, point)},
		{"LineString", 1, cat(le64(2), point, point)},
		{"Polygon", 1, cat(le64(2), le64(1), le64(2), point, point)},
		{"MultiLineString", 1, cat(le64(1), le64(1), point)},
		{"MultiPolygon", 1, cat(le64(1), le64(1), le64(2), point, point)},
		{"Array(Tuple(Point, Point))", 1, cat(le64(1), point, point)},
		{"QBit(BFloat16, 8)", 2, make([]byte, 2*16)},
		// A JSON column whose rows are strings.
		{"JSON", 2, cat(le64(1), []byte{2, '{', '}', 0})},
		// A JSON column of empty objects takes no byte a row.
		{"JSON", 100, cat(le64(3), uvarint(0))},
		{"Array(JSON)", 2, cat(le64(3), uvarint(0), le64(50), le64(100))},
		// A Dynamic column of more than 255 types has discriminators of two
		// bytes, and the number of types marks a NULL.
		{"Dynamic", 3, cat(le64(3), uvarint(256), bytes.Repeat([]byte{5, 'U', 'I', 'n', 't', '8'}, 256),
			[]byte{0, 0, 0, 1, 255, 0}, []byte{7, 8})},
		// The older layouts: a Dynamic as a Variant over its sorted types and
		// the shared variant, and a JSON with its paths in order and empty
		// shared data.
		{"Dynamic", 3, cat(le64(1), uvarint(32), uvarint(2), []byte{5, 'I', 'n', 't', '6', '4', 6, 'S', 't', 'r', 'i', 'n', 'g'}, le64(0),
			[]byte{0, 2, 255}, le64(7), []byte{1, 'x'})},
		{"JSON(a UInt8)", 2, cat(le64(0), uvarint(1024), uvarint(2), []byte{1, 'b', 1, 'c'},
			le64(1), uvarint(32), uvarint(0), le64(0), le64(1), uvarint(32), uvarint(0), le64(0),
			[]byte{1, 2}, []byte{255, 255}, []byte{255, 255}, le64(0), le64(0))},
		// An empty LowCardinality column inside an array writes no keys.
		{"Array(LowCardinality(String))", 2, cat(le64(1), le64(0), le64(0))},
		// LowCardinality keys of every width.
		{"LowCardinality(String)", 2, cat(le64(1), le64(1<<9|1), le64(1), []byte{1, 'a'}, le64(2), make([]byte, 4))},
		{"LowCardinality(String)", 1, cat(le64(1), le64(1<<9|1<<10|3), le64(0), le64(1), make([]byte, 8))},
		// A Variant row with the NULL discriminator has no value.
		{"Variant(String, UInt8)", 3, []byte{0, 0, 0, 0, 0, 0, 0, 0, 255, 1, 255, 9}},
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
		"LowCardinality(String)":         le64(2), // key version
		"Variant(String, UInt8)":         le64(1), // discriminator version
		// A serialization version, a type or a layout that is not known.
		"Dynamic":                   le64(2),
		"JSON":                      le64(2),
		"Array(Dynamic)":            cat(le64(3), uvarint(1), []byte{3, 'F', 'o', 'o'}),
		"Tuple(a Dynamic, b UInt8)": cat(le64(3), uvarint(1), []byte{6, 'U', 'I', 'n', 't', '8', ' '}),
		"JSON(a UInt8)":             cat(le64(0), uvarint(1024), uvarint(0), []byte{1}, le64(1)), // shared data
		"QBit(Int8, 8)":             make([]byte, 64),
		"SharedVariant":             []byte{0},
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
		"dynamic discriminator out of range":       {"Dynamic", cat(le64(3), uvarint(1), []byte{5, 'U', 'I', 'n', 't', '8'}, []byte{2})},
		"older dynamic types out of order":         {"Dynamic", cat(le64(1), uvarint(32), uvarint(2), []byte{6, 'S', 't', 'r', 'i', 'n', 'g', 5, 'I', 'n', 't', '6', '4'}, le64(0))},
		"older dynamic type listed twice":          {"Dynamic", cat(le64(1), uvarint(32), uvarint(2), []byte{5, 'I', 'n', 't', '6', '4', 5, 'I', 'n', 't', '6', '4'}, le64(0))},
		"older dynamic names the shared type":      {"Dynamic", cat(le64(1), uvarint(32), uvarint(1), []byte{13}, []byte("SharedVariant"), le64(0))},
		"older dynamic lists a variant":            {"Dynamic", cat(le64(1), uvarint(32), uvarint(1), []byte{22}, []byte("Variant(String, UInt8)"), le64(0), le64(0), []byte{0, 0})},
		"older dynamic with too many types":        {"Dynamic", cat(le64(1), uvarint(32), uvarint(255))},
		"variant discriminator out of range":       {"Variant(String, UInt8)", cat(le64(0), []byte{2})},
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

// A type name in any spelling but the printed one is not walked: ClickHouse
// reads a name with its SQL lexer, and a name the two could read differently
// would let them disagree on where the block ends.
func TestNativeSkipper_OnlyThePrintedSpellingOfATypeIsWalked(t *testing.T) {
	for _, name := range []string{
		// Whitespace, case and stray bytes.
		"", " UInt8", "UInt8 ", "uint8", "Boolean", "UInt8\x00", "Array(UInt8)\n", "Array\t(UInt8)", "Array( UInt8)",
		"Array(UInt8 )", "Array(UInt8))", "(UInt8)", "Tuple(a  UInt8)", "Tuple(a UInt8,b UInt8)", "Tuple(a UInt8 , b UInt8)",
		"Tuple(a\u00a0UInt8)", "Map(String,UInt8)", "Nested(a UInt8,b UInt8)",
		// Comments.
		"Array(UInt8)/**/", "Array(UInt8) -- x", "Nullable(UInt8)#", "Array(/**/UInt8)", "Array(UInt8//\n)",
		"Tuple(a DateTime('UTC'/*), b FixedString(500), c DateTime(*/))",
		// Other quoting.
		`Tuple("a FixedString(500), b" UInt8)`, "Tuple(`a`UInt256)", "Tuple(`a``b` UInt8)", "Tuple(\u00e9 UInt8)", "Tuple(`caf\xe9` UInt8)", "Tuple(`\xff` UInt8)", "Nested(`\xc3` UInt8)",
		"Tuple(caf\u00e9 UInt8)", "Tuple(`caf\u00e9`UInt8)", "Tuple(`caf\u00e9\u00a0` UInt8, b\u00a0UInt8)", "Variant(Tuple(`caf\u00e9` UInt8), UInt8)", "Tuple(`a` UInt8, `caf\x01` UInt8)",
		`Enum8("a" = 1)`, "Enum8('a''b' = 1)", "DateTime64(3, \"UTC\")", "DateTime('UTC''x')",
		// Parameters a type does not have, or not in their printed form.
		"UInt8(1)", "String()", "Date(1)", "Point()", "DateTime()", "DateTime(UTC)", "DateTime('UTC', 1)", "DateTime('U TC')",
		"DateTime('')", "DateTime64", "DateTime64()", "DateTime64(10)", "DateTime64(03)", "DateTime64(3,'UTC')", "DateTime64(3, 'UTC', 1)",
		"Time64", "Time64(3, 'UTC')", "Decimal", "Decimal(9)", "Decimal(09, 2)", "Decimal(9,2)", "Decimal(9, 10)", "Decimal(77, 2)",
		"Decimal(9, 2, 1)", "Decimal32(2)", "FixedString", "FixedString(01)", "FixedString(1 )", "FixedString(-1)", "FixedString(1e3)",
		"FixedString(0x10)", "FixedString(1, 2)", "Enum8", "Enum8()", "Enum8('a'=1)", "Enum8('a' = 1,'b' = 2)", "Enum8(a = 1)",
		"Enum8('a' = 1", "Enum8('a' = +1)", "Enum8('a' = 1, )", "Enum8('a\x01' = 1)", "Enum8('a' = 1) ", `Enum8('\a' = 1)`, `Enum8('a\n' = 1)`, "Tuple(`\\e` UInt8)",
		// Lists and names.
		"Tuple(a UInt8, UInt8)", "Tuple(UInt8, b UInt8)", "Tuple(UInt8, )", "Tuple(, UInt8)", "Nested(UInt8)", "Nested()",
		"Map(String)", "Map(String, UInt8, UInt8)", "Map(k String, v UInt8)", "Array(a UInt8)", "Array(UInt8, UInt8)",
		"Nullable(a UInt8)", "LowCardinality(String, String)", "SimpleAggregateFunction(sum(1), UInt64)",
		"SimpleAggregateFunction(sum,UInt64)", "SimpleAggregateFunction(sum, UInt64, UInt8)", "SimpleAggregateFunction(, UInt64)",
		// A Variant whose types are not in the order of their names.
		"Variant(UInt8, FixedString(500))", "Variant(UInt8, String)", "Variant(UInt8, UInt8)", "Variant(String, Variant(UInt8))",
		"Variant(a UInt8, b String)", "Variant()", "Array(Variant(UInt64, String))", "Tuple(a Variant(UInt8, Int8))",
		// A type inside a Variant whose name ClickHouse may print otherwise,
		// and so order otherwise.
		"Variant(Enum8('a' = 1), UInt8)", "Variant(DateTime('UTC'), UInt8)", "Variant(DateTime64(3, 'UTC'), UInt8)",
		"Variant(Tuple(a UInt8), UInt8)", "Variant(Array(Tuple(`a` UInt8)), UInt8)", "Variant(Nested(a UInt8), UInt8)",
		"Variant(Map(String, Enum8('a' = 1)), UInt8)", "Variant(SimpleAggregateFunction(sum, UInt64), UInt8)",
		// JSON, Dynamic and QBit in any spelling but the printed one.
		"JSON()", "JSON(skip UInt8)", "JSON(Skip UInt8)", "JSON(skip.a UInt8)", "JSON(a UInt8, sKIP b)", "JSON(SKIP regexp 'a')", "JSON(SKIP\t UInt8)", "JSON(SKIP  a)", "JSON(`a`UInt256)", "JSON(max_dynamic_paths = 8)",
		"JSON(b String, a FixedString(1))", "JSON(a UInt8, a UInt16)", "JSON(`a` UInt8, a UInt16)", "JSON(a.b UInt8, `a.b` UInt16)",
		"JSON(max_dynamic_paths=8, max_dynamic_types=4)", "JSON(max_dynamic_paths=1024)", "JSON(max_dynamic_types=32)",
		"JSON(max_dynamic_types=255)", "JSON(max_dynamic_paths=08)", "JSON(max_dynamic_paths=8, max_dynamic_paths=9)",
		"JSON(SKIP b, SKIP a)", "JSON(SKIP a, SKIP a)", "JSON(SKIP a, b UInt8)", "JSON(SKIP REGEXP 'a', SKIP b)",
		"JSON(SKIP REGEXP 'b', SKIP REGEXP 'a')", `JSON(SKIP REGEXP '^tmp$', SKIP REGEXP '^tmp')`, `JSON(SKIP REGEXP '0a', SKIP REGEXP '\'a')`,
		`JSON(SKIP REGEXP 'a', SKIP REGEXP '')`, `JSON(SKIP REGEXP 'a\\b', SKIP REGEXP 'aZ')`, `JSON(SKIP REGEXP 'a\$')`, "JSON(SKIP REGEXP \"a\")", "JSON(SKIP REGEXP a)", "JSON(a UInt8, max_dynamic_paths=8)",
		"JSON(a. UInt8)", "JSON(.a UInt8)", "JSON(a..b UInt8)", "JSON(`` UInt8)", "JSON(\u00e9 UInt8)", "JSON(`\u00e9` UInt8)", "JSON(a  UInt8)",
		"JSON(a UInt8,b UInt8)", "JSON(a Unknown)", "JSON(a)",
		"Dynamic()", "Dynamic(max_types=32)", "Dynamic(max_types = 4)", "Dynamic(max_types=255)", "Dynamic(max_types=04)",
		"Dynamic(max_types=4, max_types=5)", "Dynamic(4)", "dynamic",
		"QBit", "QBit(Int8, 8)", "QBit(Float32,8)", "QBit(Float32, 0)", "QBit(Float32, 08)", "QBit(Float32)", "QBit(Float32, 8, 1)",
		// Names and patterns of a JSON inside a Variant.
		"Variant(JSON(a UInt8), UInt8)", "Variant(JSON(SKIP a), UInt8)", "Variant(JSON(SKIP REGEXP 'a'), UInt8)", "SharedVariant",
	} {
		if _, walked := NativeTypeLayout(name); walked {
			t.Errorf("%q is walked", name)
		}
		raw := cat(dataPrefix(DirFromClient), blockHeader(1, 1, name), make([]byte, 600))
		if pkt, err := boundsCodec(DirFromClient, raw, proto.CompressionDisabled).ReadPacket(); !errors.Is(err, ErrUnsupportedResultType) {
			t.Errorf("%q: read %d bytes as a packet, err = %v; want ErrUnsupportedResultType", name, len(pkt.Raw), err)
		}
	}
}

// nativePrintedTypes are names in ClickHouse's printed spelling, one for
// every form the skipper walks.
var nativePrintedTypes = []string{
	"UInt8", "UInt16", "UInt32", "UInt64", "UInt128", "UInt256", "Int8", "Int16", "Int32", "Int64", "Int128", "Int256",
	"Float32", "Float64", "BFloat16", "Bool", "String", "UUID", "IPv4", "IPv6", "Date", "Date32", "Nothing",
	"DateTime", "DateTime('UTC')", "DateTime('America/Argentina/Buenos_Aires')", "DateTime('Etc/GMT+5')",
	"DateTime64(0)", "DateTime64(3)", "DateTime64(9, 'Asia/Tokyo')", "Time", "Time64(6)",
	"Decimal(9, 2)", "Decimal(18, 0)", "Decimal(38, 38)", "Decimal(76, 20)", "FixedString(1)", "FixedString(4096)",
	"Enum8('a' = 1)", "Enum8('a' = -1, 'b, (c)' = 2, 'd\\'e' = 3)", "Enum16('x y' = 1000, '\u65e5\u672c' = 2000)",
	"IntervalNanosecond", "IntervalSecond", "IntervalDay", "IntervalYear",
	"Point", "Ring", "LineString", "Polygon", "MultiLineString", "MultiPolygon",
	"Nullable(String)", "Nullable(Nothing)", "Array(Nullable(UInt8))", "Array(Array(String))", "Array(Nothing)",
	"LowCardinality(String)", "LowCardinality(Nullable(String))", "LowCardinality(FixedString(3))", "Array(LowCardinality(String))",
	"Map(String, UInt64)", "Map(LowCardinality(String), Array(Nullable(Int32)))",
	"Tuple(UInt8, String)", "Tuple(a UInt8, b String)", "Tuple(`caf\u00e9` UInt8)", "Tuple(`\u65e5\u672c` UInt8, `a b` String)", "Nested(`caf\u00e9` UInt8, plain String)", "Tuple(`a b` UInt8, `c\\`d` String)", "Tuple(a Tuple(b UInt8, c Array(String)), d Date)",
	"Nested(a UInt8, b String)", "Nested(a UInt8, b Nested(c String, d UInt8))",
	"SimpleAggregateFunction(sum, UInt64)", "SimpleAggregateFunction(anyLast, Nullable(String))",
	"Variant(String, UInt64)", "Variant(Array(String), Date, UInt8)", "Array(Variant(Int8, UInt8))", "Map(String, Variant(Float64, String))",
	"Variant(DateTime, DateTime64(3), Decimal(9, 2), FixedString(4), Tuple(String, UInt8))", "Tuple(a Variant(Int8, UInt8), b Enum8('x' = 1))",
	"Dynamic", "Dynamic(max_types=0)", "Dynamic(max_types=254)", "Array(Dynamic)", "Map(String, Dynamic)",
	"JSON", "JSON(max_dynamic_types=4)", "JSON(max_dynamic_paths=0)", "JSON(max_dynamic_types=4, max_dynamic_paths=8)",
	"JSON(a UInt8, b String)", "JSON(`1` UInt8, A UInt8, _x UInt8, `a b` UInt8, `a.b` UInt8, `a.c` UInt8, a1 UInt8)",
	"JSON(max_dynamic_types=3, max_dynamic_paths=10, `a.b` UInt32, z Array(String), SKIP `a.z`, SKIP c, SKIP REGEXP 'x, y')",
	"JSON(SKIP REGEXP 'a\\\\.b', SKIP REGEXP 'b', SKIP REGEXP 'it\\'s')", "JSON(a Dynamic, b JSON, c Variant(String, UInt8))",
	"JSON(skipped UInt8)", "JSON(SKIP UInt8, SKIP skipped)", "JSON(`skip` UInt8)",
	// Patterns in the order of what they are, not of how they are printed.
	`JSON(SKIP REGEXP '^tmp', SKIP REGEXP '^tmp$')`, `JSON(SKIP REGEXP '\'a', SKIP REGEXP '0a')`, `JSON(SKIP REGEXP '')`,
	`JSON(SKIP REGEXP '', SKIP REGEXP 'a')`, `JSON(SKIP REGEXP 'a', SKIP REGEXP 'a')`, `JSON(SKIP REGEXP 'aZ', SKIP REGEXP 'a\\b')`,
	"Array(JSON(a UInt8))", "Tuple(a JSON, b Dynamic)", "QBit(BFloat16, 1)", "QBit(Float32, 16)", "QBit(Float64, 9)",
}

func TestNativeSkipper_PrintedSpellingsAreWalked(t *testing.T) {
	for _, name := range nativePrintedTypes {
		if _, walked := NativeTypeLayout(name); !walked {
			t.Errorf("%q is not walked", name)
		}
	}
}

// The keys of a LowCardinality column are as many as its rows. More keys
// than rows would be bytes ClickHouse does not read as this block, fewer a
// layout that goes on; neither is walked, at the top of a column or inside
// another type.
func TestNativeSkipper_LowCardinalityKeysMustMatchTheRows(t *testing.T) {
	// The values of a LowCardinality(String) column after its key version:
	// flags, a dictionary of one empty string, then the keys.
	values := func(keys uint64) []byte {
		return cat(le64(1<<9), le64(1), []byte{0}, le64(keys), make([]byte, keys))
	}
	column := func(keys uint64) []byte { return append(le64(1), values(keys)...) }
	for name, tc := range map[string]struct {
		typeName string
		rows     int
		values   []byte
	}{
		"more keys than rows":       {"LowCardinality(String)", 1, column(500)},
		"one key more":              {"LowCardinality(String)", 3, column(4)},
		"fewer keys than rows":      {"LowCardinality(String)", 3, column(2)},
		"no key":                    {"LowCardinality(String)", 1, column(0)},
		"inside an array":           {"Array(LowCardinality(String))", 1, cat(le64(1), le64(2), values(3))},
		"inside a variant":          {"Variant(LowCardinality(String), UInt8)", 2, cat(le64(0), le64(1), []byte{0, 0}, le64(1<<9), le64(1), []byte{0}, le64(3), make([]byte, 3))},
		"inside a tuple, elsewhere": {"Tuple(a LowCardinality(String), b UInt8)", 1, cat(column(2), []byte{1})},
	} {
		t.Run(name, func(t *testing.T) {
			for dirName, dir := range bothDirections {
				raw := cat(dataPrefix(dir), blockHeader(1, tc.rows, tc.typeName), tc.values, make([]byte, 600))
				pkt, err := boundsCodec(dir, raw, proto.CompressionDisabled).ReadPacket()
				if !errors.Is(err, ErrMalformed) {
					t.Fatalf("%s: read %d bytes as a packet, err = %v; want ErrMalformed", dirName, len(pkt.Raw), err)
				}
			}
		})
	}
	requireExactFraming(t, "LowCardinality(String)", 3, column(3))
}

// The paths and patterns a JSON type leaves out are counted against the
// bound on a column's type like its typed paths: a name is as long as its
// sender likes.
func TestNativeSkipper_JSONSkipListsAreCountedAgainstTheTypeBound(t *testing.T) {
	list := func(item string, n int) string {
		var b strings.Builder
		b.WriteString("JSON(")
		for i := 0; i < n; i++ {
			if i > 0 {
				b.WriteString(", ")
			}
			fmt.Fprintf(&b, item, i)
		}
		b.WriteString(")")
		return b.String()
	}
	for name, item := range map[string]string{"paths": "SKIP p%06d", "patterns": "SKIP REGEXP 'p%06d'"} {
		// The JSON itself is one node.
		if _, walked := NativeTypeLayout(list(item, maxNativeTypeNodes-1)); !walked {
			t.Errorf("%s: a list at the bound is not walked", name)
		}
		over := list(item, maxNativeTypeNodes)
		if _, walked := NativeTypeLayout(over); walked {
			t.Errorf("%s: a list past the bound is walked", name)
		}
		raw := cat(dataPrefix(DirFromClient), blockHeader(1, 1, over), make([]byte, 64))
		if _, err := boundsCodec(DirFromClient, raw, proto.CompressionDisabled).ReadPacket(); !errors.Is(err, ErrPacketTooLarge) {
			t.Errorf("%s: err = %v, want ErrPacketTooLarge", name, err)
		}
	}
}

// The name of a type that a Dynamic column lists, and the length before it,
// are bytes of the block and are charged to its budget.
func TestNativeSkipper_DynamicTypeNamesAreChargedToTheBudget(t *testing.T) {
	structure := cat(le64(3), uvarint(2), []byte{5, 'U', 'I', 'n', 't', '8', 6, 'S', 't', 'r', 'i', 'n', 'g'})
	walk := func(budget uint64) (uint64, error) {
		s := nativeSkipper{r: proto.NewReader(bytes.NewReader(structure)), budget: budget}
		t := &nativeType{kind: nativeDynamic}
		err := s.prefix(t)
		return s.budget, err
	}
	if left, err := walk(uint64(len(structure))); err != nil || left != 0 {
		t.Fatalf("a budget of the structure's size: %d left, err = %v", left, err)
	}
	for budget := uint64(0); budget < uint64(len(structure)); budget++ {
		if _, err := walk(budget); !errors.Is(err, ErrPacketTooLarge) {
			t.Fatalf("a budget of %d of %d bytes: err = %v, want ErrPacketTooLarge", budget, len(structure), err)
		}
	}
}

// Every length and count in the walk is taken in its shortest encoding only:
// each byte read is a byte charged, and a longer encoding of the same number
// is malformed whatever the budget.
func TestNativeSkipper_LengthsAreTakenInTheirShortestEncodingOnly(t *testing.T) {
	// The length 5 of "UInt8" in two bytes instead of one.
	long := cat(le64(3), []byte{1}, []byte{0x85, 0x00}, []byte("UInt8"))
	short := cat(le64(3), []byte{1}, []byte{0x05}, []byte("UInt8"))
	walk := func(structure []byte, budget uint64) error {
		s := nativeSkipper{r: proto.NewReader(bytes.NewReader(structure)), budget: budget}
		return s.prefix(&nativeType{kind: nativeDynamic})
	}
	if err := walk(short, uint64(len(short))); err != nil {
		t.Fatalf("the shortest encoding: %v", err)
	}
	// A budget that fits the shortest form only, and one that fits both.
	for _, budget := range []uint64{uint64(len(short)), uint64(len(long)), 1 << 20} {
		if err := walk(long, budget); err == nil {
			t.Fatalf("a length in two bytes under a budget of %d was read", budget)
		}
	}
	if err := walk(long, 1<<20); !errors.Is(err, ErrMalformed) {
		t.Fatalf("a length in two bytes: err = %v, want ErrMalformed", err)
	}

	for name, tc := range map[string]struct {
		typeName string
		values   []byte
	}{
		"string length":          {"String", []byte{0x81, 0x00, 'x'}},
		"string length of zero":  {"String", []byte{0x80, 0x00}},
		"dynamic type count":     {"Dynamic", cat(le64(3), []byte{0x81, 0x00, 5}, []byte("UInt8"), []byte{1})},
		"older dynamic limit":    {"Dynamic", cat(le64(1), []byte{0xa0, 0x00}, []byte{0}, le64(0), []byte{255})},
		"json path count":        {"JSON", cat(le64(3), []byte{0x80, 0x00})},
		"json path name length":  {"JSON", cat(le64(3), []byte{1}, []byte{0x81, 0x00, 'a'}, le64(3), []byte{0}, []byte{0})},
		"a length of ten bytes":  {"String", cat(bytes.Repeat([]byte{0x80}, 9), []byte{0x01}, make([]byte, 16))},
		"a length past 64 bits":  {"String", cat(bytes.Repeat([]byte{0xff}, 9), []byte{0x02})},
		"a length that goes on":  {"String", bytes.Repeat([]byte{0xff}, 16)},
		"inside an array":        {"Array(String)", cat(le64(1), []byte{0x81, 0x00, 'x'})},
		"low cardinality string": {"LowCardinality(String)", cat(le64(1), le64(1<<9), le64(1), []byte{0x80, 0x00}, le64(1), []byte{0})},
	} {
		t.Run(name, func(t *testing.T) {
			for dirName, dir := range bothDirections {
				raw := cat(dataPrefix(dir), blockHeader(1, 1, tc.typeName), tc.values, make([]byte, 64))
				_, err := boundsCodec(dir, raw, proto.CompressionDisabled).ReadPacket()
				if name == "a length of ten bytes" {
					// The largest number there is, in its shortest form: too
					// large for any block, not malformed.
					if !errors.Is(err, ErrPacketTooLarge) {
						t.Fatalf("%s: err = %v, want ErrPacketTooLarge", dirName, err)
					}
					continue
				}
				if !errors.Is(err, ErrMalformed) {
					t.Fatalf("%s: err = %v, want ErrMalformed", dirName, err)
				}
			}
		})
	}
}
