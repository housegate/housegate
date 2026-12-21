package chproto

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"testing"

	chcompress "github.com/ClickHouse/ch-go/compress"
	"github.com/ClickHouse/ch-go/proto"
	"github.com/go-faster/city"
)

// The tests in this file pin the bounds on the work and the memory one Data
// packet can cost while Housegate frames it, in both directions.

// storedFrame wraps payload in an uncompressed (method None) compression
// frame with a valid checksum.
func storedFrame(payload []byte) []byte {
	frame := make([]byte, compressedFrameHeaderBytes, compressedFrameHeaderBytes+len(payload))
	frame[16] = compressionMethodNone
	binary.LittleEndian.PutUint32(frame[17:21], uint32(compressedFrameMethodBytes+len(payload)))
	binary.LittleEndian.PutUint32(frame[21:25], uint32(len(payload)))
	frame = append(frame, payload...)
	sum := city.CH128(frame[16:])
	binary.LittleEndian.PutUint64(frame[0:8], sum.Low)
	binary.LittleEndian.PutUint64(frame[8:16], sum.High)
	return frame
}

// dataPrefix is the uncompressed head of a Data packet: the packet code of
// the direction and an empty block name.
func dataPrefix(dir Direction) []byte {
	code := uint64(proto.ClientCodeData)
	if dir == DirToUpstream {
		code = uint64(proto.ServerCodeData)
	}
	var b proto.Buffer
	b.PutUVarInt(code)
	b.PutString("")
	return append([]byte(nil), b.Buf...)
}

func boundsCodec(dir Direction, raw []byte, compression proto.Compression) *Codec {
	c := NewCodec(&readerWriter{r: bytes.NewBuffer(append([]byte(nil), raw...)), w: &bytes.Buffer{}}, dir)
	c.SetRevision(limitsTestRev)
	c.SetCompression(compression)
	return c
}

// blockHeader is a Native block up to and including the header of its first
// column: BlockInfo, the column and row counts, then the column's name and
// type. The column's values are the caller's to append.
func blockHeader(columns, rows int, typeName string) []byte {
	var b proto.Buffer
	(proto.BlockInfo{BucketNum: -1}).Encode(&b)
	b.PutUVarInt(uint64(columns))
	b.PutUVarInt(uint64(rows))
	b.PutString("c")
	b.PutString(typeName)
	if proto.FeatureCustomSerialization.In(limitsTestRev) {
		b.PutBool(false)
	}
	return append([]byte(nil), b.Buf...)
}

// allocatedBy returns the bytes fn allocated, whether or not they were freed.
func allocatedBy(fn func()) uint64 {
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	fn()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

var bothDirections = map[string]Direction{"from client": DirFromClient, "from upstream": DirToUpstream}

// A block cut into one compression frame per byte is framed in work linear in
// its size: the frame sizes are recorded as the headers pass, not found again
// by scanning everything captured so far on every read.
func TestReadPacket_OneFramePerByteIsFramedInLinearWork(t *testing.T) {
	const rows = 40_000
	for name, dir := range bothDirections {
		t.Run(name, func(t *testing.T) {
			raw := append(dataPrefix(dir), storedFrame(blockHeader(1, rows, "UInt8"))...)
			for i := 0; i < rows; i++ {
				raw = append(raw, storedFrame([]byte{byte(i)})...)
			}
			var (
				pkt *Packet
				err error
			)
			grew := allocatedBy(func() {
				pkt, err = boundsCodec(dir, raw, proto.CompressionEnabled).ReadPacket()
			})
			if err != nil {
				t.Fatalf("ReadPacket: %v", err)
			}
			if !bytes.Equal(pkt.Raw, raw) {
				t.Fatal("Raw differs from the wire bytes")
			}
			if limit := uint64(64 << 20); grew > limit {
				t.Fatalf("framing %d one-byte frames (%d wire bytes) allocated %d bytes, want at most %d", rows, len(raw), grew, limit)
			}
		})
	}
}

// One megabyte of one-byte frames that repeat BlockInfo field 1 for ever,
// sent as the input of a query that was refused, is refused after a handful
// of fields and costs neither quadratic work nor memory.
func TestReadPacketRefusingData_RepeatedBlockInfoFieldInTinyFramesIsRefused(t *testing.T) {
	const packetBytes = 1 << 20
	raw := dataPrefix(DirFromClient)
	for i := 0; len(raw)+compressedFrameHeaderBytes+1 <= packetBytes; i++ {
		raw = append(raw, storedFrame([]byte{byte(1 - i%2)})...) // 0x01, 0x00, 0x01, ...
	}
	var err error
	grew := allocatedBy(func() {
		_, err = boundsCodec(DirFromClient, raw, proto.CompressionEnabled).ReadPacketRefusingData(packetBytes)
	})
	if !errors.Is(err, ErrMalformed) {
		t.Fatalf("err = %v, want ErrMalformed", err)
	}
	if limit := uint64(8 << 20); grew > limit {
		t.Fatalf("refusing the packet allocated %d bytes, want at most %d", grew, limit)
	}
}

// A BlockInfo carries each of its three fields at most once; one that repeats
// a field without end is refused, compressed or not, in both directions and
// by the standalone inspection of a client packet.
func TestBlockInfoWithRepeatedFieldsIsRefused(t *testing.T) {
	info := bytes.Repeat([]byte{0x01, 0x00}, maxBlockInfoFields+1)
	info = append(info, 0x00, 0x00, 0x00) // end of BlockInfo, no columns, no rows
	for name, dir := range bothDirections {
		t.Run(name, func(t *testing.T) {
			plain := append(dataPrefix(dir), info...)
			if _, err := boundsCodec(dir, plain, proto.CompressionDisabled).ReadPacket(); !errors.Is(err, ErrMalformed) {
				t.Fatalf("uncompressed: err = %v, want ErrMalformed", err)
			}
			for _, method := range []chcompress.Method{chcompress.None, chcompress.LZ4, chcompress.ZSTD} {
				framed := append(dataPrefix(dir), buildCompressedFrame(t, info, method)...)
				if _, err := boundsCodec(dir, framed, proto.CompressionEnabled).ReadPacket(); !errors.Is(err, ErrMalformed) {
					t.Fatalf("compressed with %v: err = %v, want ErrMalformed", method, err)
				}
			}
		})
	}
	if _, err := InspectClientDataPacket(append(dataPrefix(DirFromClient), info...), proto.CompressionDisabled); !errors.Is(err, ErrMalformed) {
		t.Fatalf("InspectClientDataPacket: err = %v, want ErrMalformed", err)
	}
}

// The three fields ClickHouse writes, each once, still decode.
func TestBlockInfoWithEveryFieldDecodes(t *testing.T) {
	var b proto.Buffer
	b.PutUVarInt(1)
	b.PutBool(true)
	b.PutUVarInt(2)
	b.PutInt32(7)
	b.PutUVarInt(3)
	b.PutUVarInt(2)
	b.PutInt32(1)
	b.PutInt32(2)
	b.PutUVarInt(0)
	info, _, err := decodeBlockInfoCompat(proto.NewReader(bytes.NewReader(b.Buf)))
	if err != nil {
		t.Fatalf("decodeBlockInfoCompat: %v", err)
	}
	if !info.Overflows || info.BucketNum != 7 || len(info.OutOfOrderBuckets) != 2 {
		t.Fatalf("info = %+v", info)
	}
}

// A packet may not be cut into more compression frames than the cap.
func TestReadPacket_FrameCountIsCapped(t *testing.T) {
	c := boundsCodec(DirToUpstream, nil, proto.CompressionEnabled)
	r := &compressedCaptureReader{codec: c, maxDecompressed: c.decompressedLimit()}
	binary.LittleEndian.PutUint32(r.header[17:21], compressedFrameMethodBytes+1)
	binary.LittleEndian.PutUint32(r.header[21:25], 1)
	for i := 0; i < maxCompressedFramesPerPacket; i++ {
		if err := r.admitFrameHeader(); err != nil {
			t.Fatalf("frame %d: %v", i, err)
		}
	}
	if err := r.admitFrameHeader(); !errors.Is(err, ErrPacketTooLarge) {
		t.Fatalf("frame past the cap: err = %v, want ErrPacketTooLarge", err)
	}
}

// Frames from an upstream are decoded by the same bounded decoder as frames
// from a client: a ZSTD frame that understates its decompressed size is not
// decoded past the size it declares.
func TestReadPacket_UpstreamZstdFrameUnderstatingItsSizeIsRefused(t *testing.T) {
	payload := buildNativeBlockPayload(t, limitsTestRev, make(proto.ColUInt8, 32<<20))
	raw := append(dataPrefix(DirToUpstream), zstdFrame(t, payload, 16)...)
	if len(raw) > 64<<10 {
		t.Fatalf("test frame is %d bytes on the wire; expected a small one", len(raw))
	}
	var err error
	grew := allocatedBy(func() {
		_, err = boundsCodec(DirToUpstream, raw, proto.CompressionEnabled).ReadPacket()
	})
	if !errors.Is(err, ErrMalformed) {
		t.Fatalf("err = %v, want ErrMalformed", err)
	}
	if limit := uint64(4 << 20); grew > limit {
		t.Fatalf("decoding a %d-byte lying frame allocated %d bytes, want at most %d", len(raw), grew, limit)
	}
}

// The same holds for a packet that arrives in a transport chunk.
func TestReadPacket_ChunkedUpstreamZstdFrameUnderstatingItsSizeIsRefused(t *testing.T) {
	payload := buildNativeBlockPayload(t, limitsTestRev, make(proto.ColUInt8, 32<<20))
	packet := append(dataPrefix(DirToUpstream), zstdFrame(t, payload, 16)...)
	var wire bytes.Buffer
	w := NewChunkedWriter(&wire, true)
	if _, err := w.Write(packet); err != nil {
		t.Fatalf("chunk write: %v", err)
	}
	c := boundsCodec(DirToUpstream, wire.Bytes(), proto.CompressionEnabled)
	c.chunkedR.Enable()
	grew := allocatedBy(func() {
		// The chunk boundary frames a Data packet whatever its body holds, so
		// the read succeeds; the body must still not be inflated.
		if _, err := c.ReadPacket(); err != nil {
			t.Errorf("ReadPacket: %v", err)
		}
	})
	if limit := uint64(4 << 20); grew > limit {
		t.Fatalf("decoding a %d-byte lying frame allocated %d bytes, want at most %d", len(packet), grew, limit)
	}
}

// A read without a limit of its own gets the default cap on what the frames
// of one packet may declare together, in both directions.
func TestReadPacket_DefaultDecompressedCap(t *testing.T) {
	for name, dir := range bothDirections {
		t.Run(name, func(t *testing.T) {
			c := boundsCodec(dir, nil, proto.CompressionEnabled)
			r := c.newCompressedCaptureReader().frames.raw
			if r.maxDecompressed != defaultMaxPacketDecompressedBytes {
				t.Fatalf("maxDecompressed = %d, want the default %d", r.maxDecompressed, uint64(defaultMaxPacketDecompressedBytes))
			}
			binary.LittleEndian.PutUint32(r.header[17:21], compressedFrameMethodBytes+16)
			binary.LittleEndian.PutUint32(r.header[21:25], maxCompressedFrameDataBytes)
			for i := 0; i < defaultMaxPacketDecompressedBytes/maxCompressedFrameDataBytes; i++ {
				if err := r.admitFrameHeader(); err != nil {
					t.Fatalf("frame %d within the cap: %v", i, err)
				}
			}
			binary.LittleEndian.PutUint32(r.header[21:25], 1)
			if err := r.admitFrameHeader(); !errors.Is(err, ErrPacketTooLarge) {
				t.Fatalf("frame past the cap: err = %v, want ErrPacketTooLarge", err)
			}
		})
	}
}

// A large, legitimate result block in several LZ4 and ZSTD frames passes in
// both directions.
func TestReadPacket_LargeMultiFrameBlockPasses(t *testing.T) {
	values := make(proto.ColUInt8, 48<<20)
	for i := range values {
		values[i] = byte(i >> 12)
	}
	payload := buildNativeBlockPayload(t, limitsTestRev, values)
	for name, dir := range bothDirections {
		t.Run(name, func(t *testing.T) {
			raw := dataPrefix(dir)
			for i, method := range []chcompress.Method{chcompress.LZ4, chcompress.ZSTD, chcompress.None, chcompress.LZ4HC} {
				part := payload[i*len(payload)/4 : (i+1)*len(payload)/4]
				raw = append(raw, buildCompressedFrame(t, part, method)...)
			}
			pkt, err := boundsCodec(dir, raw, proto.CompressionEnabled).ReadPacket()
			if err != nil {
				t.Fatalf("ReadPacket: %v", err)
			}
			if !bytes.Equal(pkt.Raw, raw) {
				t.Fatal("Raw differs from the wire bytes")
			}
		})
	}
}

// A block header of a few bytes that declares more rows than the packet can
// still carry is refused before a column buffer is sized from it.
func TestReadPacket_BlockDeclaringMoreThanThePacketCanHoldIsRefused(t *testing.T) {
	const maxRows = 100_000_000 // the most rows ch-go's block decoder accepts
	for _, tc := range []struct {
		name     string
		rows     int
		typeName string
	}{
		{"wide integers", maxRows, "UInt128"},
		{"fixed strings", maxRows, "FixedString(16)"},
		{"one huge fixed string", 1, "FixedString(2147483648)"},
		{"nullable", maxRows, "Nullable(UInt128)"},
		{"tuple of many elements", maxRows / 10, "Tuple(" + strings.TrimSuffix(strings.Repeat("UInt64, ", 16), ", ") + ")"},
		{"named tuple", maxRows, "Tuple(a UInt64, b Nullable(DateTime64(3, 'UTC')))"},
	} {
		header := blockHeader(1, tc.rows, tc.typeName)
		for dirName, dir := range bothDirections {
			for _, compressed := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/%s/compressed=%v", tc.name, dirName, compressed), func(t *testing.T) {
					raw, compression := append(dataPrefix(dir), header...), proto.CompressionDisabled
					if compressed {
						raw, compression = append(dataPrefix(dir), buildCompressedFrame(t, header, chcompress.LZ4)...), proto.CompressionEnabled
					}
					if len(raw) > 256 {
						t.Fatalf("packet is %d bytes; expected a tiny one", len(raw))
					}
					var err error
					grew := allocatedBy(func() {
						_, err = boundsCodec(dir, raw, compression).ReadPacket()
					})
					if limit := uint64(1 << 20); grew > limit {
						t.Errorf("a %d-byte packet allocated %d bytes, want at most %d", len(raw), grew, limit)
					}
					// The packet is refused where a column declares more than
					// its budget has left, or where its bytes end; either
					// way before anything is sized from the declaration.
					if err == nil {
						t.Fatal("a packet that ends before its rows was accepted")
					}
				})
			}
		}
	}
}

// Under a wire limit the bytes left in the packet are the budget: a block
// that declares more than the limit leaves room for is refused, one that fits
// exactly is read.
func TestReadPacketWithDataLimit_BlockIsHeldToTheBytesLeft(t *testing.T) {
	bomb := append(dataPrefix(DirFromClient), blockHeader(1, 100_000_000, "UInt8")...)
	var err error
	grew := allocatedBy(func() {
		_, err = boundsCodec(DirFromClient, bomb, proto.CompressionDisabled).ReadPacketWithDataLimit(1 << 20)
	})
	if limit := uint64(1 << 20); grew > limit {
		t.Errorf("a %d-byte packet allocated %d bytes, want at most %d", len(bomb), grew, limit)
	}
	if !errors.Is(err, ErrPacketTooLarge) {
		t.Fatalf("err = %v, want ErrPacketTooLarge", err)
	}

	bomb[0] = byte(ClientScalar)
	if _, err := boundsCodec(DirFromClient, bomb, proto.CompressionDisabled).ReadPacketWithLimit(1 << 20); !errors.Is(err, ErrPacketTooLarge) {
		t.Fatalf("Scalar under a packet limit: err = %v, want ErrPacketTooLarge", err)
	}

	fits := append(dataPrefix(DirFromClient), blockHeader(1, 1000, "UInt64")...)
	fits = append(fits, make([]byte, 8*1000)...)
	if _, err := boundsCodec(DirFromClient, fits, proto.CompressionDisabled).ReadPacketWithDataLimit(uint64(len(fits))); err != nil {
		t.Fatalf("block filling its limit exactly: %v", err)
	}
	if _, err := boundsCodec(DirFromClient, fits, proto.CompressionDisabled).ReadPacketWithDataLimit(uint64(len(fits) - 1)); !errors.Is(err, ErrPacketTooLarge) {
		t.Fatalf("block one byte over its limit: err = %v, want ErrPacketTooLarge", err)
	}
}

// A column count that the packet cannot hold is refused as well.
func TestReadPacket_BlockDeclaringMoreColumnsThanThePacketCanHoldIsRefused(t *testing.T) {
	raw := append(dataPrefix(DirFromClient), blockHeader(1_000_000, 1, "UInt8")...)
	if _, err := boundsCodec(DirFromClient, raw, proto.CompressionDisabled).ReadPacketWithDataLimit(1 << 20); !errors.Is(err, ErrPacketTooLarge) {
		t.Fatalf("err = %v, want ErrPacketTooLarge", err)
	}
}

// A block of each of these types, in ClickHouse's own layout, is accepted
// when the wire limit leaves no byte to spare.
func TestReadPacketWithDataLimit_ExactlyFittingBlocksOfManyTypesPass(t *testing.T) {
	const rows = 3
	u64 := func(n int) []byte { return make([]byte, 8*n) }
	for typeName, values := range map[string][]byte{
		"UInt8":                     make([]byte, rows),
		"Int256":                    make([]byte, 32*rows),
		"DateTime64(3, 'UTC')":      u64(rows),
		"Decimal(38, 4)":            make([]byte, 16*rows),
		"UUID":                      make([]byte, 16*rows),
		"Enum8('a' = 0)":            make([]byte, rows),
		"FixedString(5)":            make([]byte, 5*rows),
		"String":                    make([]byte, rows), // three empty strings
		"Nullable(UInt32)":          make([]byte, rows+4*rows),
		"Array(UInt8)":              u64(rows), // three empty arrays
		"Map(String, UInt8)":        u64(rows), // three empty maps
		"Tuple(UInt8, UInt8)":       make([]byte, 2*rows),
		"Tuple(a UInt64, b String)": make([]byte, 8*rows+rows),
		"Nothing":                   make([]byte, rows),
		"Nullable(Nothing)":         make([]byte, 2*rows),
	} {
		t.Run(typeName, func(t *testing.T) {
			raw := append(dataPrefix(DirFromClient), blockHeader(1, rows, typeName)...)
			raw = append(raw, values...)
			pkt, err := boundsCodec(DirFromClient, raw, proto.CompressionDisabled).ReadPacketWithDataLimit(uint64(len(raw)))
			if err != nil {
				t.Fatalf("ReadPacketWithDataLimit: %v", err)
			}
			if !bytes.Equal(pkt.Raw, raw) {
				t.Fatal("Raw differs from the wire bytes")
			}
		})
	}
}

// An array offset that no packet could back is refused, not handed to a
// decoder as a number of elements.
func TestReadPacket_ArrayOffsetOutOfRangeIsRefused(t *testing.T) {
	for name, dir := range bothDirections {
		t.Run(name, func(t *testing.T) {
			raw := append(dataPrefix(dir), blockHeader(1, 1, "Array(UInt64)")...)
			raw = binary.LittleEndian.AppendUint64(raw, 1<<62) // the one row's end offset
			_, err := boundsCodec(dir, raw, proto.CompressionDisabled).ReadPacket()
			if !errors.Is(err, ErrPacketTooLarge) {
				t.Fatalf("err = %v, want ErrPacketTooLarge", err)
			}
		})
	}
	// Offsets are running totals and never go down.
	raw := cat(dataPrefix(DirFromClient), blockHeader(1, 2, "Array(UInt8)"), le64(2), le64(1), []byte{1, 2})
	if _, err := boundsCodec(DirFromClient, raw, proto.CompressionDisabled).ReadPacket(); !errors.Is(err, ErrMalformed) {
		t.Fatalf("decreasing offsets: err = %v, want ErrMalformed", err)
	}
}

func le64(v uint64) []byte { return binary.LittleEndian.AppendUint64(nil, v) }

func uvarint(v uint64) []byte { return binary.AppendUvarint(nil, v) }

func cat(parts ...[]byte) []byte { return bytes.Join(parts, nil) }

// A length, an offset or a count declared inside a column's values, or in
// the state a column writes before them, is not turned into memory: the
// values are walked and dropped, never materialised.
func TestReadPacket_LengthsDeclaredInsideAColumnAllocateNothing(t *testing.T) {
	const lowCardinalityKeysU8 = 1 << 9 // additional keys, UInt8 indexes
	for _, tc := range []struct {
		name, typeName string
		rows           int
		tail           []byte
	}{
		{"string length", "String", 1, uvarint(2 << 30)},
		{"array offset", "Array(UInt256)", 1, le64(1 << 26)},
		{"array of arrays", "Array(Array(UInt256))", 1, cat(le64(1), le64(1<<26))},
		{"map offset", "Map(UInt64, UInt256)", 1, le64(1 << 26)},
		{"nested offset", "Nested(a UInt256, b String)", 1, le64(1 << 26)},
		{"ring offset", "Ring", 1, le64(1 << 27)},
		{"low cardinality dictionary", "LowCardinality(UInt256)", 1, cat(le64(1), le64(lowCardinalityKeysU8), le64(1<<26))},
		{"low cardinality negative dictionary", "LowCardinality(UInt256)", 1, cat(le64(1), le64(lowCardinalityKeysU8), le64(1<<63))},
		{"low cardinality keys", "LowCardinality(String)", 1, cat(le64(1), le64(lowCardinalityKeysU8|3), le64(0), le64(1<<28))},
		{"dynamic type count", "Dynamic", 1, cat(le64(3), uvarint(1<<24))},
		{"deprecated dynamic type count", "Dynamic", 1, cat(le64(1), uvarint(32), uvarint(1<<24))},
		{"json path count", "JSON", 1, cat(le64(3), uvarint(1<<24))},
		{"deprecated json path count", "JSON", 1, cat(le64(0), uvarint(1024), uvarint(1<<24))},
		{"variant of wide values", "Variant(String, UInt256)", 50_000_000, le64(0)},
	} {
		header := append(blockHeader(1, tc.rows, tc.typeName), tc.tail...)
		for dirName, dir := range bothDirections {
			for _, compressed := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/%s/compressed=%v", tc.name, dirName, compressed), func(t *testing.T) {
					raw, compression := append(dataPrefix(dir), header...), proto.CompressionDisabled
					if compressed {
						raw, compression = append(dataPrefix(dir), buildCompressedFrame(t, header, chcompress.LZ4)...), proto.CompressionEnabled
					}
					if len(raw) > 128 {
						t.Fatalf("packet is %d bytes; expected a tiny one", len(raw))
					}
					var err error
					grew := allocatedBy(func() {
						_, err = boundsCodec(dir, raw, compression).ReadPacket()
					})
					if limit := uint64(1 << 20); grew > limit {
						t.Errorf("a %d-byte packet allocated %d bytes, want at most %d", len(raw), grew, limit)
					}
					if err == nil {
						t.Fatal("a packet that ends inside a declared length was accepted")
					}
				})
			}
		}
	}
}

// A block header that declares many rows of a type costs no memory either,
// whatever the type holds per row once decoded.
func TestReadPacket_RowsOfWideTypesAllocateNothing(t *testing.T) {
	for _, tc := range []struct {
		typeName string
		rows     int
	}{
		{"QBit(Float32, 1024)", 500_000},
		{"SimpleAggregateFunction(any, FixedString(100))", 20_000_000},
		{"Decimal(76, 10)", 100_000_000},
		{"Point", 100_000_000},
		{"Time64(3)", 100_000_000},
		{"Time", 100_000_000},
		{"IntervalDay", 100_000_000},
		{"BFloat16", 100_000_000},
		{"String", 100_000_000},
		{"Nullable(String)", 100_000_000},
		{"Array(String)", 100_000_000},
		{"Tuple(a String, b Point)", 50_000_000},
	} {
		header := blockHeader(1, tc.rows, tc.typeName)
		for dirName, dir := range bothDirections {
			t.Run(tc.typeName+"/"+dirName, func(t *testing.T) {
				raw := append(dataPrefix(dir), header...)
				var err error
				grew := allocatedBy(func() {
					_, err = boundsCodec(dir, raw, proto.CompressionDisabled).ReadPacket()
				})
				if limit := uint64(1 << 20); grew > limit {
					t.Errorf("a %d-byte packet allocated %d bytes, want at most %d", len(raw), grew, limit)
				}
				if err == nil {
					t.Fatal("a packet that ends before its rows was accepted")
				}
			})
		}
	}
}

// The decompressed limit of a read holds for a compressed packet from an
// upstream as it does for one from a client.
func TestReadPacketWithLimit_HoldsUpstreamFramesToTheLimit(t *testing.T) {
	payload := buildNativeBlockPayload(t, limitsTestRev, make(proto.ColUInt8, 2<<20))
	raw := append(dataPrefix(DirToUpstream), buildCompressedFrame(t, payload, chcompress.ZSTD)...)
	if len(raw) > 4<<10 {
		t.Fatalf("test frame is %d bytes on the wire; expected a small one", len(raw))
	}
	if _, err := boundsCodec(DirToUpstream, raw, proto.CompressionEnabled).ReadPacketWithLimit(1 << 20); !errors.Is(err, ErrPacketTooLarge) {
		t.Fatalf("2 MiB of frames under a 1 MiB limit: err = %v, want ErrPacketTooLarge", err)
	}
	if _, err := boundsCodec(DirToUpstream, raw, proto.CompressionEnabled).ReadPacketWithLimit(4 << 20); err != nil {
		t.Fatalf("2 MiB of frames under a 4 MiB limit: %v", err)
	}
	if _, err := boundsCodec(DirToUpstream, raw, proto.CompressionEnabled).ReadPacket(); err != nil {
		t.Fatalf("a read without a limit: %v", err)
	}
}

// A read that expects an empty marker holds the frames to its own allowance,
// not to the budget of a read that expects a payload; a small block with
// rows is still framed, for the caller to refuse by what it is.
func TestReadPacketWithDataLimits_HoldsFramesToTheCallersLimit(t *testing.T) {
	const allowance = 4 << 10
	bomb := append(dataPrefix(DirFromClient), buildCompressedFrame(t, buildNativeBlockPayload(t, limitsTestRev, make(proto.ColUInt8, 2<<20)), chcompress.ZSTD)...)
	if len(bomb) > allowance {
		t.Fatalf("test frame is %d bytes on the wire; expected it within the allowance", len(bomb))
	}
	if _, err := boundsCodec(DirFromClient, bomb, proto.CompressionEnabled).ReadPacketWithDataLimits(allowance, allowance); !errors.Is(err, ErrPacketTooLarge) {
		t.Fatalf("err = %v, want ErrPacketTooLarge", err)
	}
	// The same wire limit alone lets the packet inflate.
	if _, err := boundsCodec(DirFromClient, bomb, proto.CompressionEnabled).ReadPacketWithDataLimit(allowance); err != nil {
		t.Fatalf("ReadPacketWithDataLimit: %v", err)
	}

	var marker proto.Buffer
	(proto.BlockInfo{BucketNum: -1}).Encode(&marker)
	marker.PutUVarInt(0)
	marker.PutUVarInt(0)
	for name, payload := range map[string][]byte{
		"empty marker":   marker.Buf,
		"block of a row": buildNativeBlockPayload(t, limitsTestRev, make(proto.ColUInt8, 1)),
	} {
		raw := append(dataPrefix(DirFromClient), buildCompressedFrame(t, payload, chcompress.LZ4)...)
		if _, err := boundsCodec(DirFromClient, raw, proto.CompressionEnabled).ReadPacketWithDataLimits(allowance, allowance); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
	}
}

// emptyFrame is a compression frame of the given method that declares no
// decompressed bytes, with a valid checksum.
func emptyFrame(method byte) []byte {
	frame := make([]byte, compressedFrameHeaderBytes)
	frame[16] = method
	binary.LittleEndian.PutUint32(frame[17:21], compressedFrameMethodBytes)
	sum := city.CH128(frame[16:])
	binary.LittleEndian.PutUint64(frame[0:8], sum.Low)
	binary.LittleEndian.PutUint64(frame[8:16], sum.High)
	return frame
}

// A frame that declares no decompressed bytes is malformed wherever it
// stands: no writer produces one, and it would shift the frame boundaries the
// reader keeps.
func TestReadPacket_EmptyCompressedFrameIsRefused(t *testing.T) {
	payload := buildNativeBlockPayload(t, limitsTestRev, make(proto.ColUInt8, 64))
	half := len(payload) / 2
	first, second := buildCompressedFrame(t, payload[:half], chcompress.LZ4), buildCompressedFrame(t, payload[half:], chcompress.LZ4)
	for dirName, dir := range bothDirections {
		if _, err := boundsCodec(dir, cat(dataPrefix(dir), first, second), proto.CompressionEnabled).ReadPacket(); err != nil {
			t.Fatalf("%s, no empty frame: %v", dirName, err)
		}
		for _, method := range []byte{compressionMethodNone, compressionMethodLZ4, compressionMethodZSTD} {
			empty := emptyFrame(method)
			for position, raw := range map[string][]byte{
				"first":  cat(dataPrefix(dir), empty, first, second),
				"middle": cat(dataPrefix(dir), first, empty, second),
				"last":   cat(dataPrefix(dir), first, second, empty),
				"many":   cat(dataPrefix(dir), first, bytes.Repeat(empty, 200), second),
			} {
				_, err := boundsCodec(dir, raw, proto.CompressionEnabled).ReadPacket()
				// A frame after the block's last byte belongs to the next
				// packet, where it is refused in its turn.
				if position == "last" {
					if err != nil {
						t.Fatalf("%s, method %#x, empty frame after the block: %v", dirName, method, err)
					}
					continue
				}
				if !errors.Is(err, ErrMalformed) {
					t.Fatalf("%s, method %#x, empty frame %s: err = %v, want ErrMalformed", dirName, method, position, err)
				}
			}
		}
	}
	if _, err := InspectClientDataPacket(cat(dataPrefix(DirFromClient), emptyFrame(compressionMethodNone), first, second), proto.CompressionEnabled); !errors.Is(err, ErrMalformed) {
		t.Fatalf("InspectClientDataPacket: err = %v, want ErrMalformed", err)
	}
}

// On a read without a wire limit, the capture of an uncompressed block is
// bounded from where the block begins, whatever part of the block the bytes
// belong to.
func TestReadPacket_UncompressedBlockCaptureIsBoundedWithoutAWireLimit(t *testing.T) {
	for name, dir := range bothDirections {
		c := boundsCodec(dir, append(dataPrefix(dir), 0, 0, 0), proto.CompressionDisabled)
		if _, err := c.ReadPacket(); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		// The block begins after the packet's type, before its name.
		if !c.cap.limited || c.cap.limit != 1+defaultMaxPacketDecompressedBytes {
			t.Fatalf("%s: capture limit = %d (set: %v), want the block's start plus the default", name, c.cap.limit, c.cap.limited)
		}
		// The limit belongs to that packet: the next one starts without it.
		c.cap.reset()
		if c.cap.limited {
			t.Fatalf("%s: the capture limit outlived its packet", name)
		}
	}
	// A wire limit of the read is kept.
	c := boundsCodec(DirFromClient, append(dataPrefix(DirFromClient), 0, 0, 0), proto.CompressionDisabled)
	if _, err := c.ReadPacketWithDataLimit(64); err != nil || c.cap.limit != 64 {
		t.Fatalf("under a wire limit: err = %v, capture limit = %d, want 64", err, c.cap.limit)
	}
}

// The name of a block keeps the limit of a string of its own, and its bytes
// count against what the block may take.
func TestReadPacket_BlockNameKeepsItsOwnLimitAndCountsInTheBlock(t *testing.T) {
	for dirName, dir := range bothDirections {
		code := dataPrefix(dir)[:1]
		// A name one byte over the limit is refused where it says so.
		tooLong := cat(code, uvarint(DefaultMaxClientControlPacketBytes+1), make([]byte, 64))
		if _, err := boundsCodec(dir, tooLong, proto.CompressionDisabled).ReadPacket(); !errors.Is(err, ErrPacketTooLarge) {
			t.Fatalf("%s, a name over the limit: err = %v, want ErrPacketTooLarge", dirName, err)
		}
		compressed := cat(code, uvarint(DefaultMaxClientControlPacketBytes+1), make([]byte, 64))
		if _, err := boundsCodec(dir, compressed, proto.CompressionEnabled).ReadPacket(); !errors.Is(err, ErrPacketTooLarge) {
			t.Fatalf("%s, compressed, a name over the limit: err = %v, want ErrPacketTooLarge", dirName, err)
		}

		// A name within it is read, and is part of the block's capture.
		name := bytes.Repeat([]byte{'n'}, 1000)
		raw := cat(code, uvarint(uint64(len(name))), name, []byte{0, 0, 0})
		c := boundsCodec(dir, raw, proto.CompressionDisabled)
		if _, err := c.ReadPacket(); err != nil {
			t.Fatalf("%s, a name of %d bytes: %v", dirName, len(name), err)
		}
		if left, want := c.cap.remaining(0), defaultMaxPacketDecompressedBytes-(len(raw)-1); left != want {
			t.Fatalf("%s: %d bytes are left for the block, want %d: the default less the name and the rest", dirName, left, want)
		}
	}
	// Under a wire limit larger than the limit of a string, the name still
	// has the smaller one.
	tooLong := cat(dataPrefix(DirFromClient)[:1], uvarint(DefaultMaxClientControlPacketBytes+1), make([]byte, 64))
	if _, err := boundsCodec(DirFromClient, tooLong, proto.CompressionDisabled).ReadPacketWithDataLimit(1 << 30); !errors.Is(err, ErrPacketTooLarge) {
		t.Fatalf("under a 1 GiB wire limit: err = %v, want ErrPacketTooLarge", err)
	}
}
