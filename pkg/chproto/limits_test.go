package chproto

import (
	"bytes"
	"encoding/binary"
	"errors"
	"runtime"
	"testing"

	chcompress "github.com/ClickHouse/ch-go/compress"
	"github.com/ClickHouse/ch-go/proto"
	"github.com/go-faster/city"
)

// The tests in this file pin the client-side read limits that keep an
// unauthenticated peer from exhausting Housegate's memory (housegate audit
// F-57e7d522cc, X-6bb983c4a1, F-4938a8064c).

const limitsTestRev = 54460 // carries query parameters (FeatureParameters)

func clientCodec(raw []byte) *Codec {
	c := NewCodec(&readerWriter{r: bytes.NewBuffer(append([]byte(nil), raw...)), w: &bytes.Buffer{}}, DirFromClient)
	c.SetRevision(limitsTestRev)
	return c
}

func encodeClientQuery(q *Query) []byte {
	var b proto.Buffer
	EncodeQuery(&b, q, limitsTestRev)
	return append([]byte(nil), b.Buf...)
}

func TestReadPacket_QueryOverControlLimitFailsClosed(t *testing.T) {
	raw := encodeClientQuery(&Query{ID: "q", Body: string(bytes.Repeat([]byte("x"), 4096))})
	c := clientCodec(raw)
	c.SetMaxClientControlPacketBytes(1024)

	_, err := c.ReadPacket(uint64(proto.ClientCodeQuery))
	if !errors.Is(err, ErrPacketTooLarge) {
		t.Fatalf("err = %v, want ErrPacketTooLarge", err)
	}
	// An over-limit packet was not read in full, so the relay must not
	// treat it as a decode failure it may splice around.
	if errors.Is(err, ErrDecode) {
		t.Fatalf("err = %v must not be ErrDecode", err)
	}
}

func TestReadPacket_QueryWithinControlLimitDecodes(t *testing.T) {
	raw := encodeClientQuery(&Query{ID: "q", Body: "SELECT 1"})
	pkt, err := clientCodec(raw).ReadPacket(uint64(proto.ClientCodeQuery))
	if err != nil {
		t.Fatalf("ReadPacket: %v", err)
	}
	if q := pkt.Decoded.(*Query); q.Body != "SELECT 1" {
		t.Fatalf("Body = %q", q.Body)
	}
}

// A few bytes declaring a huge string must be refused from the declared
// length, before anything of that size is allocated.
func TestReadPacket_QueryDeclaringHugeStringIsRefused(t *testing.T) {
	var b proto.Buffer
	b.PutUVarInt(uint64(proto.ClientCodeQuery))
	b.PutUVarInt(1 << 40) // query id length
	_, err := clientCodec(b.Buf).ReadPacket(uint64(proto.ClientCodeQuery))
	if !errors.Is(err, ErrPacketTooLarge) {
		t.Fatalf("err = %v, want ErrPacketTooLarge", err)
	}
}

func TestReadPacket_QuerySettingsCountIsCapped(t *testing.T) {
	q := &Query{ID: "q", Body: "SELECT 1"}
	for i := 0; i <= MaxQuerySettings; i++ {
		q.Settings = append(q.Settings, Setting{Key: "k", Value: "v"})
	}
	_, err := clientCodec(encodeClientQuery(q)).ReadPacket(uint64(proto.ClientCodeQuery))
	if !errors.Is(err, ErrPacketTooLarge) {
		t.Fatalf("err = %v, want ErrPacketTooLarge", err)
	}
}

func TestReadPacket_QueryParametersCountIsCapped(t *testing.T) {
	q := &Query{ID: "q", Body: "SELECT 1"}
	for i := 0; i <= MaxQueryParameters; i++ {
		q.Parameters = append(q.Parameters, proto.Parameter{Key: "p", Value: "'v'"})
	}
	_, err := clientCodec(encodeClientQuery(q)).ReadPacket(uint64(proto.ClientCodeQuery))
	if !errors.Is(err, ErrPacketTooLarge) {
		t.Fatalf("err = %v, want ErrPacketTooLarge", err)
	}
}

func TestReadPacket_QuerySettingsAndParametersRoundTrip(t *testing.T) {
	q := &Query{
		ID:         "q",
		Body:       "SELECT {p:UInt8}",
		Settings:   []Setting{{Key: "max_threads", Value: "4", Important: true}, {Key: "SQL_x", Value: "'v'", Custom: true}},
		Parameters: []proto.Parameter{{Key: "p", Value: "'1'"}},
	}
	pkt, err := clientCodec(encodeClientQuery(q)).ReadPacket(uint64(proto.ClientCodeQuery))
	if err != nil {
		t.Fatalf("ReadPacket: %v", err)
	}
	got := pkt.Decoded.(*Query)
	if len(got.Settings) != 2 || got.Settings[0] != q.Settings[0] || got.Settings[1] != q.Settings[1] {
		t.Fatalf("Settings = %+v, want %+v", got.Settings, q.Settings)
	}
	if len(got.Parameters) != 1 || got.Parameters[0] != q.Parameters[0] {
		t.Fatalf("Parameters = %+v, want %+v", got.Parameters, q.Parameters)
	}
}

func TestReadPacket_HelloDeclaringHugeStringIsRefused(t *testing.T) {
	var b proto.Buffer
	b.PutUVarInt(uint64(proto.ClientCodeHello))
	b.PutString("client")
	b.PutInt(1)
	b.PutInt(0)
	b.PutInt(limitsTestRev)
	b.PutString("default")
	b.PutUVarInt(1 << 40) // user length
	_, err := clientCodec(b.Buf).ReadPacket(uint64(proto.ClientCodeHello))
	if !errors.Is(err, ErrPacketTooLarge) {
		t.Fatalf("err = %v, want ErrPacketTooLarge", err)
	}
}

func TestReadPacket_HelloStillDecodes(t *testing.T) {
	var b proto.Buffer
	(&proto.ClientHello{Name: "client", Major: 1, Minor: 2, ProtocolVersion: limitsTestRev, Database: "db", User: "u", Password: "p"}).Encode(&b)
	pkt, err := clientCodec(b.Buf).ReadPacket(uint64(proto.ClientCodeHello))
	if err != nil {
		t.Fatalf("ReadPacket: %v", err)
	}
	h := pkt.Decoded.(*ClientHello)
	if h.Name != "client" || h.Database != "db" || h.User != "u" || h.Password != "p" || h.ProtocolVersion != limitsTestRev {
		t.Fatalf("hello = %+v", h)
	}
}

func TestNegotiateAddendum_RefusesOversizedQuotaKey(t *testing.T) {
	var b proto.Buffer
	b.PutString(string(bytes.Repeat([]byte("k"), maxAddendumBytes+1)))
	c := clientCodec(b.Buf)
	c.SetRevision(RevisionMinAddendum)
	if _, err := c.NegotiateAddendum(AddendumOpts{}); !errors.Is(err, ErrPacketTooLarge) {
		t.Fatalf("err = %v, want ErrPacketTooLarge", err)
	}
}

// A compressed frame header declaring more than the per-frame cap is refused
// before the decompressor allocates for it, in every read mode.
func TestReadPacket_CompressedFrameDeclaringHugeSizeIsRefused(t *testing.T) {
	frame := make([]byte, compressedFrameHeaderBytes)
	frame[16] = 0x82 // LZ4
	binary.LittleEndian.PutUint32(frame[17:21], compressedFrameMethodBytes)
	binary.LittleEndian.PutUint32(frame[21:25], maxCompressedFrameDataBytes+1)
	raw := append(buildCompressedDataPrefix(), frame...)

	c := clientCodec(raw)
	c.SetCompression(proto.CompressionEnabled)
	if _, err := c.ReadPacket(); !errors.Is(err, ErrPacketTooLarge) {
		t.Fatalf("err = %v, want ErrPacketTooLarge", err)
	}
}

// Outside an admitted query a compression bomb is held to the small
// decompressed budget, however few bytes it takes on the wire.
func TestReadPacketRefusingData_HoldsDecompressedBudget(t *testing.T) {
	values := make(proto.ColUInt8, 2<<20) // 2 MiB of zeros, a few KiB compressed
	payload := buildNativeBlockPayload(t, limitsTestRev, values)
	raw := append(buildCompressedDataPrefix(), buildCompressedFrame(t, payload, chcompress.LZ4)...)
	if len(raw) > 64<<10 {
		t.Fatalf("test frame is %d bytes on the wire; expected a small bomb", len(raw))
	}

	c := clientCodec(raw)
	c.SetCompression(proto.CompressionEnabled)
	if _, err := c.ReadPacketRefusingData(1 << 20); !errors.Is(err, ErrPacketTooLarge) {
		t.Fatalf("err = %v, want ErrPacketTooLarge", err)
	}

	// The same packet is still accepted for an admitted query.
	c = clientCodec(raw)
	c.SetCompression(proto.CompressionEnabled)
	if _, err := c.ReadPacket(); err != nil {
		t.Fatalf("ReadPacket for an admitted query: %v", err)
	}
}

func TestReadPacketRefusingData_RefusesRowsAcceptsEmptyMarker(t *testing.T) {
	c := clientCodec(buildNamedClientDataPacket(t, "", 3))
	c.SetCompression(proto.CompressionDisabled)
	if _, err := c.ReadPacketRefusingData(1 << 20); !errors.Is(err, ErrClientDataRefused) {
		t.Fatalf("uncompressed rows: err = %v, want ErrClientDataRefused", err)
	}

	values := make(proto.ColUInt8, 3)
	compressed := append(buildCompressedDataPrefix(), buildCompressedFrame(t, buildNativeBlockPayload(t, limitsTestRev, values), chcompress.LZ4)...)
	c = clientCodec(compressed)
	c.SetCompression(proto.CompressionEnabled)
	if _, err := c.ReadPacketRefusingData(1 << 20); !errors.Is(err, ErrClientDataRefused) {
		t.Fatalf("compressed rows: err = %v, want ErrClientDataRefused", err)
	}

	empty := buildEmptyUncompressedDataPacket(t)
	c = clientCodec(empty)
	c.SetCompression(proto.CompressionDisabled)
	pkt, err := c.ReadPacketRefusingData(1 << 20)
	if err != nil {
		t.Fatalf("empty marker: %v", err)
	}
	if !bytes.Equal(pkt.Raw, empty) {
		t.Fatalf("empty marker Raw = %x, want %x", pkt.Raw, empty)
	}

	var emptyPayload proto.Buffer
	(proto.BlockInfo{BucketNum: -1}).Encode(&emptyPayload)
	emptyPayload.PutUVarInt(0)
	emptyPayload.PutUVarInt(0)
	compressedEmpty := append(buildCompressedDataPrefix(), buildCompressedFrame(t, emptyPayload.Buf, chcompress.LZ4)...)
	c = clientCodec(compressedEmpty)
	c.SetCompression(proto.CompressionEnabled)
	if _, err := c.ReadPacketRefusingData(1 << 20); err != nil {
		t.Fatalf("compressed empty marker: %v", err)
	}
}

func TestReadPacketWithDataLimit_CoversScalar(t *testing.T) {
	raw := buildNamedClientDataPacket(t, "scalar", 64)
	raw[0] = byte(ClientScalar)
	c := clientCodec(raw)
	c.SetCompression(proto.CompressionDisabled)
	if _, err := c.ReadPacketWithDataLimit(16); !errors.Is(err, ErrPacketTooLarge) {
		t.Fatalf("err = %v, want ErrPacketTooLarge", err)
	}
}

// zstdFrame builds a ClickHouse ZSTD frame whose header declares dataSize,
// whatever the payload really decodes to.
func zstdFrame(t *testing.T, plain []byte, dataSize uint32) []byte {
	t.Helper()
	frame := buildCompressedFrame(t, plain, chcompress.ZSTD)
	binary.LittleEndian.PutUint32(frame[21:25], dataSize)
	sum := city.CH128(frame[16:])
	binary.LittleEndian.PutUint64(frame[0:8], sum.Low)
	binary.LittleEndian.PutUint64(frame[8:16], sum.High)
	return frame
}

// A ZSTD frame that understates its decompressed size must not decode past
// the size it declares (agy review of F-57e7d522cc).
func TestReadPacket_ZstdFrameUnderstatingItsSizeIsRefused(t *testing.T) {
	values := make(proto.ColUInt8, 8<<20)
	payload := buildNativeBlockPayload(t, limitsTestRev, values)
	raw := append(buildCompressedDataPrefix(), zstdFrame(t, payload, 16)...)

	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	c := clientCodec(raw)
	c.SetCompression(proto.CompressionEnabled)
	if _, err := c.ReadPacket(); err == nil {
		t.Fatal("frame decoding past its declared size was accepted")
	}
	runtime.ReadMemStats(&after)
	if grew := after.TotalAlloc - before.TotalAlloc; grew > 4<<20 {
		t.Fatalf("decoding a lying frame allocated %d bytes", grew)
	}
}

func TestReadPacket_ZstdFrameDecodes(t *testing.T) {
	values := make(proto.ColUInt8, 300)
	payload := buildNativeBlockPayload(t, limitsTestRev, values)
	raw := append(buildCompressedDataPrefix(), buildCompressedFrame(t, payload, chcompress.ZSTD)...)
	c := clientCodec(raw)
	c.SetCompression(proto.CompressionEnabled)
	pkt, err := c.ReadPacket()
	if err != nil {
		t.Fatalf("ReadPacket: %v", err)
	}
	if !bytes.Equal(pkt.Raw, raw) {
		t.Fatal("Raw differs from the wire bytes")
	}
}

func TestReadPacket_Lz4FrameOverstatingItsSizeIsRefused(t *testing.T) {
	payload := buildNativeBlockPayload(t, limitsTestRev, make(proto.ColUInt8, 16))
	frame := buildCompressedFrame(t, payload, chcompress.LZ4)
	binary.LittleEndian.PutUint32(frame[21:25], 100<<20)
	sum := city.CH128(frame[16:])
	binary.LittleEndian.PutUint64(frame[0:8], sum.Low)
	binary.LittleEndian.PutUint64(frame[8:16], sum.High)
	c := clientCodec(append(buildCompressedDataPrefix(), frame...))
	c.SetCompression(proto.CompressionEnabled)
	if _, err := c.ReadPacket(); !errors.Is(err, ErrMalformed) {
		t.Fatalf("err = %v, want ErrMalformed", err)
	}
}

func TestReadPacket_CompressedFrameChecksumIsVerified(t *testing.T) {
	payload := buildNativeBlockPayload(t, limitsTestRev, make(proto.ColUInt8, 16))
	frame := buildCompressedFrame(t, payload, chcompress.LZ4)
	frame[0] ^= 0xff
	c := clientCodec(append(buildCompressedDataPrefix(), frame...))
	c.SetCompression(proto.CompressionEnabled)
	if _, err := c.ReadPacket(); !errors.Is(err, ErrMalformed) {
		t.Fatalf("err = %v, want ErrMalformed", err)
	}
}

// A frame whose payload does not fit the packet limit is refused from its
// header, before its payload is buffered.
func TestReadPacketRefusingData_FramePayloadOverLimitIsRefused(t *testing.T) {
	frame := make([]byte, compressedFrameHeaderBytes)
	frame[16] = compressionMethodLZ4
	binary.LittleEndian.PutUint32(frame[17:21], 64<<20+compressedFrameMethodBytes)
	binary.LittleEndian.PutUint32(frame[21:25], 16)
	c := clientCodec(append(buildCompressedDataPrefix(), frame...))
	c.SetCompression(proto.CompressionEnabled)
	if _, err := c.ReadPacketRefusingData(1 << 20); !errors.Is(err, ErrPacketTooLarge) {
		t.Fatalf("err = %v, want ErrPacketTooLarge", err)
	}
}

// A declared string length within the limit costs memory only as its bytes
// arrive.
func TestReadPacket_DeclaredStringGrowsWithReceivedBytes(t *testing.T) {
	var b proto.Buffer
	b.PutUVarInt(uint64(proto.ClientCodeQuery))
	b.PutUVarInt(60 << 20) // query id declared 60 MiB, then the stream ends

	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	if _, err := clientCodec(b.Buf).ReadPacket(uint64(proto.ClientCodeQuery)); err == nil {
		t.Fatal("truncated query decoded")
	}
	runtime.ReadMemStats(&after)
	if grew := after.TotalAlloc - before.TotalAlloc; grew > 1<<20 {
		t.Fatalf("a 60 MiB declaration with no data allocated %d bytes", grew)
	}
}

func TestReadPacket_HelloOverItsLimitIsRefused(t *testing.T) {
	var b proto.Buffer
	(&proto.ClientHello{Name: "client", ProtocolVersion: limitsTestRev, Password: string(bytes.Repeat([]byte("p"), maxClientHelloBytes))}).Encode(&b)
	if _, err := clientCodec(b.Buf).ReadPacket(uint64(proto.ClientCodeHello)); !errors.Is(err, ErrPacketTooLarge) {
		t.Fatalf("err = %v, want ErrPacketTooLarge", err)
	}
}

func TestReadPacketRefusingData_RefusesScalarAndColumnOnlyBlocks(t *testing.T) {
	scalar := buildEmptyUncompressedDataPacket(t)
	scalar[0] = byte(ClientScalar)
	c := clientCodec(scalar)
	if _, err := c.ReadPacketRefusingData(1 << 20); !errors.Is(err, ErrClientDataRefused) {
		t.Fatalf("Scalar: err = %v, want ErrClientDataRefused", err)
	}

	c = clientCodec(buildNamedClientDataPacket(t, "", 0))
	if _, err := c.ReadPacketRefusingData(1 << 20); !errors.Is(err, ErrClientDataRefused) {
		t.Fatalf("zero-row block with columns: err = %v, want ErrClientDataRefused", err)
	}
}

// A ZSTD frame whose payload is not a ZSTD frame, or whose own content size
// disagrees with the declared size, is refused before anything is sized from
// the declared size (agy review round 2).
func TestReadPacket_ZstdFrameHeaderIsValidatedFirst(t *testing.T) {
	garbage := []byte{compressionMethodZSTD, 0, 0, 0, 0, 0, 0, 0, 0, 0x42}
	binary.LittleEndian.PutUint32(garbage[1:5], 10)
	binary.LittleEndian.PutUint32(garbage[5:9], maxCompressedFrameDataBytes)
	sum := city.CH128(garbage)
	frame := make([]byte, 16, 16+len(garbage))
	binary.LittleEndian.PutUint64(frame[0:8], sum.Low)
	binary.LittleEndian.PutUint64(frame[8:16], sum.High)
	frame = append(frame, garbage...)

	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	c := clientCodec(append(buildCompressedDataPrefix(), frame...))
	c.SetCompression(proto.CompressionEnabled)
	if _, err := c.ReadPacket(); !errors.Is(err, ErrMalformed) {
		t.Fatalf("garbage ZSTD payload: err = %v, want ErrMalformed", err)
	}
	runtime.ReadMemStats(&after)
	if grew := after.TotalAlloc - before.TotalAlloc; grew > 4<<20 {
		t.Fatalf("a 10-byte ZSTD frame declaring 128 MiB allocated %d bytes", grew)
	}

	payload := buildNativeBlockPayload(t, limitsTestRev, make(proto.ColUInt8, 300))
	mismatch := zstdFrame(t, payload, uint32(len(payload))+1)
	c = clientCodec(append(buildCompressedDataPrefix(), mismatch...))
	c.SetCompression(proto.CompressionEnabled)
	if _, err := c.ReadPacket(); !errors.Is(err, ErrMalformed) {
		t.Fatalf("content size mismatch: err = %v, want ErrMalformed", err)
	}
}

func TestDataLimitDecompressedBudget(t *testing.T) {
	if got := dataLimitDecompressedBudget(1 << 20); got != 1<<30 {
		t.Fatalf("1 MiB wire limit: budget %d, want the 1 GiB floor", got)
	}
	if got := dataLimitDecompressedBudget(64 << 20); got != 4<<30 {
		t.Fatalf("64 MiB wire limit: budget %d, want 4 GiB", got)
	}
	if got := dataLimitDecompressedBudget(1 << 62); got != 16<<30 {
		t.Fatalf("huge wire limit: budget %d, want the 16 GiB ceiling", got)
	}
}

// zstdHeaderOnlyFrame wraps a bare ZSTD payload in a ClickHouse ZSTD frame
// declaring dataSize, with a valid checksum.
func zstdHeaderOnlyFrame(payload []byte, dataSize uint32) []byte {
	block := []byte{compressionMethodZSTD, 0, 0, 0, 0, 0, 0, 0, 0}
	binary.LittleEndian.PutUint32(block[1:5], uint32(compressedFrameMethodBytes+len(payload)))
	binary.LittleEndian.PutUint32(block[5:9], dataSize)
	block = append(block, payload...)
	sum := city.CH128(block)
	frame := make([]byte, 16, 16+len(block))
	binary.LittleEndian.PutUint64(frame[0:8], sum.Low)
	binary.LittleEndian.PutUint64(frame[8:16], sum.High)
	return append(frame, block...)
}

// A valid but tiny ZSTD header cannot claim more output than its payload
// could produce, so it allocates nothing sized from the claim (agy review
// round 3).
func TestReadPacket_TinyZstdHeaderCannotClaimLargeOutput(t *testing.T) {
	for name, payload := range map[string][]byte{
		"no content size":       {0x28, 0xB5, 0x2F, 0xFD, 0x00, 0x00},
		"matching content size": {0x28, 0xB5, 0x2F, 0xFD, 0x80, 0x00, 0x00, 0x00, 0x00, 0x08},
		"skippable frame":       {0x50, 0x2A, 0x4D, 0x18, 0x00, 0x00, 0x00, 0x00},
	} {
		t.Run(name, func(t *testing.T) {
			raw := append(buildCompressedDataPrefix(), zstdHeaderOnlyFrame(payload, 128<<20)...)
			var before, after runtime.MemStats
			runtime.GC()
			runtime.ReadMemStats(&before)
			c := clientCodec(raw)
			c.SetCompression(proto.CompressionEnabled)
			if _, err := c.ReadPacket(); !errors.Is(err, ErrMalformed) {
				t.Fatalf("err = %v, want ErrMalformed", err)
			}
			runtime.ReadMemStats(&after)
			if grew := after.TotalAlloc - before.TotalAlloc; grew > 1<<20 {
				t.Fatalf("a %d-byte ZSTD payload claiming 128 MiB allocated %d bytes", len(payload), grew)
			}
		})
	}
}

// Highly compressible legitimate data stays within the ZSTD expansion bound.
func TestReadPacket_HighlyCompressibleZstdDecodes(t *testing.T) {
	payload := buildNativeBlockPayload(t, limitsTestRev, make(proto.ColUInt8, 16<<20))
	raw := append(buildCompressedDataPrefix(), buildCompressedFrame(t, payload, chcompress.ZSTD)...)
	c := clientCodec(raw)
	c.SetCompression(proto.CompressionEnabled)
	if _, err := c.ReadPacket(); err != nil {
		t.Fatalf("ReadPacket: %v", err)
	}
}

func TestZstdMaxOutput(t *testing.T) {
	for _, tc := range []struct{ payload, want uint64 }{
		{6, 0},            // header only: no block, no output
		{9, 0},            // header and a truncated block
		{10, 128 << 10},   // header and one RLE block
		{4102, 128 << 20}, // header and 1024 RLE blocks
	} {
		if got := zstdMaxOutput(tc.payload); got != tc.want {
			t.Errorf("zstdMaxOutput(%d) = %d, want %d", tc.payload, got, tc.want)
		}
	}
}

// Where only one packet type is legitimate (the ClientHello that opens a
// connection), any other type is refused before its body is read, so an
// unexpected Data block never reaches the Native decoder.
func TestReadExpectedPacket_RefusesOtherTypesBeforeTheBody(t *testing.T) {
	var b proto.Buffer
	b.PutUVarInt(uint64(proto.ClientCodeData))
	b.PutString("")
	(proto.BlockInfo{BucketNum: -1}).Encode(&b)
	b.PutUVarInt(1)       // columns
	b.PutUVarInt(1 << 26) // rows: a decoder would size buffers from this
	c := clientCodec(b.Buf)
	pkt, err := c.ReadExpectedPacket(uint64(proto.ClientCodeHello))
	if !errors.Is(err, ErrMalformed) {
		t.Fatalf("err = %v, want ErrMalformed", err)
	}
	if pkt == nil || pkt.RawLen != 1 {
		t.Fatalf("read past the packet type: %+v", pkt)
	}

	var hello proto.Buffer
	(&proto.ClientHello{Name: "c", ProtocolVersion: limitsTestRev}).Encode(&hello)
	if _, err := clientCodec(hello.Buf).ReadExpectedPacket(uint64(proto.ClientCodeHello)); err != nil {
		t.Fatalf("ClientHello: %v", err)
	}
}
