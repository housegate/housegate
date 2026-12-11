package chproto

import (
	"bytes"
	"encoding/binary"
	"errors"
	"testing"

	chcompress "github.com/ClickHouse/ch-go/compress"
	"github.com/ClickHouse/ch-go/proto"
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
