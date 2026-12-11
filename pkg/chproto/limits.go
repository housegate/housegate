package chproto

import (
	"errors"
	"fmt"

	"github.com/ClickHouse/ch-go/proto"
)

// Bounds on what an untrusted client may make Housegate allocate while it
// frames a packet. Every client packet is read before the query it belongs
// to is authenticated, so these limits are what keeps an anonymous peer from
// exhausting the process's memory.
const (
	// DefaultMaxClientControlPacketBytes caps the on-wire size of every
	// client packet other than Data and Scalar (Hello, Query,
	// TablesStatusRequest, ...). A Query carries its SQL text, which may
	// embed inline INSERT data, so the limit is generous; it exists to
	// bound memory, not to police query size.
	DefaultMaxClientControlPacketBytes = 64 << 20

	// MaxQuerySettings and MaxQueryParameters cap the entries one Query
	// may carry. Each entry is a Go struct of a few dozen bytes, so an
	// uncapped list of tiny entries amplifies a packet many times over.
	MaxQuerySettings   = 1 << 16
	MaxQueryParameters = 1 << 16

	// maxAddendumBytes caps the client's addendum (quota key and two short
	// chunked-mode strings).
	maxAddendumBytes = 64 << 10

	// maxCompressedFrameDataBytes caps the decompressed size one
	// compression frame may declare. It matches ch-go's own decoder limit,
	// stated here so a dependency change cannot silently widen it.
	maxCompressedFrameDataBytes = 128 << 20

	// compressedFrameHeaderBytes is checksum (16) + method (1) +
	// compressed size (4) + decompressed size (4).
	compressedFrameHeaderBytes = 25
	compressedFrameMethodBytes = 9
)

// ErrClientDataRefused is returned when a client Data or Scalar packet that
// carries rows arrives while no admitted query can consume it.
var ErrClientDataRefused = errors.New("chproto: client data refused outside an admitted query")

// readStrBounded reads a length-prefixed string, refusing a declared length
// above max before allocating anything for it. proto.Reader.Str allocates the
// declared length up front, so a few bytes claiming a multi-gigabyte string
// would otherwise allocate it before any byte limit could stop the read.
func readStrBounded(r *proto.Reader, max int) (string, error) {
	n, err := r.StrLen()
	if err != nil {
		return "", err
	}
	if n > max {
		return "", fmt.Errorf("%w: string declares %d bytes, at most %d allowed", ErrPacketTooLarge, n, max)
	}
	if n == 0 {
		return "", nil
	}
	buf := make([]byte, n)
	if err := r.ReadFull(buf); err != nil {
		return "", err
	}
	return string(buf), nil
}

// fixedStrLimit is a string budget for decoders that have no codec capture to
// measure against.
func fixedStrLimit(n int) func() int { return func() int { return n } }

// remaining returns how many more bytes the capture accepts, or fallback when
// no limit is set.
func (c *captureByteReader) remaining(fallback int) int {
	if !c.limited {
		return fallback
	}
	left := c.limit - len(c.cap)
	if left < 0 {
		return 0
	}
	return left
}

// strLimit is the string budget for reads through c.r: whatever the active
// packet limit leaves, or the control-packet cap when no limit is set.
func (c *Codec) strLimit() int {
	return c.cap.remaining(DefaultMaxClientControlPacketBytes)
}

// str reads a bounded string through the codec's capture reader.
func (c *Codec) str() (string, error) {
	return readStrBounded(c.r, c.strLimit())
}

// isClientDataPacket reports whether a client packet type carries a Native
// block (Data or Scalar) rather than a control message.
func isClientDataPacket(typeVar uint64) bool {
	return typeVar == uint64(proto.ClientCodeData) || typeVar == uint64(ClientScalar)
}
