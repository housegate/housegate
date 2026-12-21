package chproto

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"runtime"
	"sync"

	"github.com/go-faster/city"
	"github.com/klauspost/compress/zstd"
	"github.com/pierrec/lz4/v4"
)

// ClickHouse compression method bytes (CompressionMethodByte).
const (
	compressionMethodNone = 0x02
	compressionMethodLZ4  = 0x82
	compressionMethodZSTD = 0x90

	// A ZSTD block needs a 3-byte header and at least one content byte (an
	// RLE block) and decodes to at most 128 KiB, which bounds what a payload
	// of a given size can produce.
	zstdMinBlockBytes  = 4
	zstdMaxBlockOutput = 128 << 10
	// zstdMinFrameHeader is magic (4) + frame header descriptor (1) + at
	// least one window/content-size byte.
	zstdMinFrameHeader = 6

	// lz4MaxExpansion bounds how far one LZ4 block can expand: a match
	// token encodes at most 255 bytes per input byte. A frame declaring a
	// larger decompressed size than its payload can produce is malformed.
	lz4MaxExpansion = 255

	// frameReadChunk is how much of a frame payload is buffered ahead of
	// the bytes actually received.
	frameReadChunk = 64 << 10
)

var (
	clientZstdOnce sync.Once
	clientZstd     *zstd.Decoder
	clientZstdErr  error
)

// clientZstdDecoder is shared by every frame reader. DecodeAll is safe
// for concurrent use. WithDecodeAllCapLimit stops a frame from decoding past
// the capacity of its destination, which clientFrameReader sizes to the
// decompressed length the frame declares, so a frame lying about its size
// cannot make the decoder grow its output.
func clientZstdDecoder() (*zstd.Decoder, error) {
	clientZstdOnce.Do(func() {
		clientZstd, clientZstdErr = zstd.NewReader(nil,
			zstd.WithDecoderConcurrency(runtime.GOMAXPROCS(0)),
			zstd.WithDecoderLowmem(true),
			zstd.WithDecoderMaxMemory(maxCompressedFrameDataBytes),
			zstd.WithDecodeAllCapLimit(true),
		)
	})
	return clientZstd, clientZstdErr
}

// clientFrameReader decodes ClickHouse compression frames sent by a client or
// by an upstream. It replaces ch-go's compress.Reader, because frames are
// untrusted in both directions: ch-go allocates the payload and decompressed sizes a header
// declares before reading anything, and its ZSTD path decodes the whole
// stream before comparing the result with the declared size. Here the
// payload buffer grows only with bytes actually received, LZ4 output is
// fixed at the declared size (which must be one the payload could produce),
// ZSTD output is capped at the declared size, and the checksum is verified
// before anything is decompressed.
//
// Like compress.Reader, one Read never returns bytes from two frames.
type clientFrameReader struct {
	src  io.Reader
	data []byte
	pos  int
}

func newClientFrameReader(src io.Reader) *clientFrameReader {
	return &clientFrameReader{src: src}
}

func (r *clientFrameReader) Read(p []byte) (int, error) {
	if r.pos >= len(r.data) {
		if err := r.next(); err != nil {
			return 0, err
		}
	}
	n := copy(p, r.data[r.pos:])
	r.pos += n
	return n, nil
}

func (r *clientFrameReader) next() error {
	var header [compressedFrameHeaderBytes]byte
	if _, err := io.ReadFull(r.src, header[:]); err != nil {
		if errors.Is(err, io.EOF) {
			return io.EOF
		}
		return fmt.Errorf("compressed frame header: %w", err)
	}
	compressedSize := uint64(binary.LittleEndian.Uint32(header[17:21]))
	dataSize := uint64(binary.LittleEndian.Uint32(header[21:25]))
	if compressedSize < compressedFrameMethodBytes {
		return fmt.Errorf("%w: compressed frame size %d is smaller than its header", ErrMalformed, compressedSize)
	}
	payloadSize := compressedSize - compressedFrameMethodBytes
	if payloadSize > maxCompressedFrameDataBytes {
		return fmt.Errorf("%w: compressed frame payload %d exceeds %d bytes", ErrPacketTooLarge, payloadSize, maxCompressedFrameDataBytes)
	}
	if dataSize > maxCompressedFrameDataBytes {
		return fmt.Errorf("%w: compressed frame declares %d decompressed bytes, at most %d allowed", ErrPacketTooLarge, dataSize, maxCompressedFrameDataBytes)
	}
	if dataSize == 0 {
		return fmt.Errorf("%w: compressed frame declares no decompressed bytes", ErrMalformed)
	}

	// The checksum covers the method byte, both sizes and the payload.
	var block bytes.Buffer
	block.Grow(compressedFrameMethodBytes + int(min(payloadSize, frameReadChunk)))
	block.Write(header[16:])
	if _, err := io.CopyN(&block, r.src, int64(payloadSize)); err != nil {
		if errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
		return fmt.Errorf("compressed frame payload: %w", err)
	}
	sum := city.CH128(block.Bytes())
	if sum.Low != binary.LittleEndian.Uint64(header[0:8]) || sum.High != binary.LittleEndian.Uint64(header[8:16]) {
		return fmt.Errorf("%w: compressed frame checksum mismatch", ErrMalformed)
	}
	payload := block.Bytes()[compressedFrameMethodBytes:]

	var out []byte
	switch header[16] {
	case compressionMethodLZ4:
		if dataSize > payloadSize*lz4MaxExpansion+16 {
			return fmt.Errorf("%w: LZ4 frame declares %d bytes from a %d-byte payload", ErrMalformed, dataSize, payloadSize)
		}
		out = make([]byte, dataSize)
		n, err := lz4.UncompressBlock(payload, out)
		if err != nil {
			return fmt.Errorf("%w: LZ4 frame: %v", ErrMalformed, err)
		}
		if uint64(n) != dataSize {
			return fmt.Errorf("%w: LZ4 frame decoded %d bytes, header declares %d", ErrMalformed, n, dataSize)
		}
	case compressionMethodZSTD:
		// Validate the ZSTD frame header before sizing anything from the
		// ClickHouse header: a payload that is not a ZSTD frame, or whose
		// own content size disagrees with the declared size, allocates
		// nothing.
		var zh zstd.Header
		if err := zh.Decode(payload); err != nil {
			return fmt.Errorf("%w: ZSTD frame header: %v", ErrMalformed, err)
		}
		if zh.Skippable {
			return fmt.Errorf("%w: ZSTD skippable frame", ErrMalformed)
		}
		if zh.HasFCS && zh.FrameContentSize != dataSize {
			return fmt.Errorf("%w: ZSTD frame content size %d, header declares %d", ErrMalformed, zh.FrameContentSize, dataSize)
		}
		// The output buffer below is sized from dataSize, so dataSize must
		// be one the payload can actually produce: every ZSTD block costs at
		// least zstdMinBlockBytes and yields at most zstdMaxBlockOutput.
		if dataSize > zstdMaxOutput(payloadSize) {
			return fmt.Errorf("%w: ZSTD frame declares %d bytes from a %d-byte payload", ErrMalformed, dataSize, payloadSize)
		}
		dec, err := clientZstdDecoder()
		if err != nil {
			return fmt.Errorf("zstd decoder: %w", err)
		}
		out, err = dec.DecodeAll(payload, make([]byte, 0, dataSize))
		if err != nil {
			return fmt.Errorf("%w: ZSTD frame: %v", ErrMalformed, err)
		}
		if uint64(len(out)) != dataSize {
			return fmt.Errorf("%w: ZSTD frame decoded %d bytes, header declares %d", ErrMalformed, len(out), dataSize)
		}
	case compressionMethodNone:
		if payloadSize != dataSize {
			return fmt.Errorf("%w: uncompressed frame carries %d bytes, header declares %d", ErrMalformed, payloadSize, dataSize)
		}
		out = append([]byte(nil), payload...)
	default:
		return fmt.Errorf("%w: compression method 0x%02x is not supported", ErrMalformed, header[16])
	}
	r.data, r.pos = out, 0
	return nil
}

// zstdMaxOutput is the most a ZSTD payload of payloadSize bytes can decode to:
// whatever follows the frame header is at best a run of minimal RLE blocks.
func zstdMaxOutput(payloadSize uint64) uint64 {
	if payloadSize < zstdMinFrameHeader+zstdMinBlockBytes {
		return 0
	}
	return (payloadSize - zstdMinFrameHeader) / zstdMinBlockBytes * zstdMaxBlockOutput
}
