package chproto

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"strings"

	"github.com/ClickHouse/ch-go/proto"
)

// ClientDataInfo is what the framing of one client Data packet says about it:
// the block name (empty for the INSERT payload stream, non-empty for an
// external temporary table) and whether the block carries no columns and no
// rows. Callers that need to distinguish the payload stream from external
// tables must read BlockName; Empty alone cannot.
type ClientDataInfo struct {
	BlockName string
	Empty     bool
}

// InspectClientDataPacket decodes the framing of raw far enough to report the
// block name and emptiness without materialising any column data.
func InspectClientDataPacket(raw []byte, compression proto.Compression) (ClientDataInfo, error) {
	r := bytes.NewReader(raw)
	code, err := binary.ReadUvarint(r)
	if err != nil {
		return ClientDataInfo{}, fmt.Errorf("client data packet code: %w", err)
	}
	if code != uint64(proto.ClientCodeData) {
		return ClientDataInfo{}, fmt.Errorf("packet type %d is not ClientData", code)
	}
	nameLen, err := binary.ReadUvarint(r)
	if err != nil {
		return ClientDataInfo{}, fmt.Errorf("client data block name length: %w", err)
	}
	if nameLen > uint64(r.Len()) {
		return ClientDataInfo{}, fmt.Errorf("client data block name length %d exceeds remaining packet bytes %d", nameLen, r.Len())
	}
	name := make([]byte, nameLen)
	if _, err := io.ReadFull(r, name); err != nil {
		return ClientDataInfo{}, fmt.Errorf("client data block name: %w", err)
	}

	var body io.Reader = r
	if compression == proto.CompressionEnabled {
		body = newClientFrameReader(r)
	}
	pr := proto.NewReader(body)
	if _, _, err := decodeBlockInfoCompat(pr); err != nil {
		return ClientDataInfo{}, fmt.Errorf("client data BlockInfo: %w", err)
	}
	columns, err := pr.UVarInt()
	if err != nil {
		return ClientDataInfo{}, fmt.Errorf("client data columns: %w", err)
	}
	rows, err := pr.UVarInt()
	if err != nil {
		return ClientDataInfo{}, fmt.Errorf("client data rows: %w", err)
	}
	return ClientDataInfo{BlockName: string(name), Empty: columns == 0 && rows == 0}, nil
}

// ClientDataPacketIsEmpty reports whether raw is a protocol-level empty
// ClientData block. It deliberately ignores the block name: the ordinary
// (non-deferred) input path terminates on any empty block, which is the
// pre-existing behaviour. The signed deferred lane uses
// InspectClientDataPacket instead so it can refuse external tables.
func ClientDataPacketIsEmpty(raw []byte, compression proto.Compression) (bool, error) {
	info, err := InspectClientDataPacket(raw, compression)
	if err != nil {
		return false, err
	}
	return info.Empty, nil
}

// blockInfoCompat is a minimal representation of ClickHouse BlockInfo.
// It matches the on-wire field layout for ClickHouse 26.x which added field 3
// (out_of_order_buckets). We decode-and-discard (bytes are already captured by
// the tee); no re-encode is needed.
type blockInfoCompat struct {
	Overflows            bool
	BucketNum            int
	OutOfOrderBuckets    []int32
	HasOutOfOrderBuckets bool
}

// decodeBlockInfoCompat reads a BlockInfo from r using the compat decoder that
// handles the optional field 3 added in ClickHouse 26.x. Bytes are consumed
// from the proto.Reader (which is tee-backed), so the tee captures them.
// Returns the number of bytes consumed for the caller to Advance the tee cursor.
//
// ClickHouse writes each field at most once. The decoder still takes a field
// that repeats, but only maxBlockInfoFields of them: a BlockInfo that never
// reaches its end sentinel must not keep the reader busy for a whole packet.
func decodeBlockInfoCompat(r *proto.Reader) (*blockInfoCompat, int, error) {
	info := &blockInfoCompat{BucketNum: -1}
	consumed := 0
	for fields := 0; ; fields++ {
		f, err := r.UVarInt()
		if err != nil {
			return nil, consumed, fmt.Errorf("BlockInfo field id: %w", err)
		}
		consumed += uvarintEncLen(f)
		if f != 0 && fields == maxBlockInfoFields {
			return nil, consumed, fmt.Errorf("%w: BlockInfo has more than %d fields", ErrMalformed, maxBlockInfoFields)
		}
		switch f {
		case 0: // end sentinel
			return info, consumed, nil
		case 1: // is_overflows (bool = 1 byte)
			v, err := r.Bool()
			if err != nil {
				return nil, consumed, fmt.Errorf("BlockInfo overflows: %w", err)
			}
			info.Overflows = v
			consumed++ // bool = 1 byte
		case 2: // bucket_num (Int32 = 4 bytes)
			v, err := r.Int32()
			if err != nil {
				return nil, consumed, fmt.Errorf("BlockInfo bucket_num: %w", err)
			}
			info.BucketNum = int(v)
			consumed += 4
		case 3: // out_of_order_buckets (vector<Int32>), ClickHouse 26.x+
			info.HasOutOfOrderBuckets = true
			count, err := r.UVarInt()
			if err != nil {
				return nil, consumed, fmt.Errorf("BlockInfo out_of_order_buckets count: %w", err)
			}
			consumed += uvarintEncLen(count)
			// Grow only after successfully reading each entry. A hostile count
			// must not allocate before the capture reader enforces its byte limit.
			var buckets []int32
			for i := uint64(0); i < count; i++ {
				v, err := r.Int32()
				if err != nil {
					return nil, consumed, fmt.Errorf("BlockInfo out_of_order_buckets[%d]: %w", i, err)
				}
				buckets = append(buckets, v)
				consumed += 4
			}
			info.OutOfOrderBuckets = buckets
		default:
			// Field type is not self-describing; cannot safely skip unknown fields.
			return nil, consumed, fmt.Errorf("BlockInfo unknown field %d (cannot skip safely)", f)
		}
	}
}

// walkDataBlock consumes one Data-block body. The block_name (short string)
// is read through the codec's long-lived proto.Reader — bytes land in the
// capture automatically. Compressed payloads are decompressed through a
// raw-capturing reader and decoded to the authoritative Native block boundary;
// uncompressed blocks fall back to DecodeRawBlock on c.r.
//
// Uses c.Compression() to pick between the compressed and uncompressed
// (BlockInfo + empty-block fast path + DecodeRawBlock) branches.
func (c *Codec) walkDataBlock() error {
	return c.walkDataBlockWithCompression(c.Compression())
}

func (c *Codec) walkDataBlockWithCompression(compression proto.Compression) error {
	// block_name is always a short uncompressed string in the plaintext stream.
	if _, err := c.str(); err != nil {
		return fmt.Errorf("data block name: %w", err)
	}

	if compression == proto.CompressionEnabled {
		return c.walkCompressedDataBlock()
	}
	return c.walkUncompressedBlock()
}

// walkCompressedDataBlock consumes one logical Native block from the
// compressed stream. A block may span multiple compression frames, including
// frames that have not reached the socket yet. The decompressed Native block
// structure, rather than currently-buffered raw bytes, is the packet boundary.
//
// ClickHouse flushes the compression stream at the end of each Native block.
// Therefore proto.Reader may buffer the remainder of the block's final frame,
// but cannot prefetch bytes from the following packet.
func (c *Codec) walkCompressedDataBlock() error {
	r := c.newCompressedCaptureReader()
	if _, _, err := decodeBlockInfoCompat(r.reader); err != nil {
		return fmt.Errorf("compressed BlockInfo decode: %w", err)
	}

	var block proto.Block
	if err := block.DecodeRawBlock(r.reader, c.Revision(), c.discardBlockResult(r.frames.raw.maxDecompressed)); err != nil {
		return fmt.Errorf("compressed block raw decode: %w", err)
	}
	return r.assertFrameExhausted()
}

// discardBlockResult returns the decoder of one block's columns. budget is
// the most bytes those columns can still take in the packet being read.
func (c *Codec) discardBlockResult(budget uint64) discardBlockResult {
	return discardBlockResult{
		refuseRows: c.input.refuseRows,
		budget:     budget,
	}
}

// walkCompressedTableColumns consumes the two strings in a compressed
// TableColumns packet. It uses the decoded protocol body as the boundary for
// the same reason walkCompressedDataBlock does.
func (c *Codec) walkCompressedTableColumns() error {
	r := c.newCompressedCaptureReader()
	var columns proto.TableColumns
	if err := columns.DecodeAware(r.reader, c.Revision()); err != nil {
		return fmt.Errorf("compressed table_columns decode: %w", err)
	}
	return r.assertFrameExhausted()
}

func (c *Codec) newCompressedCaptureReader() *compressedPacketReader {
	raw := &compressedCaptureReader{codec: c, maxDecompressed: c.decompressedLimit()}
	// Frames go through the bounded decoder in both directions: an upstream
	// is a peer proxy or a remote server as often as a local ClickHouse, and
	// ch-go's decoder inflates a ZSTD frame in full before it compares the
	// result with the size the frame declares.
	frames := &compressedFrameBoundaryReader{
		source:     newClientFrameReader(raw),
		raw:        raw,
		frameIndex: -1,
	}
	return &compressedPacketReader{
		reader: proto.NewReader(frames),
		frames: frames,
	}
}

type compressedPacketReader struct {
	reader *proto.Reader
	frames *compressedFrameBoundaryReader
}

func (r *compressedPacketReader) assertFrameExhausted() error {
	r.frames.frozen = true
	trailing, err := io.Copy(io.Discard, r.reader)
	if err != nil {
		return fmt.Errorf("%w: drain compressed frame remainder: %v", ErrMalformed, err)
	}
	if trailing != 0 {
		return fmt.Errorf(
			"%w: compressed frame has %d trailing decompressed bytes after Native body",
			ErrMalformed,
			trailing,
		)
	}
	return nil
}

// compressedFrameBoundaryReader preserves frame boundaries around the
// streaming decompressor. Once frozen, it lets proto.Reader drain only bytes
// from the current frame and returns EOF before the next frame. That exposes
// bytes prefetched inside proto.Reader without consuming the following packet.
//
// The decompressed size of every frame comes from raw.sizes, which the
// capture reader fills as each frame header passes it, so a read costs the
// same however many frames the packet already holds.
type compressedFrameBoundaryReader struct {
	source     io.Reader
	raw        *compressedCaptureReader
	frameIndex int
	delivered  int
	frozen     bool
}

func (r *compressedFrameBoundaryReader) Read(p []byte) (int, error) {
	if sizes := r.raw.sizes; r.frameIndex >= 0 && r.frameIndex < len(sizes) && r.delivered == sizes[r.frameIndex] {
		if r.frozen {
			return 0, io.EOF
		}
		r.frameIndex++
		r.delivered = 0
	}

	n, readErr := r.source.Read(p)
	if n == 0 {
		return 0, readErr
	}
	sizes := r.raw.sizes
	if r.frameIndex < 0 {
		r.frameIndex = 0
	}
	if r.frameIndex >= len(sizes) {
		return 0, fmt.Errorf("%w: compressed reader crossed an unknown frame", ErrMalformed)
	}
	r.delivered += n
	if r.delivered > sizes[r.frameIndex] {
		return 0, fmt.Errorf(
			"%w: decompressor returned %d bytes past frame size %d",
			ErrMalformed,
			r.delivered,
			sizes[r.frameIndex],
		)
	}
	return n, readErr
}

// compressedCaptureReader lets the compression decoder read raw frames in
// normal-sized chunks while preserving the exact on-wire bytes in Packet.Raw.
// The frame decoder reads each frame header and payload in full, so this
// reader never consumes beyond the current compressed frame.
//
// It also checks every frame header before the decoder sees it, so a tiny
// frame declaring a large size is refused here, in the read that completes
// its header, before anything is sized from it.
type compressedCaptureReader struct {
	codec *Codec
	// maxDecompressed bounds the decompressed bytes all frames of this
	// packet may declare together.
	maxDecompressed uint64
	declared        uint64
	// sizes holds the decompressed size each admitted frame declares, in
	// wire order.
	sizes       []int
	header      [compressedFrameHeaderBytes]byte
	headerN     int
	payloadLeft int
}

func (r *compressedCaptureReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	// Never let one read straddle a frame header and its payload, so the
	// header is complete, and checked, before any payload byte is handed
	// out.
	if r.payloadLeft > 0 {
		if len(p) > r.payloadLeft {
			p = p[:r.payloadLeft]
		}
	} else if want := compressedFrameHeaderBytes - r.headerN; len(p) > want {
		p = p[:want]
	}
	if r.codec.cap.wouldExceed(len(p)) {
		return 0, ErrPacketTooLarge
	}
	n, err := r.codec.br.Read(p)
	if n > 0 {
		r.codec.cap.appendRaw(p[:n])
	}
	if r.payloadLeft > 0 {
		r.payloadLeft -= n
		return n, err
	}
	r.headerN += copy(r.header[r.headerN:], p[:n])
	if r.headerN < compressedFrameHeaderBytes {
		return n, err
	}
	r.headerN = 0
	if herr := r.admitFrameHeader(); herr != nil {
		// Report no bytes so io.ReadFull surfaces the error instead of
		// treating the header as complete.
		return 0, herr
	}
	return n, err
}

// admitFrameHeader validates the frame header just read and arms the payload
// countdown.
func (r *compressedCaptureReader) admitFrameHeader() error {
	compressedSize := uint64(binary.LittleEndian.Uint32(r.header[17:21]))
	dataSize := uint64(binary.LittleEndian.Uint32(r.header[21:25]))
	if compressedSize < compressedFrameMethodBytes {
		return fmt.Errorf("%w: compressed frame size %d is smaller than its header", ErrMalformed, compressedSize)
	}
	if compressedSize-compressedFrameMethodBytes > maxCompressedFrameDataBytes {
		return fmt.Errorf("%w: compressed frame payload %d exceeds %d bytes", ErrPacketTooLarge, compressedSize-compressedFrameMethodBytes, maxCompressedFrameDataBytes)
	}
	if dataSize > maxCompressedFrameDataBytes {
		return fmt.Errorf("%w: compressed frame declares %d decompressed bytes, at most %d allowed", ErrPacketTooLarge, dataSize, maxCompressedFrameDataBytes)
	}
	if dataSize == 0 {
		// No writer flushes an empty buffer as a frame, and a frame without
		// bytes has no place among the frame boundaries kept below.
		return fmt.Errorf("%w: compressed frame declares no decompressed bytes", ErrMalformed)
	}
	if r.codec.cap.wouldExceed(int(compressedSize - compressedFrameMethodBytes)) {
		return fmt.Errorf("%w: compressed frame payload %d exceeds the bytes left in the packet", ErrPacketTooLarge, compressedSize-compressedFrameMethodBytes)
	}
	if r.declared+dataSize > r.maxDecompressed {
		return fmt.Errorf("%w: compressed frames declare %d decompressed bytes, at most %d allowed", ErrPacketTooLarge, r.declared+dataSize, r.maxDecompressed)
	}
	if len(r.sizes) == maxCompressedFramesPerPacket {
		return fmt.Errorf("%w: packet has more than %d compressed frames", ErrPacketTooLarge, maxCompressedFramesPerPacket)
	}
	r.declared += dataSize
	r.sizes = append(r.sizes, int(dataSize))
	r.payloadLeft = int(compressedSize - compressedFrameMethodBytes)
	return nil
}

// discardBlockResult finds the end of a block by walking its columns, one at
// a time, without keeping a value: Native column encodings are
// type-dependent, so the values have to be read to locate where they end, and
// nativeSkipper reads them into a fixed buffer. It covers the types
// clickhouse-go's column factory decodes, Tuple, Map, Variant, Dynamic and
// JSON included; anything else is ErrUnsupportedResultType. This is the
// compatibility path for pre-chunked peers. Modern peers use the
// authoritative transport boundary and never read Native result values.
type discardBlockResult struct {
	// refuseRows refuses every block but the empty end-of-input marker
	// before any column is read.
	refuseRows bool
	// budget is the most bytes the block's columns can still take in the
	// packet: what the wire limit leaves, or what the frames of a compressed
	// packet may declare. A column that declares more than is left of it is
	// refused where it says so.
	budget uint64
}

func (d discardBlockResult) DecodeResult(r *proto.Reader, version int, block proto.Block) error {
	// DecodeRawBlock only calls this for a block that is not the empty
	// end-of-input marker (zero columns and zero rows).
	if d.refuseRows {
		return fmt.Errorf("%w: block declares %d columns and %d rows", ErrClientDataRefused, block.Columns, block.Rows)
	}
	// Every column takes at least the two length bytes of its name and type.
	if uint64(block.Columns) > d.budget/2 {
		return fmt.Errorf("%w: block declares %d columns, more than the %d bytes left for it can hold", ErrPacketTooLarge, block.Columns, d.budget)
	}
	skipper := nativeSkipper{r: r, budget: d.budget}
	for i := 0; i < block.Columns; i++ {
		// Column names and types are short; the bound only stops a
		// declared length from allocating before the read can fail.
		name, err := readStrBounded(r, DefaultMaxClientControlPacketBytes)
		if err != nil {
			return fmt.Errorf("column [%d] name: %w", i, err)
		}
		typeName, err := readStrBounded(r, DefaultMaxClientControlPacketBytes)
		if err != nil {
			return fmt.Errorf("column [%d] type: %w", i, err)
		}
		if proto.FeatureCustomSerialization.In(version) {
			custom, err := r.Bool()
			if err != nil {
				return fmt.Errorf("column [%d] custom serialization: %w", i, err)
			}
			if custom {
				return fmt.Errorf(
					"%w: column [%d] %q uses custom serialization at negotiated revision %d (max supported %d)",
					ErrUnsupportedResultType,
					i, name, version, MaxSupportedRevision,
				)
			}
		}
		if block.Rows == 0 {
			continue
		}

		skipper.nodes = 0
		column, err := skipper.parse(typeName, 0)
		if err != nil {
			return fmt.Errorf("column [%d] %q: %w", i, name, err)
		}
		if err := skipper.prefix(column); err != nil {
			return fmt.Errorf("column [%d] %q state: %w", i, name, err)
		}
		if err := skipper.data(column, uint64(block.Rows)); err != nil {
			return fmt.Errorf("column [%d] %q data: %w", i, name, err)
		}
	}
	return nil
}

// walkUncompressedBlock consumes an uncompressed Data-block body:
//   - BlockInfo (compat decoder, handles ClickHouse 26.x field 3)
//   - Empty-block fast path: if num_columns == 0 and num_rows == 0, consume 2 bytes
//   - Non-empty: full DecodeRawBlock via proto.Block to consume all column data
//
// Port of pkg/proxy/proxy.go:handleDataBlock uncompressed branch.
func (c *Codec) walkUncompressedBlock() error {
	if _, _, err := decodeBlockInfoCompat(c.r); err != nil {
		return fmt.Errorf("BlockInfo decode: %w", err)
	}

	// Empty-block fast path: if the next 2 bytes are zero-uvarints (i.e.
	// num_columns=0, num_rows=0), just consume them and we're done. Use
	// c.br.Peek — no other layer prefetches under the new codec design.
	peekBytes, err := c.br.Peek(2)
	if err == nil && len(peekBytes) >= 2 && peekBytes[0] == 0 && peekBytes[1] == 0 {
		if _, err := c.readFullRaw(2); err != nil {
			return fmt.Errorf("empty block discard: %w", err)
		}
		return nil
	}

	// Non-empty block: DecodeRawBlock reads via the one-byte-at-a-time path
	// (c.r). Slower than compressed payload handling, but uncompressed blocks
	// tend to be small (system-table scans, handshake-time probes) and
	// exercising this path with the capture reader keeps Raw bytes intact.
	var block proto.Block
	// Nothing is decompressed and no value is kept, so a read without a wire
	// limit has no budget to hold the block to: its bytes have to arrive.
	budget := uint64(c.cap.remaining(math.MaxInt))
	if err := block.DecodeRawBlock(c.r, c.Revision(), c.discardBlockResult(budget)); err != nil {
		return fmt.Errorf("block raw decode: %w", err)
	}
	return nil
}

// splitTypeList splits the parameter list of a type at its top-level commas,
// leaving nested lists, quoted strings and quoted names whole. ok is false
// when the list has more than limit parts.
func splitTypeList(list string, limit int) (parts []string, ok bool) {
	start := 0
	scanTypeList(list, func(i int, c byte) {
		if c == ',' && len(parts) <= limit {
			parts = append(parts, strings.TrimSpace(list[start:i]))
			start = i + 1
		}
	})
	if last := strings.TrimSpace(list[start:]); last != "" || len(parts) > 0 {
		parts = append(parts, last)
	}
	return parts, len(parts) <= limit
}

// scanTypeList calls visit for every byte of s that is outside a
// parenthesised list, a single-quoted string and a backquoted name.
func scanTypeList(s string, visit func(i int, c byte)) {
	var (
		depth int
		quote byte
	)
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case quote != 0:
			if c == '\\' {
				i++
			} else if c == quote {
				quote = 0
			}
		case c == '\'' || c == '`':
			quote = c
		case c == '(':
			depth++
		case c == ')':
			depth--
		case depth == 0:
			visit(i, c)
		}
	}
}
