package chproto

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/ClickHouse/ch-go/proto"
	chcolumn "github.com/ClickHouse/clickhouse-go/v2/lib/column"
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
		serverContext: &chcolumn.ServerContext{
			Revision:     uint64(c.Revision()),
			VersionMajor: uint64(c.serverMajor.Load()),
			VersionMinor: uint64(c.serverMinor.Load()),
			VersionPatch: uint64(c.serverPatch.Load()),
			Timezone:     time.UTC,
		},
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

// discardBlockResult decodes one column at a time with clickhouse-go's Native
// column factory and immediately releases it. Native column encodings are
// type-dependent, so decoding is required to locate the end of a block. The
// clickhouse-go factory is the same comprehensive type implementation used by
// Housegate's ClickHouse clients (including Tuple/Map/Variant/Dynamic/JSON);
// ch-go's narrower ColAuto inference is deliberately not used here. This is
// the compatibility path for pre-chunked peers. Modern peers use the
// authoritative transport boundary and never decode Native result values.
type discardBlockResult struct {
	serverContext *chcolumn.ServerContext
	// refuseRows refuses every block but the empty end-of-input marker
	// before any column is decoded: column decoders size their buffers from
	// the row count and value lengths the block declares.
	refuseRows bool
	// budget is the most bytes the block's columns can still take in the
	// packet: what the wire limit leaves, or what the frames of a compressed
	// packet may declare. A block whose header declares more than that is
	// refused before a column buffer is sized from the declaration.
	budget uint64
}

func (d discardBlockResult) DecodeResult(r *proto.Reader, version int, block proto.Block) (err error) {
	// The column decoders also size buffers from lengths declared inside a
	// column's values, and panic on one that is out of range. The packet is
	// malformed then; the process must not end with it.
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("%w: column decoder panicked: %v", ErrMalformed, p)
		}
	}()
	// DecodeRawBlock only calls this for a block that is not the empty
	// end-of-input marker (zero columns and zero rows).
	if d.refuseRows {
		return fmt.Errorf("%w: block declares %d columns and %d rows", ErrClientDataRefused, block.Columns, block.Rows)
	}
	// Every column takes at least the two length bytes of its name and type.
	need := uint64(block.Columns) * nativeMinColumnHeaderBytes
	if need > d.budget {
		return fmt.Errorf("%w: block declares %d columns, more than the %d bytes left for it can hold", ErrPacketTooLarge, block.Columns, d.budget)
	}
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

		column, err := chcolumn.Type(typeName).Column(name, d.serverContext)
		if err != nil {
			return fmt.Errorf(
				"%w: column [%d] %q type %q construction: %v",
				ErrUnsupportedResultType, i, name, typeName, err,
			)
		}
		// The decoder allocates for block.Rows rows before it reads the first
		// of them, so the rows must fit in what the packet can still carry.
		if perRow := nativeMinRowBytes(typeName); perRow > 0 {
			if left := d.budget - need; uint64(block.Rows) > left/perRow {
				return fmt.Errorf(
					"%w: column [%d] %q declares %d rows of %q, more than the %d bytes left for the block can hold",
					ErrPacketTooLarge, i, name, block.Rows, typeName, left,
				)
			}
			need += uint64(block.Rows) * perRow
		}
		if stateful, ok := column.(chcolumn.CustomSerialization); ok {
			if err := stateful.ReadStatePrefix(r); err != nil {
				return fmt.Errorf("column [%d] %q state: %w", i, name, err)
			}
		}
		if err := column.Decode(r, block.Rows); err != nil {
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
	budget := uint64(c.cap.remaining(defaultMaxPacketDecompressedBytes))
	if err := block.DecodeRawBlock(c.r, c.Revision(), c.discardBlockResult(budget)); err != nil {
		return fmt.Errorf("block raw decode: %w", err)
	}
	return nil
}

// nativeMinColumnHeaderBytes is the least a column's header takes in a Native
// block: the length bytes of its name and of its type.
const nativeMinColumnHeaderBytes = 2

// nativeFixedWidths are the Native types whose values have one fixed width,
// by the name before any parameter list.
var nativeFixedWidths = map[string]uint64{
	"UInt8": 1, "Int8": 1, "Bool": 1, "Enum8": 1,
	"UInt16": 2, "Int16": 2, "Enum16": 2, "Date": 2,
	"UInt32": 4, "Int32": 4, "Float32": 4, "Date32": 4, "DateTime": 4, "IPv4": 4, "Decimal32": 4,
	"UInt64": 8, "Int64": 8, "Float64": 8, "DateTime64": 8, "Decimal64": 8,
	"UInt128": 16, "Int128": 16, "UUID": 16, "IPv6": 16, "Decimal128": 16,
	"UInt256": 32, "Int256": 32, "Decimal256": 32,
	// Decimal(P, S) is 4 to 32 bytes wide, by its precision.
	"Decimal": 4,
}

// nativeMinRowBytes returns a lower bound on the bytes one row of a column of
// the given type takes in a Native block. It must never exceed what a row
// really takes, or a legitimate block would be refused, so every type it does
// not know counts as one byte: each ClickHouse serialization writes at least
// that per row (a length, an offset, a null flag, a discriminator).
func nativeMinRowBytes(typeName string) uint64 {
	name, args, parameterised := strings.Cut(typeName, "(")
	if parameterised {
		var closed bool
		if args, closed = strings.CutSuffix(args, ")"); !closed {
			return 1
		}
	}
	if width, ok := nativeFixedWidths[name]; ok {
		return width
	}
	switch name {
	case "FixedString":
		if n, err := strconv.ParseUint(args, 10, 64); err == nil && n > 0 {
			return n
		}
	case "Nullable":
		// One null flag, then the value.
		return satAdd(1, nativeMinRowBytes(args))
	case "Array", "Map":
		// One 64-bit offset; a row may hold no element.
		return 8
	case "Tuple":
		if !parameterised {
			return 1
		}
		var sum uint64
		for _, element := range splitTypeList(args) {
			// A named element is "name Type"; no type name has a space
			// outside its parameter list.
			if i := lastTopLevelSpace(element); i >= 0 {
				element = element[i+1:]
			}
			sum = satAdd(sum, nativeMinRowBytes(element))
		}
		return sum
	}
	return 1
}

func satAdd(a, b uint64) uint64 {
	if a+b < a {
		return math.MaxUint64
	}
	return a + b
}

// splitTypeList splits the parameter list of a type at its top-level commas,
// leaving nested lists, quoted strings and quoted names whole.
func splitTypeList(list string) []string {
	var (
		parts []string
		start int
	)
	scanTypeList(list, func(i int, c byte) {
		if c == ',' {
			parts = append(parts, strings.TrimSpace(list[start:i]))
			start = i + 1
		}
	})
	if last := strings.TrimSpace(list[start:]); last != "" || len(parts) > 0 {
		parts = append(parts, last)
	}
	return parts
}

func lastTopLevelSpace(s string) int {
	last := -1
	scanTypeList(s, func(i int, c byte) {
		if c == ' ' {
			last = i
		}
	})
	return last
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
