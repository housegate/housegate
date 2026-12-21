package chproto

import (
	"encoding/binary"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/ClickHouse/ch-go/proto"
)

// Housegate frames a Native block to find where its packet ends and forwards
// the captured bytes; it never looks at a value. nativeSkipper therefore
// walks the values of a column and drops them: every length, offset and count
// a block declares is read through a fixed buffer and charged to a byte
// budget, and none is turned into memory. The layouts are those of
// clickhouse-go's column decoders, which framed these blocks before; a type or
// a serialization version they do not read is ErrUnsupportedResultType here.
type nativeSkipper struct {
	r *proto.Reader
	// budget is the most bytes the rest of the block can still take.
	budget uint64
	// nodes counts the type nodes of the column being walked, those a
	// Dynamic or JSON column declares in its state prefix included.
	nodes int
	buf   [4096]byte
}

const (
	// maxNativeTypeNodes and maxNativeTypeDepth bound the type of one
	// column. A type name is as long as its sender likes and a Dynamic or
	// JSON column lists types and paths in its values, so neither the tree
	// nor the recursion over it may grow with what a packet declares.
	maxNativeTypeNodes = 1 << 16
	maxNativeTypeDepth = 64
)

type nativeKind uint8

const (
	nativeFixed          nativeKind = iota // width bytes a row
	nativeString                           // a length, then the bytes
	nativeNullable                         // a null flag a row, then elems[0]
	nativeArray                            // an offset a row, then each of elems with the last offset as rows
	nativeTuple                            // each of elems
	nativeLowCardinality                   // a dictionary of elems[0], then keys
	nativeVariant                          // a discriminator a row, then each of elems
	nativeDynamic                          // as Variant, over the types its state prefix lists
	nativeJSON                             // elems are the typed paths, dynamic the dynamic paths
)

type nativeType struct {
	kind  nativeKind
	depth int
	width uint64
	elems []*nativeType
	// version and dynamic are what the state prefix of a Dynamic or JSON
	// column says: its serialization version, and the types of a Dynamic or
	// the Dynamic column of each dynamic path of a JSON.
	version uint64
	dynamic []*nativeType
}

// nativeFixedWidths are the types whose values have one width, by the name
// before any parameter list.
var nativeFixedWidths = map[string]uint64{
	"UInt8": 1, "Int8": 1, "Bool": 1, "Boolean": 1, "Enum8": 1, "Nothing": 1,
	"UInt16": 2, "Int16": 2, "Enum16": 2, "Date": 2, "BFloat16": 2,
	"UInt32": 4, "Int32": 4, "Float32": 4, "Date32": 4, "DateTime": 4, "IPv4": 4, "Time": 4,
	"UInt64": 8, "Int64": 8, "Float64": 8, "DateTime64": 8, "Time64": 8,
	"IntervalNanosecond": 8, "IntervalMicrosecond": 8, "IntervalMillisecond": 8, "IntervalSecond": 8,
	"IntervalMinute": 8, "IntervalHour": 8, "IntervalDay": 8, "IntervalWeek": 8,
	"IntervalMonth": 8, "IntervalQuarter": 8, "IntervalYear": 8,
	"UInt128": 16, "Int128": 16, "UUID": 16, "IPv6": 16, "Point": 16,
	"UInt256": 32, "Int256": 32,
}

var nativeStringType = &nativeType{kind: nativeString}

// nativeTypeAliases are the geo types, which are arrays of points.
var nativeTypeAliases = map[string]string{
	"Ring": "Array(Point)", "LineString": "Array(Point)",
	"Polygon": "Array(Ring)", "MultiLineString": "Array(LineString)",
	"MultiPolygon": "Array(Polygon)",
}

func (s *nativeSkipper) parse(name string, depth int) (*nativeType, error) {
	if s.nodes++; s.nodes > maxNativeTypeNodes || depth > maxNativeTypeDepth {
		return nil, fmt.Errorf("%w: column type has more than %d parts or %d levels", ErrPacketTooLarge, maxNativeTypeNodes, maxNativeTypeDepth)
	}
	unsupported := fmt.Errorf("%w: type %.128q", ErrUnsupportedResultType, name)
	t := &nativeType{depth: depth}
	base, args, parameterised := strings.Cut(name, "(")
	if parameterised {
		var closed bool
		if args, closed = strings.CutSuffix(args, ")"); !closed {
			return nil, unsupported
		}
	}
	if alias, ok := nativeTypeAliases[name]; ok {
		return s.parse(alias, depth)
	}
	if width, ok := nativeFixedWidths[base]; ok {
		t.width = width
		return t, nil
	}
	switch base {
	case "String", "SharedVariant":
		t.kind = nativeString
		return t, nil
	case "Dynamic":
		t.kind = nativeDynamic
		return t, nil
	case "FixedString":
		if n, err := strconv.ParseUint(args, 10, 32); err == nil && n > 0 {
			t.width = n
			return t, nil
		}
		return nil, unsupported
	}

	// The types below have a list of parameters. A type name is as long as
	// its sender likes, so the list is cut off where the column's nodes
	// would run out.
	list, ok := splitTypeList(args, maxNativeTypeNodes-s.nodes)
	if !ok {
		return nil, fmt.Errorf("%w: column type has more than %d parts", ErrPacketTooLarge, maxNativeTypeNodes)
	}
	// elements parses list as the element types of t, each after its name
	// if it has one.
	elements := func(list []string) (*nativeType, error) {
		t.elems = make([]*nativeType, len(list))
		for i, element := range list {
			if space := firstTopLevelSpace(element); space >= 0 {
				element = strings.TrimSpace(element[space+1:])
			}
			var err error
			if t.elems[i], err = s.parse(element, t.depth+1); err != nil {
				return nil, err
			}
		}
		return t, nil
	}
	switch {
	case base == "Decimal" && len(list) == 2:
		precision, err := strconv.Atoi(list[0])
		switch {
		case err != nil || precision < 1:
			return nil, unsupported
		case precision <= 9:
			t.width = 4
		case precision <= 18:
			t.width = 8
		case precision <= 38:
			t.width = 16
		default:
			t.width = 32
		}
		return t, nil
	case base == "QBit" && len(list) == 2:
		// One FixedString(ceil(dimension/8)) column for every bit of the
		// element type.
		bits := map[string]uint64{"BFloat16": 16, "Float32": 32, "Float64": 64}[list[0]]
		dimension, err := strconv.ParseUint(list[1], 10, 32)
		if err != nil || bits == 0 || dimension == 0 {
			return nil, unsupported
		}
		t.width = bits * ((dimension + 7) / 8)
		return t, nil
	case base == "SimpleAggregateFunction" && len(list) == 2:
		return s.parse(list[1], depth)
	case base == "Nullable" && len(list) == 1:
		t.kind = nativeNullable
		return elements(list)
	case base == "Array" && len(list) == 1, base == "Map" && len(list) == 2:
		t.kind = nativeArray
		return elements(list)
	case base == "LowCardinality" && len(list) == 1:
		t.kind = nativeLowCardinality
		if _, err := elements(list); err != nil {
			return nil, err
		}
		// The dictionary of a LowCardinality(Nullable(T)) holds plain T.
		if t.elems[0].kind == nativeNullable {
			t.elems = t.elems[0].elems
		}
		return t, nil
	case base == "Nested" && len(list) > 0:
		// Nested(a T, b U) is Array(Tuple(a T, b U)).
		s.nodes++
		array := &nativeType{kind: nativeArray, depth: depth, elems: []*nativeType{t}}
		t.kind, t.depth = nativeTuple, depth+1
		if _, err := elements(list); err != nil {
			return nil, err
		}
		return array, nil
	case base == "Tuple" && len(list) > 0:
		t.kind = nativeTuple
		return elements(list)
	case base == "Variant" && len(list) > 0 && len(list) < 256:
		t.kind = nativeVariant
		return elements(list)
	case base == "JSON":
		// Besides its typed paths, "path Type", the list holds limits
		// (max_dynamic_paths=N) and paths to leave out (SKIP ...), which say
		// nothing about the layout.
		t.kind = nativeJSON
		typed := list[:0]
		for _, part := range list {
			if firstTopLevelSpace(part) >= 0 && !strings.HasPrefix(part, "SKIP ") {
				typed = append(typed, part)
			}
		}
		return elements(typed)
	}
	return nil, unsupported
}

// prefix reads what a column writes before its values: the serialization
// versions of the types that have one, and the structure of Dynamic and JSON.
func (s *nativeSkipper) prefix(t *nativeType) error {
	switch t.kind {
	case nativeLowCardinality:
		// Shared dictionaries with additional keys, the one layout there is.
		return s.expect(1, "LowCardinality key version")
	case nativeVariant:
		if err := s.expect(0, "Variant discriminator version"); err != nil {
			return err
		}
	case nativeDynamic:
		return s.dynamicPrefix(t)
	case nativeJSON:
		return s.jsonPrefix(t)
	}
	for _, element := range t.elems {
		if err := s.prefix(element); err != nil {
			return err
		}
	}
	return nil
}

func (s *nativeSkipper) dynamicPrefix(t *nativeType) (err error) {
	if t.version, err = s.u64(); err != nil {
		return err
	}
	if t.version != 1 && t.version != 3 {
		return fmt.Errorf("%w: Dynamic serialization version %d", ErrUnsupportedResultType, t.version)
	}
	if t.version == 1 {
		// The limit on the types; the count that follows is what matters.
		if _, err := s.uvarint(); err != nil {
			return err
		}
	}
	count, err := s.uvarint()
	if err != nil {
		return err
	}
	// The deprecated layout is a Variant over the sorted types and the
	// shared variant, so its names are kept until all are read: at most 254
	// short ones, since its discriminator is a byte.
	var names []string
	nameLimit := uint64(DefaultMaxClientControlPacketBytes)
	if t.version == 1 {
		if nameLimit = strReadChunk; count > 254 {
			return fmt.Errorf("%w: Dynamic column declares %d types", ErrMalformed, count)
		}
	}
	add := func(name string) error {
		element, err := s.parse(name, t.depth+1)
		t.dynamic = append(t.dynamic, element)
		return err
	}
	for i := uint64(0); i < count; i++ {
		name, err := readStrBounded(s.r, int(min(s.budget, nameLimit)))
		if err != nil {
			return err
		}
		s.budget -= uint64(len(name))
		if t.version == 1 {
			names = append(names, name)
		} else if err := add(name); err != nil {
			return err
		}
	}
	if t.version == 1 {
		names = append(names, "SharedVariant")
		slices.Sort(names)
		for _, name := range names {
			if err := add(name); err != nil {
				return err
			}
		}
		if err := s.expect(0, "Variant discriminator version"); err != nil {
			return err
		}
	}
	for _, element := range t.dynamic {
		if err := s.prefix(element); err != nil {
			return err
		}
	}
	return nil
}

func (s *nativeSkipper) jsonPrefix(t *nativeType) (err error) {
	if t.version, err = s.u64(); err != nil {
		return err
	}
	switch t.version {
	case 1: // every row is a string
		return nil
	case 0: // the limit on the dynamic paths, then as version 3
		if _, err := s.uvarint(); err != nil {
			return err
		}
	case 3:
	default:
		return fmt.Errorf("%w: JSON serialization version %d", ErrUnsupportedResultType, t.version)
	}
	paths, err := s.uvarint()
	if err != nil {
		return err
	}
	for i := uint64(0); i < paths; i++ {
		if s.nodes++; s.nodes > maxNativeTypeNodes {
			return fmt.Errorf("%w: JSON column declares %d dynamic paths", ErrPacketTooLarge, paths)
		}
		if err := s.data(nativeStringType, 1); err != nil { // the path's name
			return err
		}
		t.dynamic = append(t.dynamic, &nativeType{kind: nativeDynamic, depth: t.depth + 1})
	}
	for _, typed := range t.elems {
		if err := s.prefix(typed); err != nil {
			return err
		}
	}
	for _, path := range t.dynamic {
		if err := s.dynamicPrefix(path); err != nil {
			return err
		}
	}
	return nil
}

// data walks rows values of t.
func (s *nativeSkipper) data(t *nativeType, rows uint64) error {
	switch t.kind {
	case nativeFixed:
		return s.skipRows(rows, t.width)
	case nativeString:
		for i := uint64(0); i < rows; i++ {
			n, err := s.uvarint()
			if err != nil {
				return err
			}
			if err := s.skip(n); err != nil {
				return err
			}
		}
		return nil
	case nativeNullable:
		if err := s.skipRows(rows, 1); err != nil {
			return err
		}
	case nativeArray:
		// The offsets are running totals: the last one is the number of
		// elements in all rows.
		var last uint64
		err := s.each(rows, 8, func(offset uint64) error {
			if offset < last {
				return fmt.Errorf("%w: array offset %d follows %d", ErrMalformed, offset, last)
			}
			last = offset
			return nil
		})
		if err != nil {
			return err
		}
		rows = last
	case nativeLowCardinality:
		if rows == 0 {
			return nil
		}
		flags, err := s.u64()
		if err != nil {
			return err
		}
		const globalDictionary, additionalKeys = 1 << 8, 1 << 9
		if flags&0xff > 3 || flags&globalDictionary != 0 || flags&additionalKeys == 0 {
			return fmt.Errorf("%w: LowCardinality index flags %#x", ErrMalformed, flags)
		}
		dictionary, err := s.u64()
		if err != nil {
			return err
		}
		if err := s.data(t.elems[0], dictionary); err != nil {
			return err
		}
		keys, err := s.u64()
		if err != nil {
			return err
		}
		return s.skipRows(keys, 1<<(flags&0xff))
	case nativeVariant:
		return s.variants(t.elems, rows, 1, 255)
	case nativeDynamic:
		if t.version == 1 {
			return s.variants(t.dynamic, rows, 1, 255)
		}
		// The discriminator is as wide as the number of types needs, and
		// that number itself marks a NULL.
		types, width := uint64(len(t.dynamic)), uint64(1)
		for width < 8 && types >= 1<<(8*width) {
			width *= 2
		}
		return s.variants(t.dynamic, rows, width, types)
	case nativeJSON:
		if t.version == 1 {
			return s.data(nativeStringType, rows)
		}
		for _, path := range append(t.elems[:len(t.elems):len(t.elems)], t.dynamic...) {
			if err := s.data(path, rows); err != nil {
				return err
			}
		}
		if t.version == 0 {
			// The shared data, an offset a row. The decoder that framed
			// these blocks read no value behind the offsets, so a block
			// that has one is not a layout known here.
			err := s.each(rows, 8, func(offset uint64) error {
				if offset != 0 {
					return fmt.Errorf("%w: JSON column with shared data", ErrUnsupportedResultType)
				}
				return nil
			})
			if err != nil {
				return err
			}
		}
		return nil
	}
	for _, element := range t.elems {
		if err := s.data(element, rows); err != nil {
			return err
		}
	}
	return nil
}

// variants reads a discriminator of width bytes for each row, then the values
// of each type for the rows that chose it.
func (s *nativeSkipper) variants(types []*nativeType, rows, width, null uint64) error {
	counts := make([]uint64, len(types)) // at most maxNativeTypeNodes
	err := s.each(rows, width, func(discriminator uint64) error {
		switch {
		case discriminator < uint64(len(counts)):
			counts[discriminator]++
		case discriminator != null:
			return fmt.Errorf("%w: discriminator %d of %d types", ErrMalformed, discriminator, len(counts))
		}
		return nil
	})
	if err != nil {
		return err
	}
	for i, element := range types {
		if err := s.data(element, counts[i]); err != nil {
			return err
		}
	}
	return nil
}

// each reads rows little-endian integers of width bytes and hands each to fn.
func (s *nativeSkipper) each(rows, width uint64, fn func(uint64) error) error {
	if rows > s.budget/width {
		return s.tooLarge(rows, width)
	}
	s.budget -= rows * width
	var value [8]byte
	for rows > 0 {
		chunk := s.buf[:min(rows*width, uint64(len(s.buf)))]
		if err := s.r.ReadFull(chunk); err != nil {
			return err
		}
		rows -= uint64(len(chunk)) / width
		for ; len(chunk) > 0; chunk = chunk[width:] {
			value = [8]byte{}
			copy(value[:], chunk[:width])
			if err := fn(binary.LittleEndian.Uint64(value[:])); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *nativeSkipper) skipRows(rows, width uint64) error {
	if rows > s.budget/width {
		return s.tooLarge(rows, width)
	}
	return s.skip(rows * width)
}

// skip drops n bytes, which must fit in what is left for the block.
func (s *nativeSkipper) skip(n uint64) error {
	if n > s.budget {
		return s.tooLarge(n, 1)
	}
	s.budget -= n
	for n > 0 {
		chunk := s.buf[:min(n, uint64(len(s.buf)))]
		if err := s.r.ReadFull(chunk); err != nil {
			return err
		}
		n -= uint64(len(chunk))
	}
	return nil
}

func (s *nativeSkipper) tooLarge(rows, width uint64) error {
	return fmt.Errorf("%w: column declares %d values of %d bytes, more than the %d bytes left for the block can hold", ErrPacketTooLarge, rows, width, s.budget)
}

func (s *nativeSkipper) u64() (uint64, error) {
	if err := s.skip(8); err != nil {
		return 0, err
	}
	return binary.LittleEndian.Uint64(s.buf[:8]), nil
}

func (s *nativeSkipper) uvarint() (uint64, error) {
	v, err := s.r.UVarInt()
	if err != nil {
		return 0, err
	}
	n := uint64(uvarintEncLen(v))
	if n > s.budget {
		return 0, s.tooLarge(n, 1)
	}
	s.budget -= n
	return v, nil
}

func (s *nativeSkipper) expect(want uint64, what string) error {
	got, err := s.u64()
	if err != nil {
		return err
	}
	if got != want {
		return fmt.Errorf("%w: %s %d", ErrUnsupportedResultType, what, got)
	}
	return nil
}

// firstTopLevelSpace is the offset of the first space of s outside a
// parameter list, a quoted string and a backquoted name, or -1.
func firstTopLevelSpace(s string) int {
	first := -1
	scanTypeList(s, func(i int, c byte) {
		if c == ' ' && first < 0 {
			first = i
		}
	})
	return first
}
