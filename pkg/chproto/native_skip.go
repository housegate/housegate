package chproto

import (
	"encoding/binary"
	"fmt"
	"strings"

	"github.com/ClickHouse/ch-go/proto"
)

// Housegate frames a Native block to find where its packet ends and forwards
// the captured bytes; it never looks at a value. nativeSkipper therefore
// walks the values of a column and drops them: every length, offset and count
// a block declares is read through a fixed buffer and charged to a byte
// budget, and none is turned into memory.
//
// Where the walk ends is where the next packet begins, and the bytes are
// forwarded as they came: if ClickHouse ended the block one byte earlier, the
// rest would reach it as a packet nobody examined. Native has no length to
// check the walk against, so the skipper frames only what it can prove it
// frames as ClickHouse does:
//
//   - a type name is taken only in the one spelling ClickHouse prints for it
//     (nativeTypeParser). ClickHouse reads a type name with its SQL lexer, and
//     a name in any other spelling (a comment, another quoting, other
//     whitespace, a lower-case keyword, a parameter the type does not have) is
//     one the two could read differently. Servers send the printed spelling
//     and drivers echo it;
//   - a count on the wire that is already known is checked, not followed: the
//     keys of a LowCardinality column are as many as its rows, array offsets
//     are running totals, a discriminator names a variant or NULL;
//   - a Variant is taken only with its types in the order ClickHouse keeps
//     them in, which is the order of their names;
//   - Dynamic, JSON and QBit are not walked: their layout depends on a
//     structure in the values and on serialization versions that this code
//     cannot hold to ClickHouse's reader.
//
// Everything else is ErrUnsupportedResultType, which closes a client session
// and lets the relay frame a server packet by its transport chunk or relay it
// opaquely.
type nativeSkipper struct {
	r *proto.Reader
	// budget is the most bytes the rest of the block can still take.
	budget uint64
	buf    [4096]byte
}

const (
	// maxNativeTypeNodes and maxNativeTypeDepth bound the type of one
	// column. A type name is as long as its sender likes, so neither the
	// tree built from it nor the recursion over it may grow with it.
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
	nativeLowCardinality                   // a dictionary of elems[0], then a key a row
	nativeVariant                          // a discriminator a row, then each of elems
)

type nativeType struct {
	kind  nativeKind
	width uint64
	elems []*nativeType
}

// nativePlainTypes are the types without parameters, by their one name, with
// the bytes of a value; zero marks the types that are not of one width.
var nativePlainTypes = map[string]uint64{
	"UInt8": 1, "Int8": 1, "Bool": 1, "Nothing": 1,
	"UInt16": 2, "Int16": 2, "Date": 2, "BFloat16": 2,
	"UInt32": 4, "Int32": 4, "Float32": 4, "Date32": 4, "DateTime": 4, "IPv4": 4, "Time": 4,
	"UInt64": 8, "Int64": 8, "Float64": 8,
	"IntervalNanosecond": 8, "IntervalMicrosecond": 8, "IntervalMillisecond": 8, "IntervalSecond": 8,
	"IntervalMinute": 8, "IntervalHour": 8, "IntervalDay": 8, "IntervalWeek": 8,
	"IntervalMonth": 8, "IntervalQuarter": 8, "IntervalYear": 8,
	"UInt128": 16, "Int128": 16, "UUID": 16, "IPv6": 16, "Point": 16,
	"UInt256": 32, "Int256": 32,
	"String": 0,
	// The geo types are arrays of points.
	"Ring": 0, "LineString": 0, "Polygon": 0, "MultiLineString": 0, "MultiPolygon": 0,
}

// nativeGeoDepth is how many arrays a geo type wraps around Point.
var nativeGeoDepth = map[string]int{"Ring": 1, "LineString": 1, "Polygon": 2, "MultiLineString": 2, "MultiPolygon": 3}

// parse returns the layout of the type named name, or ErrUnsupportedResultType
// when name is not the printed spelling of a type the skipper walks.
func (s *nativeSkipper) parse(name string) (*nativeType, error) {
	p := nativeTypeParser{s: name}
	t := p.typ(0)
	switch {
	case p.tooLarge:
		return nil, fmt.Errorf("%w: column type has more than %d parts or %d levels", ErrPacketTooLarge, maxNativeTypeNodes, maxNativeTypeDepth)
	case t == nil || p.pos != len(name):
		return nil, fmt.Errorf("%w: type %.128q", ErrUnsupportedResultType, name)
	}
	return t, nil
}

// nativeTypeParser reads a type name in the spelling ClickHouse prints: no
// space but the one after a comma and after a field name, the parameters each
// type has and no others, numbers without sign or leading zero. A method
// returns nil, or false, where the name leaves that spelling, and the cursor
// is then of no use.
type nativeTypeParser struct {
	s        string
	pos      int
	nodes    int
	tooLarge bool
	// inVariant counts the Variants around the cursor. The order of a
	// Variant's types is the order of their names as ClickHouse prints them,
	// and it is taken from the names as written here, so inside a Variant a
	// name must have one spelling only: no quoted label or time zone, which
	// ClickHouse may print with other escapes or in another order, and no
	// field name, which it prints with or without quotes by version.
	inVariant int
}

func (p *nativeTypeParser) typ(depth int) *nativeType {
	if p.nodes++; p.nodes > maxNativeTypeNodes || depth > maxNativeTypeDepth {
		p.tooLarge = true
		return nil
	}
	name := p.word(false)
	if !p.eat("(") {
		width, ok := nativePlainTypes[name]
		switch {
		case !ok:
			return nil
		case width != 0:
			return &nativeType{width: width}
		case name == "String":
			return &nativeType{kind: nativeString}
		}
		t := &nativeType{width: 16} // Point
		for i := 0; i < nativeGeoDepth[name]; i++ {
			t = &nativeType{kind: nativeArray, elems: []*nativeType{t}}
		}
		return t
	}

	t := &nativeType{}
	// one parses a single type parameter and the closing parenthesis.
	one := func(kind nativeKind) *nativeType {
		element := p.typ(depth + 1)
		if element == nil || !p.eat(")") {
			return nil
		}
		t.kind, t.elems = kind, []*nativeType{element}
		return t
	}
	// list parses "T, T, ...)" into the elements of t, each after "name " if
	// names is 1 (allowed) or 2 (required), and reports whether it did.
	list := func(kind nativeKind, names int) bool {
		t.kind = kind
		for named := false; ; {
			// Either every element has a name or none has.
			has := names > 0 && p.fieldName()
			if (names == 2 && !has) || (len(t.elems) > 0 && has != named) || (has && p.inVariant > 0) {
				return false
			}
			named = has
			element := p.typ(depth + 1)
			if element == nil {
				return false
			}
			t.elems = append(t.elems, element)
			if p.eat(")") {
				return true
			}
			if !p.eat(", ") {
				return false
			}
		}
	}
	switch name {
	case "DateTime":
		if p.inVariant == 0 && p.timezone() && p.eat(")") {
			t.width = 4
			return t
		}
	case "DateTime64", "Time64":
		// A precision of one digit; DateTime64 may name a time zone too.
		if precision, ok := p.number(); ok && precision <= 9 {
			if p.eat(")") || (name == "DateTime64" && p.inVariant == 0 && p.eat(", ") && p.timezone() && p.eat(")")) {
				t.width = 8
				return t
			}
		}
	case "Decimal":
		precision, ok := p.number()
		if !ok || precision < 1 || precision > 76 || !p.eat(", ") {
			return nil
		}
		if scale, ok := p.number(); !ok || scale > precision || !p.eat(")") {
			return nil
		}
		switch {
		case precision <= 9:
			t.width = 4
		case precision <= 18:
			t.width = 8
		case precision <= 38:
			t.width = 16
		default:
			t.width = 32
		}
		return t
	case "FixedString":
		if n, ok := p.number(); ok && n > 0 && p.eat(")") {
			t.width = n
			return t
		}
	case "Enum8", "Enum16":
		// 'label' = value, ...: only where the list ends matters here.
		for p.inVariant == 0 && p.quoted('\'', true) && p.eat(" = ") {
			p.eat("-")
			if _, ok := p.number(); !ok {
				return nil
			}
			if p.eat(")") {
				t.width = map[string]uint64{"Enum8": 1, "Enum16": 2}[name]
				return t
			}
			if !p.eat(", ") {
				return nil
			}
		}
	case "Nullable":
		return one(nativeNullable)
	case "Array":
		return one(nativeArray)
	case "LowCardinality":
		if one(nativeLowCardinality) == nil {
			return nil
		}
		// The dictionary of a LowCardinality(Nullable(T)) holds plain T.
		if t.elems[0].kind == nativeNullable {
			t.elems = t.elems[0].elems
		}
		return t
	case "SimpleAggregateFunction":
		// The function's name, without parameters, then the type the
		// values have.
		if p.inVariant == 0 && p.word(true) != "" && p.eat(", ") {
			if element := p.typ(depth + 1); element != nil && p.eat(")") {
				return element
			}
		}
	case "Map":
		if list(nativeArray, 0) && len(t.elems) == 2 {
			return t
		}
	case "Tuple":
		if list(nativeTuple, 1) {
			return t
		}
	case "Nested":
		// Nested(a T, b U) is Array(Tuple(a T, b U)).
		if list(nativeTuple, 2) {
			return &nativeType{kind: nativeArray, elems: []*nativeType{t}}
		}
	case "Variant":
		// ClickHouse keeps the types of a Variant sorted by name, whatever
		// order they are written in, and a discriminator counts in that
		// order. Only a list that is written in it is read here: each name
		// greater than the one before, none a Variant itself.
		start, previous := p.pos, ""
		t.kind = nativeVariant
		p.inVariant++
		defer func() { p.inVariant-- }()
		for {
			element := p.typ(depth + 1)
			if element == nil || element.kind == nativeVariant || len(t.elems) == 255 {
				return nil
			}
			written := p.s[start:p.pos]
			if len(t.elems) > 0 && written <= previous {
				return nil
			}
			previous, t.elems = written, append(t.elems, element)
			if p.eat(")") {
				return t
			}
			if !p.eat(", ") {
				return nil
			}
			start = p.pos
		}
	}
	return nil
}

func (p *nativeTypeParser) eat(token string) bool {
	if len(p.s)-p.pos >= len(token) && p.s[p.pos:p.pos+len(token)] == token {
		p.pos += len(token)
		return true
	}
	return false
}

// word consumes letters and digits after a first letter, and underscores too
// when identifier is set; it returns "" when there is none.
func (p *nativeTypeParser) word(identifier bool) string {
	start := p.pos
	for ; p.pos < len(p.s); p.pos++ {
		c := p.s[p.pos]
		letter := c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' || identifier && c == '_'
		if !letter && (p.pos == start || c < '0' || c > '9') {
			break
		}
	}
	return p.s[start:p.pos]
}

// number consumes a decimal number without sign or leading zero.
func (p *nativeTypeParser) number() (uint64, bool) {
	start, n := p.pos, uint64(0)
	for ; p.pos < len(p.s) && p.s[p.pos] >= '0' && p.s[p.pos] <= '9'; p.pos++ {
		n = n*10 + uint64(p.s[p.pos]-'0')
	}
	digits := p.pos - start
	return n, digits > 0 && digits < 10 && (digits == 1 || p.s[start] != '0')
}

// quoted consumes a token between two quote bytes, in which a backslash
// stands before a backslash or the quote and before nothing else. That is
// less than ClickHouse reads, and enough for a label or a name without
// control characters. Bytes of other scripts stand for nothing else to a
// lexer, so they pass where nonASCII allows them.
func (p *nativeTypeParser) quoted(quote byte, nonASCII bool) bool {
	if p.pos >= len(p.s) || p.s[p.pos] != quote {
		return false
	}
	for i := p.pos + 1; i < len(p.s); i++ {
		switch c := p.s[i]; {
		case c == quote:
			p.pos = i + 1
			return true
		case c == '\\':
			if i++; i == len(p.s) || (p.s[i] != '\\' && p.s[i] != quote) {
				return false
			}
		case c < 0x20 || c == 0x7f || (c >= 0x80 && !nonASCII):
			return false
		}
	}
	return false
}

// timezone consumes a quoted time zone name.
func (p *nativeTypeParser) timezone() bool {
	start := p.pos
	if !p.quoted('\'', false) || p.pos-start < 3 {
		return false
	}
	for _, c := range []byte(p.s[start+1 : p.pos-1]) {
		letter := c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' || c >= '0' && c <= '9'
		if !letter && c != '_' && c != '/' && c != '+' && c != '-' {
			return false
		}
	}
	return true
}

// fieldName consumes a field name and the space after it: an identifier, or
// a backquoted name. It leaves the cursor where it was when what stands
// there is no name but a type.
func (p *nativeTypeParser) fieldName() bool {
	start := p.pos
	if (p.quoted('`', false) || p.word(true) != "") && p.eat(" ") {
		return true
	}
	p.pos = start
	return false
}

// prefix reads what a column writes before its values: the serialization
// version of each type that has one.
func (s *nativeSkipper) prefix(t *nativeType) error {
	switch t.kind {
	case nativeLowCardinality:
		// Shared dictionaries with additional keys, the one layout there is.
		return s.expect(1, "LowCardinality key version")
	case nativeVariant:
		// Discriminators a row; the compact layout is not walked.
		if err := s.expect(0, "Variant discriminator version"); err != nil {
			return err
		}
	}
	for _, element := range t.elems {
		if err := s.prefix(element); err != nil {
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
		// A column without rows writes nothing.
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
		// ClickHouse reads keys until it has the rows of the block, across
		// as many dictionaries as that takes; the writers there are put one
		// dictionary and all the keys in a block. A count of keys that is
		// not the rows is therefore either more than ClickHouse would read
		// here or a layout that goes on, and is not walked either way.
		keys, err := s.u64()
		if err != nil {
			return err
		}
		if keys != rows {
			return fmt.Errorf("%w: LowCardinality column of %d rows declares %d keys", ErrMalformed, rows, keys)
		}
		return s.skipRows(keys, 1<<(flags&0xff))
	case nativeVariant:
		// A discriminator a row names the variant that has the row's value,
		// or NULL; then each variant has the values of its rows.
		counts := make([]uint64, len(t.elems)) // at most 255
		err := s.each(rows, 1, func(discriminator uint64) error {
			switch {
			case discriminator < uint64(len(counts)):
				counts[discriminator]++
			case discriminator != 255:
				return fmt.Errorf("%w: discriminator %d of %d variants", ErrMalformed, discriminator, len(counts))
			}
			return nil
		})
		if err != nil {
			return err
		}
		for i, element := range t.elems {
			if err := s.data(element, counts[i]); err != nil {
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

// NativeTypeLayout returns a description of how Housegate walks a column of
// the type named name, and false when it does not walk one: when name is
// not, byte for byte, the printed spelling of a type the skipper knows. Two
// names with one layout are framed alike. Tests outside this package hold
// the names that are walked to how a ClickHouse server reads them.
func NativeTypeLayout(name string) (string, bool) {
	t, err := (&nativeSkipper{}).parse(name)
	if err != nil {
		return "", false
	}
	var b strings.Builder
	var write func(t *nativeType)
	write = func(t *nativeType) {
		fmt.Fprintf(&b, "%c", "FSNATLV"[t.kind])
		if t.kind == nativeFixed {
			fmt.Fprintf(&b, "%d", t.width)
		}
		if len(t.elems) > 0 {
			b.WriteByte('(')
			for _, element := range t.elems {
				write(element)
			}
			b.WriteByte(')')
		}
	}
	write(t)
	return b.String(), true
}
