package chproto

import (
	"encoding/binary"
	"fmt"
	"strings"
	"unicode/utf8"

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
//   - Dynamic and JSON columns write a structure before their values (the
//     types of a Dynamic, the paths of a JSON) and have more than one
//     serialization version. The walk follows the layouts the supported
//     drivers write, takes the type names in that structure in the printed
//     spelling only, bounds and checks every count in it, and refuses a
//     version or a shared-data layout it does not know. The names of these
//     types are held to a server's reading like all others; their values
//     are checked against servers by round trip through the proxy, not by a
//     comparison of every input.
//
// Everything else is ErrUnsupportedResultType, which closes a client session
// and lets the relay frame a server packet by its transport chunk or relay it
// opaquely.
type nativeSkipper struct {
	r *proto.Reader
	// budget is the most bytes the rest of the block can still take.
	budget uint64
	// nodes counts the type nodes of the column being walked, those a
	// Dynamic or JSON column declares in its values included.
	nodes int
	buf   [4096]byte
}

const (
	// maxNativeTypeNodes and maxNativeTypeDepth bound the type of one
	// column. A type name is as long as its sender likes and a Dynamic or
	// JSON column lists types and paths in its values, so neither the tree
	// built from them nor the recursion over it may grow with them.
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

var nativeStringType = &nativeType{kind: nativeString}

// nativeGeoDepth is how many arrays a geo type wraps around Point.
var nativeGeoDepth = map[string]int{"Ring": 1, "LineString": 1, "Polygon": 2, "MultiLineString": 2, "MultiPolygon": 3}

// parse returns the layout of the type named name, or ErrUnsupportedResultType
// when name is not the printed spelling of a type the skipper walks.
func (s *nativeSkipper) parse(name string) (*nativeType, error) {
	return s.parseAt(name, 0, false)
}

// parseAt is parse for a type name found depth levels down in a column, and
// inside a Variant when oneSpelling is set.
func (s *nativeSkipper) parseAt(name string, depth int, oneSpelling bool) (*nativeType, error) {
	p := nativeTypeParser{s: name, nodes: &s.nodes}
	if oneSpelling {
		p.inVariant = 1
	}
	t := p.typ(depth)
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
	nodes    *int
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
	if *p.nodes++; *p.nodes > maxNativeTypeNodes || depth > maxNativeTypeDepth {
		p.tooLarge = true
		return nil
	}
	name := p.word(false)
	if !p.eat("(") {
		width, ok := nativePlainTypes[name]
		switch {
		case name == "Dynamic":
			return &nativeType{kind: nativeDynamic, depth: depth}
		case name == "JSON":
			return &nativeType{kind: nativeJSON, depth: depth}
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

	t := &nativeType{depth: depth}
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
	case "QBit":
		// One FixedString(ceil(dimension/8)) column for every bit of the
		// element type.
		bits := map[string]uint64{"BFloat16": 16, "Float32": 32, "Float64": 64}[p.word(false)]
		if bits != 0 && p.eat(", ") {
			if dimension, ok := p.number(); ok && dimension > 0 && p.eat(")") {
				t.width = bits * ((dimension + 7) / 8)
				return t
			}
		}
	case "Dynamic":
		// The limit on its types, unless it is the default, which is not
		// printed.
		if p.eat("max_types=") {
			if n, ok := p.number(); ok && n <= 254 && n != 32 && p.eat(")") {
				t.kind = nativeDynamic
				return t
			}
		}
	case "JSON":
		return p.json(t, depth)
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

// json parses the parameters of a JSON type in the order ClickHouse prints
// them: the two limits, unless they are the defaults, then the typed paths
// ("path Type"), the paths to leave out ("SKIP path") and the patterns to
// leave out ("SKIP REGEXP 'pattern'"), each group in ascending order. Only
// the typed paths shape the values: ClickHouse writes their columns in the
// order of their names, which is therefore the only order taken here.
func (p *nativeTypeParser) json(t *nativeType, depth int) *nativeType {
	t.kind = nativeJSON
	const (
		maxTypes = iota + 1
		maxPaths
		typed
		skipped
		patterns
	)
	group, previous := 0, ""
	// next moves to group g, which must not lie before the current one, and
	// within one group requires name to follow the name before it; a pattern
	// may stand twice, as ClickHouse prints one that was given twice.
	next := func(g int, name string, ok bool) bool {
		if !ok || g < group || (g == group && (g < typed || name < previous || (name == previous && g != patterns))) {
			return false
		}
		group, previous = g, name
		return true
	}
	// A path or a pattern to leave out shapes no value, but the list of them
	// is as long as the name, so each is counted like a type.
	counted := func() bool {
		if *p.nodes++; *p.nodes > maxNativeTypeNodes {
			p.tooLarge = true
		}
		return !p.tooLarge
	}
	for {
		switch {
		case p.eat("max_dynamic_types="):
			if n, ok := p.number(); !next(maxTypes, "", ok && n <= 254 && n != 32) {
				return nil
			}
		case p.eat("max_dynamic_paths="):
			if n, ok := p.number(); !next(maxPaths, "", ok && n != 1024) {
				return nil
			}
		case p.eat("SKIP REGEXP "):
			// ClickHouse orders the patterns by what they are, not by how
			// they are printed, so they are compared without their quotes
			// and escapes.
			start := p.pos
			if ok := p.quoted('\'', false); !next(patterns, p.unquote(start), ok && p.inVariant == 0 && counted()) {
				return nil
			}
		case p.eat("SKIP "):
			if name, ok := p.path(); !next(skipped, name, ok && p.inVariant == 0 && counted()) {
				return nil
			}
		default:
			// ClickHouse reads its keywords in any case, so a path that
			// begins with one in another case is not a typed path to it.
			start := p.pos
			name, ok := p.path()
			first, _, _ := strings.Cut(p.s[start:p.pos], ".")
			if !next(typed, name, ok && !strings.EqualFold(first, "skip") && p.inVariant == 0 && p.eat(" ")) {
				return nil
			}
			element := p.typ(depth + 1)
			if element == nil {
				return nil
			}
			t.elems = append(t.elems, element)
		}
		if p.eat(")") {
			return t
		}
		if !p.eat(", ") {
			return nil
		}
	}
}

// path consumes a JSON path, identifiers joined by dots or a backquoted
// name, and returns the name it stands for.
func (p *nativeTypeParser) path() (string, bool) {
	start := p.pos
	if p.quoted('`', false) {
		name := p.unquote(start)
		return name, name != ""
	}
	for p.word(true) != "" && p.eat(".") {
	}
	return p.s[start:p.pos], p.pos > start && p.s[p.pos-1] != '.'
}

// unquote returns what the quoted token from start to the cursor stands for:
// its text without the quotes and without the backslash before an escaped
// byte.
func (p *nativeTypeParser) unquote(start int) string {
	if p.pos-start < 2 {
		return ""
	}
	var text strings.Builder
	for i := start + 1; i < p.pos-1; i++ {
		if p.s[i] == '\\' {
			i++
		}
		text.WriteByte(p.s[i])
	}
	return text.String()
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
// a backquoted name. ClickHouse prints a name in another script as it is,
// between backquotes, so there the bytes of other scripts pass when they are
// valid UTF-8; the quote and the escapes are as for every quoted name. It
// leaves the cursor where it was when what stands there is no name but a
// type.
func (p *nativeTypeParser) fieldName() bool {
	start := p.pos
	quoted := p.quoted('`', true) && utf8.ValidString(p.s[start:p.pos])
	if (quoted || (p.pos == start && p.word(true) != "")) && p.eat(" ") {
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

// dynamicPrefix reads the structure of a Dynamic column: its serialization
// version and the names of the types its rows have. In the flat layout
// (version 3) a discriminator counts in the order the names are listed in,
// whatever that order is. The older layout (version 1) is a Variant over the
// listed types and a shared variant, in the order of their names, so its
// list is taken only in that order and under the rules of a Variant.
func (s *nativeSkipper) dynamicPrefix(t *nativeType) (err error) {
	if t.version, err = s.u64(); err != nil {
		return err
	}
	if t.version != 1 && t.version != 3 {
		return fmt.Errorf("%w: Dynamic serialization version %d", ErrUnsupportedResultType, t.version)
	}
	variant := t.version == 1
	if variant {
		// The limit on the types; the count that follows is what matters.
		if _, err := s.uvarint(); err != nil {
			return err
		}
	}
	count, err := s.uvarint()
	if err != nil {
		return err
	}
	if variant && count > 254 {
		return fmt.Errorf("%w: Dynamic column declares %d types", ErrMalformed, count)
	}
	const shared = "SharedVariant"
	previous, sharedPlaced := "", !variant
	placeShared := func() {
		t.dynamic, sharedPlaced = append(t.dynamic, &nativeType{kind: nativeString}), true
	}
	for i := uint64(0); i < count; i++ {
		// A type costs a node whether or not its name can be read.
		if s.nodes++; s.nodes > maxNativeTypeNodes {
			return fmt.Errorf("%w: Dynamic column declares %d types", ErrPacketTooLarge, count)
		}
		// The name and its length are bytes of the block like any other.
		length, err := s.uvarint()
		if err != nil {
			return err
		}
		if length > min(s.budget, strReadChunk) {
			return s.tooLarge(length, 1)
		}
		s.budget -= length
		text := make([]byte, length) // at most strReadChunk
		if err := s.r.ReadFull(text); err != nil {
			return err
		}
		name := string(text)
		if variant {
			if (i > 0 && name <= previous) || name == shared {
				return fmt.Errorf("%w: Dynamic column lists type %.64q after %.64q", ErrMalformed, name, previous)
			}
			if previous = name; !sharedPlaced && name > shared {
				placeShared()
			}
		}
		element, err := s.parseAt(name, t.depth+1, variant)
		if err != nil {
			return err
		}
		// The older layout is a Variant, which holds no Variant.
		if variant && element.kind == nativeVariant {
			return fmt.Errorf("%w: Dynamic column lists a Variant among the types of a Variant", ErrMalformed)
		}
		t.dynamic = append(t.dynamic, element)
	}
	if !sharedPlaced {
		placeShared()
	}
	if variant {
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

// jsonPrefix reads the structure of a JSON column: its serialization version
// and its dynamic paths, each of which is a Dynamic column, in the order
// they are listed in. Version 3 is the flat layout, version 0 the older one,
// which has shared data after the paths; in version 1 every row is a string.
func (s *nativeSkipper) jsonPrefix(t *nativeType) (err error) {
	if t.version, err = s.u64(); err != nil {
		return err
	}
	switch t.version {
	case 1:
		return nil
	case 0:
		// The limit on the dynamic paths; the count is what matters.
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
		for _, columns := range [][]*nativeType{t.elems, t.dynamic} {
			for _, column := range columns {
				if err := s.data(column, rows); err != nil {
					return err
				}
			}
		}
		if t.version == 0 {
			// The shared data, an offset a row. The drivers write none
			// behind the offsets, and a block that has some is in a layout
			// not known here.
			return s.each(rows, 8, func(offset uint64) error {
				if offset != 0 {
					return fmt.Errorf("%w: JSON column with shared data", ErrUnsupportedResultType)
				}
				return nil
			})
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

// variants reads a discriminator of width bytes for each row, which names
// the type that has the row's value or is the NULL mark, then the values of
// each type for the rows that chose it.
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

// uvarint reads a length or a count. It takes the shortest encoding only,
// which is what every writer emits: a longer one is refused, so that each
// byte read is a byte charged and no reader has to be asked how far past a
// number it reads.
func (s *nativeSkipper) uvarint() (uint64, error) {
	var v uint64
	for i := 0; ; i++ {
		if s.budget == 0 {
			return 0, s.tooLarge(1, 1)
		}
		b, err := s.r.ReadByte()
		if err != nil {
			return 0, err
		}
		s.budget--
		v |= uint64(b&0x7f) << (7 * i)
		switch {
		case i == 9 && b > 1:
			return 0, fmt.Errorf("%w: a length of more than 64 bits", ErrMalformed)
		case b >= 0x80:
		case b == 0 && i > 0:
			return 0, fmt.Errorf("%w: a length in an encoding longer than it needs", ErrMalformed)
		default:
			return v, nil
		}
	}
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
		fmt.Fprintf(&b, "%c", "FSNATLVDJ"[t.kind])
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
