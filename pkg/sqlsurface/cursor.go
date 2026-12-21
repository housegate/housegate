package sqlsurface

// Cursor reads the tokens of ScanWith one at a time, for a caller that
// decides on the first few and must not lex, or copy, the rest of a long
// statement. It lexes with ScanWith's rules and in ScanWith's order: a text
// ScanWith accepts yields the tokens of its Surfaces.Tokens, and a text
// ScanWith refuses yields that error where the cursor reaches the place.
// ScanWith returns nothing of a text it refuses; the cursor has by then
// returned the tokens that stand before the error.
type Cursor struct {
	SQL  string
	Pos  int
	Opts Options
}

// SkipIgnored moves Pos over whitespace and comments, to the first byte of
// the next token or to the end of the text. A comment that does not close and
// a `#` that opens no comment are errors.
func (c *Cursor) SkipIgnored() error {
	for c.Pos < len(c.SQL) {
		switch b := c.SQL[c.Pos]; {
		case isSpace(b):
			c.Pos++
		case b == '#' && !hasPrefixAt(c.SQL, c.Pos, "# ") && !hasPrefixAt(c.SQL, c.Pos, "#!"):
			return ErrBareHash
		case hasPrefixAt(c.SQL, c.Pos, "--") || hasPrefixAt(c.SQL, c.Pos, "//") || b == '#':
			c.Pos = consumeLineComment(c.SQL, c.Pos)
		case hasPrefixAt(c.SQL, c.Pos, "/*"):
			next, err := consumeBlockComment(c.SQL, c.Pos)
			if err != nil {
				return err
			}
			c.Pos = next
		default:
			return nil
		}
	}
	return nil
}

// Next returns the next token and leaves Pos just after it. ok is false at
// the end of the text.
func (c *Cursor) Next() (tok Token, ok bool, err error) {
	if err := c.SkipIgnored(); err != nil {
		return Token{}, false, err
	}
	if c.Pos >= len(c.SQL) {
		return Token{}, false, nil
	}
	var next int
	switch b := c.SQL[c.Pos]; {
	case b == '\'':
		next, tok.Text, err = consumeStringLiteral(c.SQL, c.Pos, c.Opts)
		tok.Kind = TokenString
	case b == '`' || b == '"':
		next, tok.Text, err = consumeQuotedIdentifier(c.SQL, c.Pos, b, c.Opts)
		tok.Kind = TokenQuoted
	case b == '$':
		if c.Pos > 0 && IsIdentifierByte(c.SQL[c.Pos-1]) {
			return Token{}, false, ErrStrayDollar
		}
		next, tok.Text, err = consumeHeredoc(c.SQL, c.Pos)
		tok.Kind = TokenString
	case b >= 0x80:
		return Token{}, false, ErrNonASCII
	case IsIdentifierByte(b):
		next = c.Pos + 1
		for next < len(c.SQL) && IsIdentifierByte(c.SQL[next]) {
			next++
		}
		tok = Token{Kind: TokenWord, Text: c.SQL[c.Pos:next]}
	default:
		next = c.Pos + 1
		tok = Token{Kind: TokenPunct, Text: c.SQL[c.Pos:next]}
	}
	if err != nil {
		return Token{}, false, err
	}
	c.Pos = next
	return tok, true, nil
}
