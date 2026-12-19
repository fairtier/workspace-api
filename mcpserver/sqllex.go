package mcpserver

import (
	"errors"
	"strings"
	"unicode"
	"unicode/utf8"
)

// A small SQL lexer for the read-only guard: just enough of DuckDB's
// (PostgreSQL-derived) lexical grammar to know what is a string, a quoted
// identifier, a comment, a keyword and a semicolon. Anything it cannot close
// (an unterminated string or comment) is an error, never a guess.

type tokKind int

const (
	tokIdent       tokKind = iota // bare word; text is upper-cased
	tokQuotedIdent                // "..."; text is the unquoted name
	tokString                     // '...', E'...', $tag$...$tag$; text is the content
	tokNumber
	tokParam // $1
	tokPunct // any other single character
)

type token struct {
	kind tokKind
	text string
}

func (t token) isPunct(s string) bool { return t.kind == tokPunct && t.text == s }

// isName reports whether t can name a function.
func (t token) isName() bool { return t.kind == tokIdent || t.kind == tokQuotedIdent }

func lexSQL(s string) ([]token, error) {
	var toks []token
	for i := 0; i < len(s); {
		t, next, err := lexOne(s, i)
		if err != nil {
			return nil, err
		}
		if t != nil {
			toks = append(toks, *t)
		}
		i = next
	}
	return toks, nil
}

// lexOne reads the token (or whitespace/comment, yielding nil) at s[i].
func lexOne(s string, i int) (*token, int, error) {
	if next, skipped, err := skipTrivia(s, i); skipped {
		return nil, next, err
	}
	return lexToken(s, i)
}

// skipTrivia skips whitespace or one comment at s[i], reporting whether it did.
func skipTrivia(s string, i int) (int, bool, error) {
	switch {
	case isSpace(s[i]):
		return i + 1, true, nil
	case strings.HasPrefix(s[i:], "--"):
		return skipLineComment(s, i), true, nil
	case strings.HasPrefix(s[i:], "/*"):
		next, err := skipBlockComment(s, i)
		return next, true, err
	default:
		return i, false, nil
	}
}

func lexToken(s string, i int) (*token, int, error) {
	c := s[i]
	switch {
	case c == '\'':
		return lexQuoted(s, i, '\'', tokString)
	case c == '"':
		return lexQuoted(s, i, '"', tokQuotedIdent)
	case (c == 'e' || c == 'E') && i+1 < len(s) && s[i+1] == '\'':
		return lexEscapeString(s, i+1)
	case c == '$':
		return lexDollar(s, i)
	case isIdentStart(c):
		return lexWord(s, i)
	case isDigit(c):
		return lexNumber(s, i)
	default:
		return &token{kind: tokPunct, text: string(c)}, i + 1, nil
	}
}

func isSpace(c byte) bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f' || c == '\v'
}

func isDigit(c byte) bool { return c >= '0' && c <= '9' }

// isIdentStart reports whether a byte may start a bare word. Every non-ASCII
// byte may — lexWord then decides per rune (isWordRune) and refuses what is
// not a letter — and so may be part of a dollar-quote tag, as in DuckDB's
// scanner (lexDollar then refuses it).
func isIdentStart(c byte) bool {
	return c == '_' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c >= utf8.RuneSelf
}

func isIdentPart(c byte) bool { return isIdentStart(c) || isDigit(c) || c == '$' }

// isWordRune reports whether a non-ASCII rune outside a string, quoted
// identifier or comment may be part of a bare word: a letter, digit or
// combining mark. DuckDB accepts Unicode identifiers, but it also reads
// Unicode white space as a separator, so "INSERT<NBSP>INTO" is an INSERT to
// DuckDB. Anything that is not plainly part of a word (white space, format
// characters such as a zero-width space or a byte-order mark, symbols,
// invalid UTF-8) is refused rather than guessed at: the guard must never take
// for one word what DuckDB reads as two.
func isWordRune(r rune) bool {
	return r != utf8.RuneError && (unicode.IsLetter(r) || unicode.IsDigit(r) || unicode.IsMark(r))
}

var errNonASCIISeparator = errors.New("a non-ASCII character that is not a letter appears outside a string or quoted identifier; use plain ASCII spaces and punctuation, or double-quote the name")

// skipLineComment skips a "--" comment, which DuckDB ends at \n or \r.
func skipLineComment(s string, i int) int {
	if j := strings.IndexAny(s[i:], "\n\r"); j >= 0 {
		return i + j + 1
	}
	return len(s)
}

// skipBlockComment skips a /* */ comment, which nests in DuckDB as in
// PostgreSQL: `/* a /* b */ SELECT */` is one comment.
func skipBlockComment(s string, i int) (int, error) {
	depth := 0
	for j := i; j+1 < len(s); j++ {
		switch s[j : j+2] {
		case "/*":
			depth++
			j++
		case "*/":
			depth--
			j++
			if depth == 0 {
				return j + 1, nil
			}
		}
	}
	return 0, errors.New("unterminated block comment")
}

// lexQuoted reads a '...' string or "..." identifier, where a doubled quote
// is an escaped one.
func lexQuoted(s string, i int, q byte, kind tokKind) (*token, int, error) {
	var b strings.Builder
	for j := i + 1; j < len(s); j++ {
		if s[j] != q {
			b.WriteByte(s[j])
			continue
		}
		if j+1 < len(s) && s[j+1] == q {
			b.WriteByte(q)
			j++
			continue
		}
		return &token{kind: kind, text: b.String()}, j + 1, nil
	}
	return nil, 0, errors.New("unterminated quoted string or identifier")
}

// lexEscapeString reads an E'...' string, where a backslash escapes the next
// character (so E'\” is one quote) and a doubled quote still works.
func lexEscapeString(s string, i int) (*token, int, error) {
	var b strings.Builder
	for j := i + 1; j < len(s); j++ {
		switch {
		case s[j] == '\\' && j+1 < len(s):
			b.WriteByte(s[j+1])
			j++
		case s[j] == '\'' && j+1 < len(s) && s[j+1] == '\'':
			b.WriteByte('\'')
			j++
		case s[j] == '\'':
			return &token{kind: tokString, text: b.String()}, j + 1, nil
		default:
			b.WriteByte(s[j])
		}
	}
	return nil, 0, errors.New("unterminated escape string")
}

// lexDollar reads a positional parameter ($1) or a dollar-quoted string
// ($$...$$ or $tag$...$tag$). A lone $ is punctuation.
func lexDollar(s string, i int) (*token, int, error) {
	j := i + 1
	if j < len(s) && isDigit(s[j]) {
		for j < len(s) && isDigit(s[j]) {
			j++
		}
		return &token{kind: tokParam, text: s[i:j]}, j, nil
	}
	for j < len(s) && s[j] != '$' && isIdentPart(s[j]) {
		j++
	}
	if j >= len(s) || s[j] != '$' {
		return &token{kind: tokPunct, text: "$"}, i + 1, nil
	}
	return lexDollarQuoted(s, s[i:j+1], j+1)
}

// lexDollarQuoted reads the body of a dollar-quoted string opened by delim,
// starting at s[body].
//
// DuckDB's scanner takes any non-ASCII byte as a tag character, but its
// Unicode-space normalisation may not, so a non-ASCII tag is refused rather
// than read one way or the other.
func lexDollarQuoted(s, delim string, body int) (*token, int, error) {
	if strings.IndexFunc(delim, func(r rune) bool { return r >= utf8.RuneSelf }) >= 0 {
		return nil, 0, errNonASCIISeparator
	}
	end := strings.Index(s[body:], delim)
	if end < 0 {
		return nil, 0, errors.New("unterminated dollar-quoted string")
	}
	return &token{kind: tokString, text: s[body : body+end]}, body + end + len(delim), nil
}

// lexWord reads a bare word: ASCII identifier characters and non-ASCII
// letters, digits and marks. It stops at any other non-ASCII rune, which the
// next lexOne then refuses.
func lexWord(s string, i int) (*token, int, error) {
	j := i
	for j < len(s) {
		if c := s[j]; c < utf8.RuneSelf {
			if !isIdentPart(c) {
				break
			}
			j++
			continue
		}
		r, size := utf8.DecodeRuneInString(s[j:])
		if !isWordRune(r) {
			break
		}
		j += size
	}
	if j == i {
		return nil, 0, errNonASCIISeparator
	}
	return &token{kind: tokIdent, text: strings.ToUpper(s[i:j])}, j, nil
}

// lexNumber reads a number. An e or E belongs to it only as an exponent
// (followed by a digit, or a sign and a digit): DuckDB reads "1EXPORT" as the
// number 1 and the word EXPORT, and so must this lexer.
func lexNumber(s string, i int) (*token, int, error) {
	j := i
	for j < len(s) && (isDigit(s[j]) || s[j] == '.' || s[j] == '_' || isExponent(s, j)) {
		j++
	}
	return &token{kind: tokNumber, text: s[i:j]}, j, nil
}

// isExponent reports whether s[j] belongs to an exponent: an e or E followed
// by a digit or by a sign and a digit, or that sign itself.
func isExponent(s string, j int) bool {
	if isSign(s[j]) {
		return j > 0 && isE(s[j-1]) && digitAt(s, j+1)
	}
	if !isE(s[j]) {
		return false
	}
	if j+1 < len(s) && isSign(s[j+1]) {
		return digitAt(s, j+2)
	}
	return digitAt(s, j+1)
}

func isE(c byte) bool              { return c == 'e' || c == 'E' }
func isSign(c byte) bool           { return c == '+' || c == '-' }
func digitAt(s string, k int) bool { return k < len(s) && isDigit(s[k]) }
