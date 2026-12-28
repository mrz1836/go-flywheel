package core

import (
	"bytes"
	"database/sql/driver"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"unicode/utf16"
	"unicode/utf8"
)

// jsonText is a JSON column's value: the bytes stored, as every row struct
// holds args, metadata, tags, outputs, continuations and log attributes.
//
// It binds as text on both dialects (PostgreSQL parses jsonb from it) and as
// NULL when empty. A NULL column scans to the JSON literal null, so a reader of
// a nullable column decodes one value either way. These are the semantics the
// runtime's statements and their readers rely on, among them storedJSON and the
// run progress reads.
type jsonText []byte

// Value implements driver.Valuer: the text, or NULL for an empty value.
func (j jsonText) Value() (driver.Value, error) {
	if len(j) == 0 {
		return nil, nil //nolint:nilnil // an empty JSON value binds as SQL NULL
	}
	return string(j), nil
}

// Scan implements sql.Scanner. NULL scans to null; a value with a String
// method, or a string, is read as its text; bytes are copied, since a driver
// may reuse the buffer it hands over.
func (j *jsonText) Scan(value any) error {
	if value == nil {
		*j = jsonText("null")
		return nil
	}
	if s, ok := value.(fmt.Stringer); ok {
		*j = jsonText(s.String())
		return nil
	}
	switch v := value.(type) {
	case []byte:
		var b []byte
		if len(v) > 0 {
			b = make([]byte, len(v))
			copy(b, v)
		}
		*j = b
	case string:
		*j = jsonText(v)
	default:
		return fmt.Errorf("jobs: scan a JSON column from %T", value)
	}
	return nil
}

// MarshalJSON implements json.Marshaler: the stored JSON as it is, or null when
// empty.
func (j jsonText) MarshalJSON() ([]byte, error) {
	return json.RawMessage(j).MarshalJSON()
}

// UnmarshalJSON implements json.Unmarshaler: it keeps a copy of the JSON given.
func (j *jsonText) UnmarshalJSON(b []byte) error {
	var raw json.RawMessage
	err := raw.UnmarshalJSON(b)
	*j = jsonText(raw)
	return err
}

// String returns the stored JSON as text.
func (j jsonText) String() string { return string(j) }

// storableText returns s with each NUL, and each run of bytes that is not UTF-8,
// replaced by U+FFFD. PostgreSQL refuses both in a text column, so text a worker
// supplies passes through it before a finalize writes it, on SQLite too, so the
// two record the same. Text that holds neither is returned as it is.
func storableText(s string) string {
	return strings.ReplaceAll(strings.ToValidUTF8(s, "\uFFFD"), "\x00", "\uFFFD")
}

// storableJSON is storableText for encoded JSON, in keys as in values. jsonb
// refuses the escape \u0000 and an escaped surrogate that is not half of a pair,
// which JSON itself allows, and the text it is parsed from must be UTF-8, which a
// json.RawMessage need not be. A backslash that is itself escaped starts no
// escape, so the text \\u0000, a backslash and five characters, is left alone. b
// must be valid JSON; it is never written to, and is returned as it is when there
// is nothing to replace.
func storableJSON(b []byte) []byte {
	if !utf8.Valid(b) {
		b = bytes.ToValidUTF8(b, []byte("\uFFFD"))
	}
	if !bytes.Contains(b, []byte(`\u0000`)) && !bytes.Contains(b, []byte(`\ud`)) && !bytes.Contains(b, []byte(`\uD`)) {
		return b
	}
	copied := false
	for i := 0; i < len(b); {
		next := bytes.IndexByte(b[i:], '\\')
		if next < 0 {
			break
		}
		i += next
		r, ok := unicodeEscape(b[i:])
		if !ok {
			i += 2 // a two-character escape, such as \n or \\
			continue
		}
		if utf16.IsSurrogate(r) {
			if low, ok := unicodeEscape(b[i+unicodeEscapeLen:]); ok && utf16.DecodeRune(r, low) != utf8.RuneError {
				i += 2 * unicodeEscapeLen
				continue
			}
		}
		if r == 0 || utf16.IsSurrogate(r) {
			if !copied {
				b, copied = slices.Clone(b), true
			}
			copy(b[i:], `\ufffd`)
		}
		i += unicodeEscapeLen
	}
	return b
}

// unicodeEscapeLen is the length of a JSON escape naming a code unit: \uXXXX.
const unicodeEscapeLen = len(`\u0000`)

// unicodeEscape returns the code unit that the escape b starts with names. ok is
// false when b starts with anything else.
func unicodeEscape(b []byte) (r rune, ok bool) {
	if len(b) < unicodeEscapeLen || b[0] != '\\' || b[1] != 'u' {
		return 0, false
	}
	n, err := strconv.ParseUint(string(b[2:unicodeEscapeLen]), 16, 16)
	return rune(n), err == nil
}

// The most digits of a number that jsonb stores, before the point and after it, wherever
// an exponent moves the point to: PostgreSQL's numeric has no more.
const (
	maxNumericWhole    = 131_072
	maxNumericFraction = 16_383
)

// checkJSONNumbers returns an error naming the first number in b, valid JSON, that jsonb
// can't store. JSON itself, and Go's encoder, know no limit. It reads b once, and looks
// closer only at a number with an exponent or with more digits than either limit allows.
func checkJSONNumbers(b []byte) error {
	for i := 0; i < len(b); i++ {
		switch c := b[i]; {
		case c == '"':
			for i++; b[i] != '"'; i++ {
				if b[i] == '\\' {
					i++
				}
			}
		case c == '-' || '0' <= c && c <= '9':
			end := i + 1
			for end < len(b) && bytes.IndexByte([]byte("0123456789.eE+-"), b[end]) >= 0 {
				end++
			}
			if number := b[i:end]; !fitsNumeric(number) {
				return fmt.Errorf("the number %s, which PostgreSQL can't store", truncate(string(number), 40))
			}
			i = end - 1
		}
	}
	return nil
}

// fitsNumeric reports whether PostgreSQL's numeric holds number, as JSON writes one.
func fitsNumeric(number []byte) bool {
	mantissa, exponent := number, 0
	if at := bytes.IndexAny(number, "eE"); at >= 0 {
		var err error
		mantissa = number[:at]
		if exponent, err = strconv.Atoi(string(number[at+1:])); err != nil || exponent > math.MaxInt32/2 ||
			exponent < -maxNumericFraction {
			return false // more than PostgreSQL reads, of zero too
		}
	} else if len(number) <= maxNumericFraction {
		return true
	}
	whole, fraction, _ := bytes.Cut(bytes.TrimPrefix(mantissa, []byte("-")), []byte("."))
	if len(fraction)-exponent > maxNumericFraction {
		return false
	}
	if first := bytes.TrimLeft(whole, "0"); len(first) > 0 {
		return len(first)+exponent <= maxNumericWhole
	}
	significant := bytes.TrimLeft(fraction, "0")
	return len(significant) == 0 || len(significant)-len(fraction)+exponent <= maxNumericWhole
}

// jsonDepth returns how deep arrays and objects are nested in b, valid JSON: 0 for a value
// that is neither.
func jsonDepth(b []byte) int {
	depth, deepest := 0, 0
	for i := 0; i < len(b); i++ {
		switch b[i] {
		case '"':
			for i++; b[i] != '"'; i++ {
				if b[i] == '\\' {
					i++
				}
			}
		case '[', '{':
			depth++
			deepest = max(deepest, depth)
		case ']', '}':
			depth--
		}
	}
	return deepest
}
