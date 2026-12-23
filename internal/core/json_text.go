package core

import (
	"bytes"
	"database/sql/driver"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"
)

// jsonText is a JSON column's value: the bytes stored, as every row struct
// holds args, metadata, tags, outputs, barrier specs and log attributes.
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

// storableJSON is storableText for encoded JSON, in keys as in values: jsonb
// refuses the escape \u0000, and the text it is parsed from must be UTF-8, which
// a json.RawMessage need not be. A backslash that is itself escaped starts no
// escape, so the text \\u0000, a backslash and five characters, is left alone. b
// is never written to, and is returned as it is when there is nothing to replace.
func storableJSON(b []byte) []byte {
	const nul, replacement = `\u0000`, `\ufffd`
	if !utf8.Valid(b) {
		b = bytes.ToValidUTF8(b, []byte("\uFFFD"))
	}
	copied := false
	for from := 0; ; {
		i := bytes.Index(b[from:], []byte(nul))
		if i < 0 {
			return b
		}
		i += from
		before := i
		for before > 0 && b[before-1] == '\\' {
			before--
		}
		if (i-before)%2 != 0 {
			from = i + 1
			continue
		}
		if !copied {
			b, copied = slices.Clone(b), true
		}
		from = i + copy(b[i:], replacement)
	}
}
