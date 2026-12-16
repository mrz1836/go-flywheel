package core

import (
	"database/sql/driver"
	"encoding/json"
	"fmt"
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
