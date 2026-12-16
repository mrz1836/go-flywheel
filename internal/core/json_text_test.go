package core

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestJSONTextBindsAndScansAsTheColumnsExpect pins how a JSON column's value
// crosses the driver: it binds as text, or NULL when empty, and a NULL column
// reads back as null, which the readers of nullable JSON columns decode.
func TestJSONTextBindsAndScansAsTheColumnsExpect(t *testing.T) {
	t.Parallel()

	v, err := jsonText(`{"to":"a@example.com"}`).Value()
	require.NoError(t, err)
	assert.Equal(t, `{"to":"a@example.com"}`, v, "binds as text")
	v, err = jsonText(nil).Value()
	require.NoError(t, err)
	assert.Nil(t, v, "an empty value binds as NULL")

	var j jsonText
	require.NoError(t, j.Scan(nil))
	assert.Equal(t, "null", j.String(), "NULL reads as null")

	buf := []byte(`[1,2]`)
	require.NoError(t, j.Scan(buf))
	buf[1] = '9'
	assert.Equal(t, "[1,2]", j.String(), "bytes are copied, not aliased")

	require.NoError(t, j.Scan(`{"a":1}`))
	assert.Equal(t, `{"a":1}`, j.String())

	at := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	require.NoError(t, j.Scan(at))
	assert.Equal(t, at.String(), j.String(), "a value with a String method is read as its text")

	require.Error(t, j.Scan(42), "a value with no text is refused")

	out, err := json.Marshal(struct{ Args jsonText }{Args: jsonText(`{"a":1}`)})
	require.NoError(t, err)
	assert.JSONEq(t, `{"Args":{"a":1}}`, string(out), "marshals as the JSON it holds")
	var back struct{ Args jsonText }
	require.NoError(t, json.Unmarshal(out, &back))
	assert.JSONEq(t, `{"a":1}`, back.Args.String())
}
