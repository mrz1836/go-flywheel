package core

import (
	"encoding/json"
	"fmt"
	"strings"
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

// jsonNumber is a number as JSON writes it, and whether jsonb refuses it.
type jsonNumber struct {
	text    string
	refused bool
}

// jsonNumbers are numbers on both sides of what jsonb stores: 131,072 digits before the
// point and 16,383 after it, counted once the exponent has moved the point.
func jsonNumbers() []jsonNumber {
	digits := func(n int) string { return "1" + strings.Repeat("2", n-1) }
	return []jsonNumber{
		{"0", false},
		{"-1", false},
		{"1.5e3", false},
		{"1e+308", false},
		{"-2.5E-300", false},
		{"1e131071", false},
		{"1e131072", true},
		{"1e200000", true},
		{"-1E+200000", true},
		{"99.5e131070", false},
		{"99.5e131071", true},
		{"0.001e131074", false},
		{"0.001e131075", true},
		{"1e-16383", false},
		{"1e-16384", true},
		{"12.34e-16381", false},
		{"12.34e-16382", true},
		{"1.50e-16381", false},
		{"1.50e-16382", true},
		{"0e200000", false},
		{"0e-16383", false},
		{"0e-16384", true},
		{"0.0e200000", false},
		{"1e99999999999999999999", true},
		{"0e99999999999999999999", true},
		{"0e2000000000", true},
		{"1e-99999999999999999999", true},
		{"0e1073741823", false},
		{"0e1073741824", true},
		{"1e-9223372036854775807", true},
		{"1e-9223372036854775808", true},
		{"0e-9223372036854775808", true},
		{"1.5e-9223372036854775807", true},
		{"0.05e-9223372036854775807", true},
		{digits(131072), false},
		{digits(131073), true},
		{digits(131073) + "e-1", false},
		{"0." + digits(16383), false},
		{"0." + digits(16384), true},
		{"0." + digits(16384) + "e1", false},
	}
}

func TestNumbersPostgresCannotStore(t *testing.T) {
	t.Parallel()
	for _, n := range jsonNumbers() {
		for _, format := range []string{"%s", `{"n":%s}`, `[1, %s ,2]`, `{"1e200000 \"1e200000":[%s]}`} {
			text := fmt.Sprintf(format, n.text)
			err := checkJSONNumbers([]byte(text))
			if n.refused {
				require.Error(t, err, "%.60s", text)
				assert.Less(t, len(err.Error()), 150, "a long number is cut short")
			} else {
				require.NoError(t, err, "%.60s", text)
			}
		}
	}
	require.NoError(t, checkJSONNumbers([]byte(`{"text":"1e200000","\\":"-1e200000","ok":[true,false,null,"e"]}`)))
	require.NoError(t, checkJSONNumbers(nil))
}

// TestJSONDepth proves arrays and objects count alike, siblings don't add up, and a string
// nests nothing, whatever it holds.
func TestJSONDepth(t *testing.T) {
	t.Parallel()
	for text, want := range map[string]int{
		``: 0, `1`: 0, `null`: 0, `"[[{"`: 0, `[]`: 1, `{}`: 1, `[[],[],{}]`: 2, `{"a":{"b":[1]},"c":[]}`: 3,
		`{"[[[":"]]]"}`: 1, `["\"[[", [1]]`: 2, `["\\", [[1]]]`: 3,
	} {
		assert.Equal(t, want, jsonDepth([]byte(text)), text)
	}
	assert.Equal(t, 900, jsonDepth(nestedArgs(900)))
}
