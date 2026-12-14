package core

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

// TestSQLArgsBindListText pins the text bindList writes: one placeholder per
// element, numbered on from the values already bound, spelled as GORM spelled
// an expanded slice, and (NULL) for an empty list.
func TestSQLArgsBindListText(t *testing.T) {
	t.Parallel()
	var a sqlArgs
	assert.Equal(t, "$1", a.bind("first"))
	assert.Equal(t, "($2,$3,$4)", a.bindList([]string{"a", "b", "c"}))
	assert.Equal(t, "(NULL)", a.bindList(nil))
	assert.Equal(t, "($5)", a.bindList([]string{"d"}))
	assert.Equal(t, []any{"first", "a", "b", "c", "d"}, a.vals)

	ids := make([]string, 1000)
	var big sqlArgs
	list := big.bindList(ids)
	assert.True(t, strings.HasPrefix(list, "($1,$2,"))
	assert.True(t, strings.HasSuffix(list, ",$999,$1000)"))
	assert.Len(t, big.vals, 1000)
}

// TestWriteValueRowsText pins the tuples writeValueRows writes.
func TestWriteValueRowsText(t *testing.T) {
	t.Parallel()
	var b strings.Builder
	writeValueRows(&b, 2, 3)
	assert.Equal(t, "($1, $2, $3), ($4, $5, $6)", b.String())
	b.Reset()
	writeValueRows(&b, 1, 1)
	assert.Equal(t, "($1)", b.String())
}
