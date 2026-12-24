package brand

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestSpansMapsTerminalStyles(t *testing.T) {
	th := Light()
	assert.Equal(t, []span{
		{text: "id ", color: th.Ink},
		{text: "failed", color: th.Bad, bold: true},
		{text: " plain ", color: th.Ink},
		{text: "note", color: th.Muted},
	}, th.spans("id \x1b[1;31mfailed\x1b[0m plain \x1b[2mnote\x1b[m"))
}

func TestSpansRefusesUnknownStyle(t *testing.T) {
	assert.Panics(t, func() { Light().spans("\x1b[45mtext") })
}
