package flywheel_test

import (
	"net/http"
	"testing"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-foundation/testutil"
	"github.com/mrz1836/go-foundation/testutil/httpfake"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestFakeHTTPDoerIsGoFoundationsType proves flywheel.FakeHTTPDoer is the same
// type as go-foundation's testutil.FakeHTTPDoer and httpfake.FakeHTTPDoer: the
// assignments below compile only if it is, so a test that builds its fake any of
// those ways keeps working.
func TestFakeHTTPDoerIsGoFoundationsType(t *testing.T) {
	t.Parallel()
	var (
		viaTestutil *testutil.FakeHTTPDoer
		viaHTTPFake *httpfake.FakeHTTPDoer
		viaFlywheel *flywheel.FakeHTTPDoer
	)
	viaTestutil = flywheel.NewFakeHTTPDoer()
	viaHTTPFake = viaTestutil
	viaFlywheel = viaHTTPFake

	viaFlywheel.StubURL("https://example.com/report", http.StatusAccepted, "queued")
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "https://example.com/report", nil)
	require.NoError(t, err)
	resp, err := viaHTTPFake.Do(req)
	require.NoError(t, err)
	t.Cleanup(func() { _ = resp.Body.Close() })
	assert.Equal(t, http.StatusAccepted, resp.StatusCode)
	assert.Equal(t, 1, viaFlywheel.Calls())
}
