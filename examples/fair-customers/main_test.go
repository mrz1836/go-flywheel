package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// workshop builds the reports of a test, and knows how many of each customer it built at once.
type workshop struct {
	mu       sync.Mutex
	building map[string]int
	most     map[string]int
	done     []string // the customers, in the order that their reports were done
}

func newWorkshop() *workshop { return &workshop{building: map[string]int{}, most: map[string]int{}} }

// build takes a while for each report, as the real work does.
func (w *workshop) build(_ context.Context, report BuildReport) error {
	w.mu.Lock()
	w.building[report.Customer]++
	w.most[report.Customer] = max(w.most[report.Customer], w.building[report.Customer])
	w.mu.Unlock()
	time.Sleep(50 * time.Millisecond)
	w.mu.Lock()
	defer w.mu.Unlock()
	w.building[report.Customer]--
	w.done = append(w.done, report.Customer)
	return nil
}

// built is the customers whose reports are done.
func (w *workshop) built() []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]string(nil), w.done...)
}

// start runs a copy of the service on db until the test ends, and returns its handler.
func start(t *testing.T, db flywheel.Executor, hub *flywheel.Wakeups, shop *workshop) http.Handler {
	t.Helper()
	ctx, stop := context.WithCancel(context.Background())
	node, handler, err := newService(ctx, db, hub, shop.build)
	require.NoError(t, err)
	ended := make(chan error, 1)
	go func() { ended <- node.Run(ctx) }()
	t.Cleanup(func() {
		stop()
		assert.NoError(t, <-ended)
	})
	return handler
}

// order asks a copy for reports, and expects the answer.
func order(t *testing.T, handler http.Handler, path string, want int) {
	t.Helper()
	answer := httptest.NewRecorder()
	handler.ServeHTTP(answer, httptest.NewRequestWithContext(t.Context(), http.MethodPost, path, nil))
	require.Equal(t, want, answer.Code, "%s: %s", path, answer.Body)
}

// requireFairShares expects that Bo's one report was not the last, though Ada had asked for eight before
// it, and that never more than two of hers were built at once.
func requireFairShares(t *testing.T, shop *workshop) {
	t.Helper()
	require.Eventually(t, func() bool { return len(shop.built()) == 9 }, 30*time.Second, 10*time.Millisecond, "nine reports")
	assert.Contains(t, shop.built()[:5], "bo")
	assert.Equal(t, 2, shop.most["ada"], "two of hers at once, and no more")
}

// TestServiceSharesTheSlots runs the service on a SQLite database, with a hub for the one process.
func TestServiceSharesTheSlots(t *testing.T) {
	t.Parallel()
	shop := newWorkshop()
	handler := start(t, flywheeltest.NewDB(t), flywheel.NewWakeups(), shop)
	order(t, handler, "/reports/ada?count=8", http.StatusAccepted)
	order(t, handler, "/reports/bo", http.StatusAccepted)
	order(t, handler, "/reports/bo?count=many", http.StatusBadRequest)
	requireFairShares(t, shop)
}
