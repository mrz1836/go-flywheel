package docstest

import (
	"fmt"
	"os"
	"regexp"
	"runtime"
	"strings"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// enqueueForTomorrow enqueues each invoice's email for a day from now. It is here
// because the imports of guide_testing_test.go are those the guide shows.
func enqueueForTomorrow(t *testing.T, db flywheel.Executor, emails ...EmailInvoice) {
	t.Helper()
	tomorrow := time.Now().Add(24 * time.Hour)
	for _, email := range emails {
		_, err := flywheel.Insert(t.Context(), flywheel.NewClient(db), email, flywheel.InsertOpts{ScheduleAt: &tomorrow})
		require.NoError(t, err)
	}
}

// messageTB keeps the message a check fails with, in place of failing the test.
type messageTB struct {
	testing.TB

	message string
}

// Helper does nothing: the message is all that is kept.
func (*messageTB) Helper() {}

// Fatal keeps the message and ends the goroutine, as a real one does.
func (m *messageTB) Fatal(args ...any) {
	m.message = fmt.Sprint(args...)
	runtime.Goexit()
}

// TestGuideTestingShowsRealFailures holds the failures the guide shows to the
// ones the checks print, but for the ids.
func TestGuideTestingShowsRealFailures(t *testing.T) {
	t.Parallel()
	page, err := os.ReadFile("docs/guides/testing.md")
	require.NoError(t, err)
	var shown []string
	for _, block := range strings.Split(string(page), "```text\n")[1:] {
		text, _, _ := strings.Cut(block, "\n```")
		shown = append(shown, text)
	}

	ctx := t.Context()
	db := flywheeltest.NewDB(t)
	client := flywheel.NewClient(db)
	failure := func(check func(tb testing.TB)) string {
		tb, done := &messageTB{TB: t}, make(chan struct{})
		go func() {
			defer close(done)
			check(tb)
		}()
		<-done
		return tb.message
	}
	requireMail := func(tb testing.TB) {
		flywheeltest.RequireEnqueued(tb, db, EmailInvoice{InvoiceID: 42}, flywheel.InsertOpts{Queue: "mail"})
	}
	nothingYet := failure(requireMail)
	_, err = flywheel.Enqueue(ctx, client, "archive_invoice", []byte(`{}`), flywheel.InsertOpts{})
	require.NoError(t, err)
	for _, enqueued := range []struct {
		id    int
		queue string
	}{{41, "mail"}, {42, ""}} {
		_, err = flywheel.Insert(ctx, client, EmailInvoice{InvoiceID: enqueued.id}, flywheel.InsertOpts{Queue: enqueued.queue})
		require.NoError(t, err)
	}
	nearMisses := failure(requireMail)

	ids := regexp.MustCompile(`[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}`)
	assert.Equal(t,
		ids.ReplaceAllString(strings.Join([]string{nearMisses, nothingYet}, "\n---\n"), "ID"),
		ids.ReplaceAllString(strings.Join(shown, "\n---\n"), "ID"),
	)
}
