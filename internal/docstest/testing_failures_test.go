package docstest

import (
	"context"
	"fmt"
	"os"
	"regexp"
	"runtime"
	"strings"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/mrz1836/go-foundation/clock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// enqueueForTomorrow enqueues each invoice's email for a day from now.
func enqueueForTomorrow(t *testing.T, db flywheel.Executor, emails ...EmailInvoice) {
	t.Helper()
	tomorrow := time.Now().Add(24 * time.Hour)
	for _, email := range emails {
		_, err := flywheel.Insert(t.Context(), flywheel.NewClient(db), email, flywheel.InsertOpts{ScheduleAt: &tomorrow})
		require.NoError(t, err)
	}
}

// nineOClock is the time the guide's tests start at when they set one.
func nineOClock() time.Time { return time.Date(2026, 3, 2, 9, 0, 0, 0, time.UTC) }

// messageTB keeps the message a check fails with, in place of failing the test, and
// what it logs.
type messageTB struct {
	testing.TB

	message string
	logged  string
}

// Helper does nothing: the message is all that is kept.
func (*messageTB) Helper() {}

// Log keeps what is logged.
func (m *messageTB) Log(args ...any) { m.logged = fmt.Sprint(args...) }

// Fatal keeps the message and ends the goroutine, as a real one does.
func (m *messageTB) Fatal(args ...any) {
	m.message = fmt.Sprint(args...)
	runtime.Goexit()
}

// TestGuideTestingShowsRealFailures holds the failures the guide shows to the
// ones the helpers print, but for the ids and the delay of a retry, which is
// random. What Drain logs is held the same way.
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

	env := func(tb testing.TB) *flywheeltest.Env {
		worker := EmailInvoiceWorker{Send: func(context.Context, int) error { return errServerDown }}
		return flywheeltest.New(tb, flywheeltest.Config{Runner: RunnerConfig(db, worker), Start: nineOClock()})
	}
	retried := failure(func(tb testing.TB) {
		flywheeltest.Work(env(tb), EmailInvoice{InvoiceID: 42}, flywheel.InsertOpts{Queue: "mail"}).
			Require(tb, flywheel.StateSucceeded)
	})
	dayLater := clock.WithClock(ctx, clock.NewFixedClock(nineOClock().Add(24*time.Hour)))
	early, err := flywheel.Insert(dayLater, client, EmailInvoice{InvoiceID: 42}, flywheel.InsertOpts{Queue: "mail"})
	require.NoError(t, err)
	tooEarly := failure(func(tb testing.TB) { env(tb).RunJob(early) })

	// The jobs above are finished with, but for two.
	_, err = db.Exec(ctx, `UPDATE jobs SET state = 'succeeded'`)
	require.NoError(t, err)
	log := &messageTB{TB: t}
	left := env(log)
	held, err := flywheel.Insert(left.Context(), client, EmailInvoice{InvoiceID: 42}, flywheel.InsertOpts{Queue: "mail"})
	require.NoError(t, err)
	require.NoError(t, flywheel.PauseJob(left.Context(), db, held))
	_, err = flywheel.Enqueue(left.Context(), client, "archive_invoice", []byte(`{}`), flywheel.InsertOpts{Queue: "archive"})
	require.NoError(t, err)
	left.Drain()

	ids := regexp.MustCompile(`[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}`)
	delay := regexp.MustCompile(`next due 2026-03-02 09:00:0[01](\.\d+)? UTC, in [0-9.]+m?s`)
	fixed := func(failures []string) string {
		text := ids.ReplaceAllString(strings.Join(failures, "\n---\n"), "ID")
		return delay.ReplaceAllString(text, "next due SOON")
	}
	assert.Equal(t, fixed([]string{nearMisses, nothingYet, retried, tooEarly, log.logged}), fixed(shown))
}
