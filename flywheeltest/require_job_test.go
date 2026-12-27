package flywheeltest_test

import (
	"context"
	"errors"
	"testing"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// refundOrder is the kind that undoes a receipt, on the receipt's own args.
const refundOrder = "refund_order"

// undoRunner is the config of a runner on db that sends receipts, and undoes the ones that
// fail for good.
func undoRunner(db flywheel.Executor, send error, undone *[]flywheel.EndedJob) flywheel.RunnerConfig {
	registry := flywheel.NewRegistry()
	flywheel.RegisterFunc(registry, func(context.Context, *flywheel.Job[sendReceipt]) (flywheel.Result, error) {
		return flywheel.Result{}, send
	})
	flywheel.RegisterKindFunc(registry, refundOrder, func(_ context.Context, job *flywheel.Job[sendReceipt]) (flywheel.Result, error) {
		ended, _ := job.Ended()
		*undone = append(*undone, ended)
		return flywheel.Result{}, nil
	})
	return flywheel.RunnerConfig{DB: db, Registry: registry, Queues: []string{"default"}}
}

// TestRequireJobFindsWhatFollows proves RequireJob finds a job by a kind that is not its
// args' own, and by the job it follows, and returns it with its args decoded.
func TestRequireJobFindsWhatFollows(t *testing.T) {
	t.Parallel()
	checkRequireJob(t, flywheeltest.NewDB(t))
}

func checkRequireJob(t *testing.T, db flywheel.Executor) {
	t.Helper()
	var undone []flywheel.EndedJob
	env := flywheeltest.New(t, flywheeltest.Config{Runner: undoRunner(db, flywheel.Permanent(errors.New("no such address")), &undone)})
	undo := flywheel.InsertOpts{OnEnd: []flywheel.Continuation{{On: flywheel.EndFailure, Kind: refundOrder}}}
	first := flywheeltest.Work(env, sendReceipt{OrderID: 41}, undo)
	second := flywheeltest.Work(env, sendReceipt{OrderID: 42}, undo)

	job := flywheeltest.RequireJob[sendReceipt](t, db, flywheel.JobQuery{
		Kinds: []string{refundOrder}, SourceJobID: second.Job.ID,
	})
	assert.Equal(t, refundOrder, job.Kind)
	assert.Equal(t, sendReceipt{OrderID: 42}, job.Args)
	assert.Equal(t, second.Job.ID, job.SourceJobID)
	env.RunJob(job.ID).Require(t, flywheel.StateSucceeded)
	require.Len(t, undone, 1)
	assert.Equal(t, second.Job.ID, undone[0].JobID)

	byState := flywheeltest.RequireJob[sendReceipt](t, db, flywheel.JobQuery{
		Kinds: []string{refundOrder}, States: []flywheel.JobState{flywheel.StateAvailable},
		Sort: flywheel.JobSortFinished, Cursor: "not a cursor", Limit: 1,
	})
	assert.Equal(t, first.Job.ID, byState.SourceJobID, "how a page would be read makes no difference")

	tx := begin(t, db)
	insert(t, tx, resizeImage{Path: "a.png"}, flywheel.InsertOpts{})
	assert.Equal(t, "a.png", flywheeltest.RequireJob[resizeImage](t, tx, flywheel.JobQuery{Kinds: []string{"resize_image"}}).Args.Path)
}

// TestRequireJobSaysWhatIsThere proves the message of a failed check names what was asked
// for, and what there is instead.
func TestRequireJobSaysWhatIsThere(t *testing.T) {
	t.Parallel()
	checkRequireJobMessages(t, flywheeltest.NewDB(t))
}

func checkRequireJobMessages(t *testing.T, db flywheel.Executor) {
	t.Helper()
	find := func(q flywheel.JobQuery) string {
		return failure(t, func(tb testing.TB) { flywheeltest.RequireJob[sendReceipt](tb, db, q) })
	}
	refunds := flywheel.JobQuery{Kinds: []string{refundOrder}}
	assert.Equal(t, lines(
		`no job matches`,
		`  want  Kinds ["refund_order"]`,
		`  the jobs table is empty`,
		theOpenTransactionHint,
	), find(refunds))

	undo := flywheel.InsertOpts{OnEnd: []flywheel.Continuation{
		{On: flywheel.EndFailure, Kind: refundOrder}, {On: flywheel.EndAny, Kind: "log"},
	}}
	receipt := insert(t, db, sendReceipt{OrderID: 42}, undo)
	ofReceipt := flywheel.JobQuery{Kinds: []string{refundOrder}, SourceJobID: receipt}
	assert.Equal(t, lines(
		`no job matches`,
		`  want  Kinds ["refund_order"]   SourceJobID "`+receipt+`"`,
		`  the send_receipt job it should follow is available, so nothing follows it yet`,
		`  jobs there are: send_receipt (1)`,
		theOpenTransactionHint,
	), find(ofReceipt))

	require.NoError(t, flywheel.CancelJob(t.Context(), db, receipt))
	assert.Equal(t, lines(
		`no job matches`,
		`  want  Kinds ["alert"]   SourceJobID "`+receipt+`"`,
		`  the send_receipt job it should follow is cancelled, and is followed by log (1), refund_order (1)`,
		`  jobs there are: log (1), refund_order (1), send_receipt (1)`,
		theOpenTransactionHint,
	), find(flywheel.JobQuery{Kinds: []string{"alert"}, SourceJobID: receipt}))

	alone := insert(t, db, sendReceipt{OrderID: 43}, flywheel.InsertOpts{})
	require.NoError(t, flywheel.CancelJob(t.Context(), db, alone))
	assert.Equal(t, lines(
		`no job matches`,
		`  want  SourceJobID "`+alone+`"`,
		`  the send_receipt job it should follow is cancelled, and nothing follows it`,
		`  jobs there are: log (1), refund_order (1), send_receipt (2)`,
		theOpenTransactionHint,
	), find(flywheel.JobQuery{SourceJobID: alone}))
	assert.Contains(t, find(flywheel.JobQuery{SourceJobID: "01900000-0000-7000-8000-000000000000"}),
		"  the job it should follow is not in this database\n")

	refund := flywheeltest.RequireJob[sendReceipt](t, db, ofReceipt)
	log := flywheeltest.RequireJob[sendReceipt](t, db, flywheel.JobQuery{Kinds: []string{"log"}})
	assert.Equal(t, lines(
		`2 jobs match, want exactly one`,
		`  want  SourceJobID "`+receipt+`"`,
		`  found:`,
		`    `+refund.ID+`  available  args {"order_id":42}   queue default   kind refund_order`,
		`    `+log.ID+`  available  args {"order_id":42}   queue default   kind log`,
		`  if the code should enqueue them all, ask for more to pick one, or read them with flywheel.QueryJobs`,
	), find(flywheel.JobQuery{SourceJobID: receipt}))

	assert.Equal(t, "RequireJob finds no deleted job, since nothing runs one: leave JobQuery.Deleted false",
		find(flywheel.JobQuery{Deleted: true}))
	assert.Contains(t, find(flywheel.JobQuery{States: []flywheel.JobState{"lost"}}), `"lost" is not a job state`)
}
