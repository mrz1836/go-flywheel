package flywheeltest

import core "github.com/mrz1836/go-flywheel/internal/core"

// WithEnded returns a copy of job that follows ended, for a unit test that calls a worker's
// Work itself. The copy's Ended returns ended, as it does for a job the runtime enqueued as a
// continuation:
//
//	job := flywheeltest.WithEnded(&flywheel.Job[ChargeInvoice]{Args: ChargeInvoice{InvoiceID: 42}},
//		flywheel.EndedJob{JobID: "charge-1", Reason: flywheel.ReasonFailed})
//	_, err := worker.Work(t.Context(), job)
//
// Set what the worker reads, on the job as well: Logger is nil on a Job no runner built.
// EndedJob.StillEnded finds no job with such an id in the test's database, and says that it is
// still ended, since a job that is gone was not retried.
//
// To see the runtime enqueue the job, run what it follows in an Env, and find it with
// RequireJob.
func WithEnded[A core.Args](job *core.Job[A], ended core.EndedJob) *core.Job[A] {
	return core.WithEnded(job, ended)
}
