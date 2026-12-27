package flywheeltest

import core "github.com/mrz1836/go-flywheel/internal/core"

// WithEnded returns a copy of job that follows ended, for a unit test that calls a worker's
// Work itself. The copy's Ended returns ended, as it does for a job the runtime enqueued as a
// continuation:
//
//	job := flywheeltest.WithEnded(&flywheel.Job[ReserveStock]{Args: ReserveStock{OrderID: 42}},
//		flywheel.EndedJob{JobID: "reservation-1", Attempt: 1, Reason: flywheel.ReasonFailed})
//	_, err := worker.Work(t.Context(), job)
//
// Set what the worker reads, on the job as well: Logger is nil on a Job no runner built.
// EndedJob.StillEnded finds no job with such an id in the test's database, and says that it is
// still ended, since a job that is gone was not retried. With the id of a job that is there, it
// compares that job's attempt and time with Attempt and EndedAt, and says that it is not when
// you leave them out, so the worker skips its undo without a word.
//
// To see the runtime enqueue the job, run what it follows in an Env, and find it with
// RequireJob. For a real job, take ended from there too: it is the Ended of the job that
// RequireJob returns.
func WithEnded[A core.Args](job *core.Job[A], ended core.EndedJob) *core.Job[A] {
	return core.WithEnded(job, ended)
}
