package core

// EffectKey returns the idempotency key for one external effect of this job:
// the job's ID, a colon, and name. Pass it to a provider as the request's
// idempotency key, or insert it into your own ledger under a unique constraint,
// so an effect that already happened is recognized when the work runs again.
//
// The key is the same on every attempt of the job. A retry after an error, a
// snooze, an interruption by a shutdown, a reclaim of an expired lease, a forced
// retry of a finished job (RetryJobWithOptions with Force) and a replay all run the
// same job, so they all carry the same key. That is what separates it from RunID, which names one
// attempt and changes with each. Another job, even one with the same args, has
// other keys; to repeat an effect on purpose, enqueue a new job.
//
// name says which effect the key is for, so one job can key several. Use a
// constant for each call site, such as "charge" or "welcome-email". An empty
// name is allowed and returns the ID and a colon.
//
// The format is ID + ":" + name, unhashed and readable in a provider's
// dashboard. A retry may straddle an upgrade and must compute the same key, so
// the format will not change within the 0.x line without a release note. A Job
// a test builds by hand has an empty ID; set it, or the key is ":" + name.
//
// A provider keeps an idempotency key only for so long, often a day, and a
// request after that is a new request. For an effect that must never repeat,
// also record it in a table of your own whose key column holds EffectKey under
// a unique constraint, and insert the row before making the call. See
// docs/CONTRACT.md.
func (j *Job[A]) EffectKey(name string) string {
	return j.ID + ":" + name
}
