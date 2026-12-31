package flywheeltest

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"testing"

	core "github.com/mrz1836/go-flywheel/internal/core"
)

// EnqueuedJob is one stored job and its decoded args.
//
// Its fields are the job's: job.ID, job.Queue, job.State, and the rest of
// JobDetail. Args is the exception. job.Args is the decoded value, so
// job.Args.OrderID reads one field, and the JSON it was decoded from is
// job.JobDetail.Args. job.State is a string, so compare it with
// string(flywheel.StateAvailable).
type EnqueuedJob[A core.Args] struct {
	core.JobDetail

	// Args is the job's args, decoded as its worker receives them.
	Args A
}

// RequireEnqueued fails the test unless exactly one job has these args and every
// option set in want, and returns that job. The failure shows the jobs that were
// enqueued instead. For each it names the first difference in the args, and every
// option that differs.
//
// db is any executor. Pass a transaction to see what the code under test
// enqueued in it before it commits. Pass the pool to see what everyone else sees.
//
// A job counts in any state, so the check still holds after the job ran. A
// deleted job does not count.
//
// The args must be equal as JSON values: key order, spaces and the form of a
// number make no difference, but a nil slice is null and an empty one is [], and
// one instant in two time zones is two texts. A field that JSON leaves out, one
// that is not exported or has the tag json:"-", is neither stored nor compared.
// When such a field is set and nothing else is stored, the check fails, since any
// job of the kind would match. To match some of the args only, range over
// Enqueued.
//
// An option left zero in want is not checked. To check that one is zero, look at
// the job this returns. The others are compared with the job as it is now. Since
// the insert, a retry, a snooze or a job control may have changed MaxAttempts,
// Priority, ScheduleAt, ExpiresAt or ExpiresIn, so check those before the job runs.
//
//   - Queue, Priority, MaxAttempts, ExecutorClass, UniqueKey, UniqueActiveKey
//     and Parent must be equal.
//   - Timeout is compared in whole milliseconds, as it is stored. A negative one
//     wants a job without a timeout, as it does in an insert.
//   - ScheduleAt and ExpiresAt are compared to the microsecond. ExpiresIn is compared
//     with the time from when the job is due to its expiry, whichever of the two options
//     the insert was given. That may be longer by a tenth, or by a second when that is
//     more: on PostgreSQL a job without a ScheduleAt is due from the start of its
//     transaction, and its ExpiresIn counts from the insert. A negative one wants a job
//     that never expires.
//   - Tags must all be on the job, which may have more.
//   - Metadata must all be in the job's metadata, each key with an equal value.
//     The job may have more keys.
//   - RequestID must be the request id in the job's metadata.
//   - OnEnd must all be on the job, which may have more. On, Kind and Args must be
//     equal, where nil Args want a continuation that is passed the job's own. Its other
//     fields are checked when they are set.
//   - Exec must be nil. It says where to write a job, and db says where to look.
func RequireEnqueued[A core.Args](t testing.TB, db core.Executor, args A, want core.InsertOpts) EnqueuedJob[A] {
	t.Helper()
	kind := kindOf(t, args)
	wanted := newWantedJob(t, args, want)
	var matching, others []candidate
	for _, job := range loadJobs(t, db, listJobs(t, db, core.JobQuery{Kinds: []string{kind}})) {
		c := wanted.compare(job)
		if len(c.differences) == 0 {
			matching = append(matching, c)
		} else {
			others = append(others, c)
		}
	}
	switch len(matching) {
	case 1:
		return decodeJob[A](t, matching[0].job)
	case 0:
		t.Fatal(noMatchMessage(t, db, kind, wanted, others))
	default:
		t.Fatal(manyMatchesMessage(kind, wanted, matching))
	}
	return EnqueuedJob[A]{}
}

// RequireNotEnqueued fails the test if any job of A's kind was enqueued, whatever
// its args and state, and shows the jobs that were. A deleted job does not count.
// To rule out one job among others of its kind, range over Enqueued.
//
// db is any executor. Pass the pool while a transaction is open to prove that
// nobody else sees its jobs yet.
//
// A's Kind is asked on a zero value, or on a pointer to one when A is a pointer
// type.
func RequireNotEnqueued[A core.Args](t testing.TB, db core.Executor) {
	t.Helper()
	var args A
	kind := kindOf(t, args)
	found := listJobs(t, db, core.JobQuery{Kinds: []string{kind}})
	if len(found) == 0 {
		return
	}
	shown := loadJobs(t, db, found[:min(len(found), maxJobsShown)])
	t.Fatal(notWantedMessage(kind, shown, len(found)))
}

// Enqueued returns every job of A's kind, oldest first, with its args decoded.
// Use it to match part of the args, to count jobs, or to check their order. A job
// counts in any state, unless it is deleted. db is any executor, a transaction
// included.
//
// It fails the test when a job's args don't decode into A, since the job's
// worker could not read them either.
//
// A's Kind is asked on a zero value, or on a pointer to one when A is a pointer
// type.
func Enqueued[A core.Args](t testing.TB, db core.Executor) []EnqueuedJob[A] {
	t.Helper()
	var args A
	found := loadJobs(t, db, listJobs(t, db, core.JobQuery{Kinds: []string{kindOf(t, args)}}))
	jobs := make([]EnqueuedJob[A], len(found))
	for i, job := range found {
		jobs[i] = decodeJob[A](t, job)
	}
	return jobs
}

// RequireJob fails the test unless exactly one job matches q, and returns that job with its
// args decoded into A. It finds the jobs RequireEnqueued can't, whose kind is not their args'
// own: a continuation, such as an undo, gets the args of the job it follows.
//
//	undo := flywheeltest.RequireJob[ReserveStock](t, db, flywheel.JobQuery{
//		Kinds: []string{"release_stock"}, SourceJobID: reserve.Job.ID,
//	})
//
// The failure shows the jobs that match, or what there is instead: whether the job of
// q.SourceJobID has ended, and what followed it.
//
// Every filter of q counts, and an empty q matches any job. Sort, Cursor and Limit, which
// say how to read a page, make no difference, and Deleted must be false. db is any executor,
// a transaction included. To check that nothing matches, use flywheel.CountJobs.
func RequireJob[A core.Args](t testing.TB, db core.Executor, q core.JobQuery) EnqueuedJob[A] {
	t.Helper()
	if q.Deleted {
		t.Fatal("RequireJob finds no deleted job, since nothing runs one: leave JobQuery.Deleted false")
	}
	q.Sort, q.Cursor, q.Limit = "", "", 0
	found := listJobs(t, db, q)
	switch len(found) {
	case 1:
		if jobs := loadJobs(t, db, found); len(jobs) == 1 {
			return decodeJob[A](t, jobs[0])
		}
		t.Fatal(noJobMessage(t, db, q)) // it was deleted since it was listed
	case 0:
		t.Fatal(noJobMessage(t, db, q))
	default:
		t.Fatal(manyJobsMessage(q, loadJobs(t, db, found[:min(len(found), maxJobsShown)]), len(found)))
	}
	return EnqueuedJob[A]{}
}

// kindNamer is the method that names a job's kind.
type kindNamer interface{ Kind() string }

// kindOf returns the kind args name, as an insert reads it. A nil pointer is
// asked through a pointer to a zero value instead, as the runtime asks a type
// whose args it doesn't have.
func kindOf[A core.Args](t testing.TB, args A) string {
	t.Helper()
	typ := reflect.TypeFor[A]()
	if typ.Kind() == reflect.Interface {
		t.Fatalf("args type %s is an interface: use the type the job is enqueued with", typ)
	}
	if typ.Kind() == reflect.Pointer && reflect.ValueOf(args).IsNil() {
		args, _ = reflect.New(typ.Elem()).Interface().(A)
	}
	namer, ok := any(args).(kindNamer)
	if !ok {
		if pointer := reflect.PointerTo(typ); pointer.Implements(reflect.TypeFor[kindNamer]()) {
			t.Fatalf("args type %s has no Kind() string method, but %s does: use the pointer, as the code that enqueues the job must",
				typ, pointer)
		}
		t.Fatalf("args type %s has no Kind() string method, which names the kind of job", typ)
	}
	kind := namer.Kind()
	if kind == "" {
		t.Fatalf("args type %s names an empty kind, which no job has: if its Kind reads a field, set the field, "+
			"or use RequireEnqueued, which is given the args", typ)
	}
	return kind
}

// listJobs returns every job q matches, oldest first. Like loadJobs, it reads on
// a context of its own, so that a check works in a t.Cleanup too.
func listJobs(t testing.TB, db core.Executor, q core.JobQuery) []core.JobListItem {
	t.Helper()
	q.Sort, q.Limit = core.JobSortOldest, core.MaxReadLimit
	var jobs []core.JobListItem
	for {
		page, err := core.QueryJobs(context.Background(), db, q)
		if err != nil {
			t.Fatal(failedReadMessage(db, "the jobs table", err))
		}
		jobs = append(jobs, page.Items...)
		if page.NextCursor == "" {
			return jobs
		}
		q.Cursor = page.NextCursor
	}
}

// loadJobs returns each listed job in full, its args included whatever their
// size. A job deleted since it was listed is left out.
func loadJobs(t testing.TB, db core.Executor, listed []core.JobListItem) []core.JobDetail {
	t.Helper()
	jobs := make([]core.JobDetail, 0, len(listed))
	for _, item := range listed {
		job, err := core.GetJobWithOptions(context.Background(), db, item.ID, core.GetJobOpts{MaxArgsBytes: -1})
		if errors.Is(err, core.ErrJobNotFound) {
			continue
		}
		if err != nil {
			t.Fatal(failedReadMessage(db, "job "+item.ID, err))
		}
		jobs = append(jobs, job)
	}
	return jobs
}

// decodeJob decodes job's args as its worker receives them: args that are empty
// are the zero value.
func decodeJob[A core.Args](t testing.TB, job core.JobDetail) EnqueuedJob[A] {
	t.Helper()
	decoded := EnqueuedJob[A]{JobDetail: job}
	if len(job.Args) > 0 {
		if err := json.Unmarshal(job.Args, &decoded.Args); err != nil {
			t.Fatalf("job %s has args that don't decode into %s: %v\n  args %s", job.ID, reflect.TypeFor[A](), err, showArgs(job))
		}
	}
	return decoded
}

// decodeJSON returns the JSON value in text, its numbers kept as they are
// written.
func decodeJSON(text []byte) (any, error) {
	if err := json.Unmarshal(text, new(json.RawMessage)); err != nil {
		return nil, err // the text is not one whole JSON value, which a Decoder may not notice
	}
	decoder := json.NewDecoder(bytes.NewReader(text))
	decoder.UseNumber()
	var value any
	err := decoder.Decode(&value)
	return value, err
}
