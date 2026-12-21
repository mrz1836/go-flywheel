package opsapi

import (
	"context"
	"encoding/json"
	"net/http"
	"slices"

	flywheel "github.com/mrz1836/go-flywheel"
)

// maxBodyBytes is the largest write body: 8 MiB, which holds a bulk action's
// MaxBulkJobs ids (100,000 of them, about 4 MB) with room to spare.
const maxBodyBytes = 8 << 20

// writeIn is what a write route's control runs with.
type writeIn struct {
	// db is Config.DB: a write never goes to ReadDB.
	db flywheel.Executor
	// cfg is the handler's configuration.
	cfg *Config
	// r is the request, for its path values and headers.
	r *http.Request
	// body is the decoded body, a pointer to the route's request type.
	body any
}

// path returns the request's path wildcard name.
func (in *writeIn) path(name string) string { return in.r.PathValue(name) }

// writeFunc runs a write route's control, returning its result: nil for a
// route that answers 204. A result-bearing control that fails after progress
// returns the progress beside its error.
type writeFunc func(ctx context.Context, in *writeIn) (any, error)

// writer adapts a control taking the route's request type B to a writeFunc.
func writer[B any](f func(ctx context.Context, in *writeIn, b *B) (any, error)) writeFunc {
	return func(ctx context.Context, in *writeIn) (any, error) {
		b, _ := in.body.(*B)
		return f(ctx, in, b)
	}
}

// peekKinds fills t.Kinds from a replay body's kinds, leniently: a body that
// does not decode names nothing, and the strict decode after Authorize refuses
// it.
func peekKinds(body []byte, t *Target) {
	var b struct {
		Kinds []string `json:"kinds"`
	}
	_ = json.Unmarshal(body, &b)
	t.Kinds = b.Kinds
}

// peekQuery fills t.Kinds and t.Queues from a bulk body's query, leniently.
func peekQuery(body []byte, t *Target) {
	var b struct {
		Query struct {
			Kinds  []string `json:"kinds"`
			Queues []string `json:"queues"`
		} `json:"query"`
	}
	_ = json.Unmarshal(body, &b)
	t.Kinds, t.Queues = b.Query.Kinds, b.Query.Queues
}

// previewReplay reports what the replay b describes would change, under
// parent when it is set: a BulkJobs dry run of the same jobs, as a forced retry
// of the states the replay targets. It refuses first what the replay refuses,
// in the replay's order.
func previewReplay(ctx context.Context, db flywheel.Executor, parent string, b *replayRequest) (flywheel.BulkResult, error) {
	spec, err := replayPreviewSpec(parent, b)
	if err != nil {
		return flywheel.BulkResult{}, err
	}
	return flywheel.BulkJobs(ctx, db, spec)
}

// replayPreviewSpec is the dry run that previews the replay b describes under
// parent, or the error the replay refuses it with.
func replayPreviewSpec(parent string, b *replayRequest) (flywheel.BulkSpec, error) {
	states := b.States
	if len(states) == 0 {
		states = []flywheel.JobState{flywheel.StateDiscarded}
	}
	switch {
	case parent == "" && len(b.Kinds) == 0 && b.FailedSince.IsZero():
		return flywheel.BulkSpec{}, flywheel.ErrReplayUnbounded
	case slices.Contains(states, flywheel.StateRunning):
		return flywheel.BulkSpec{}, &flywheel.ValidationError{Field: "states", Message: "must not name running"}
	case !b.Force && slices.Contains(states, flywheel.StateSucceeded):
		return flywheel.BulkSpec{}, flywheel.ErrJobTerminal
	}
	retry := b.retryOptions.opts()
	retry.Force = true
	return flywheel.BulkSpec{
		Query: flywheel.JobQuery{
			States: states, Kinds: b.Kinds, ParentJobID: parent, FinalizedFrom: b.FailedSince,
		},
		Action: flywheel.BulkRetry, DryRun: true, MaxJobs: flywheel.MaxBulkJobs, BatchSize: b.BatchSize,
		Retry: retry, Stagger: b.Stagger.value(),
	}, nil
}
