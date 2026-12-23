package flywheel_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// deploysWelcomeMail and deploysWelcomeMailer are the page's example worker,
// with every optional interface it shows.
type deploysWelcomeMail struct {
	UserID string `json:"user_id"`
}

func (deploysWelcomeMail) Kind() string { return "welcome_mail" }

type deploysWelcomeMailer struct{}

func (deploysWelcomeMailer) Kind() string { return "welcome_mail" }

func (deploysWelcomeMailer) Work(context.Context, *flywheel.Job[deploysWelcomeMail]) (flywheel.Result, error) {
	return flywheel.Result{}, nil
}

func (deploysWelcomeMailer) Description() string { return "Send the welcome email" }

func (deploysWelcomeMailer) ArgsSchema() (json.RawMessage, error) {
	return json.RawMessage(`{"type":"object","required":["user_id"]}`), nil
}

func (deploysWelcomeMailer) ExampleArgs() json.RawMessage {
	return json.RawMessage(`{"user_id":"u1"}`)
}

func (deploysWelcomeMailer) ValidateArgs(args deploysWelcomeMail) error {
	if args.UserID == "" {
		return errors.New("user_id is required")
	}
	return nil
}

func (deploysWelcomeMailer) Defaults() flywheel.InsertOpts {
	return flywheel.InsertOpts{Queue: "mail", MaxAttempts: 4, Timeout: 30 * time.Second, Tags: []string{"mail"}}
}

// TestDeploysGuideSnippets runs the page's snippets: a validated enqueue refuses
// what the page says it refuses, the published catalog reads back, and an insert
// takes the worker's defaults except where the call names its own.
func TestDeploysGuideSnippets(t *testing.T) {
	t.Parallel()
	ctx, db := t.Context(), flywheeltest.NewDB(t)
	client, reg := flywheel.NewClient(db), flywheel.NewRegistry()
	flywheel.Register(reg, deploysWelcomeMailer{})

	id, err := deploysValidatedEnqueue(ctx, client, reg, "welcome_mail", []byte(`{"user_id":"u1"}`))
	require.NoError(t, err)
	require.NotEmpty(t, id)
	_, err = deploysValidatedEnqueue(ctx, client, reg, "welcome_mial", []byte(`{}`))
	require.ErrorIs(t, err, flywheel.ErrUnknownKind)
	_, err = deploysValidatedEnqueue(ctx, client, reg, "welcome_mail", []byte(`{}`))
	require.ErrorIs(t, err, flywheel.ErrValidation)

	require.NoError(t, deploysPublishKinds(ctx, db, reg))
	kinds, err := flywheel.ListKinds(ctx, db)
	require.NoError(t, err)
	require.Len(t, kinds, 1)
	assert.Equal(t, "Send the welcome email", kinds[0].Description)

	require.NoError(t, deploysClientDefaults(ctx, db, reg, "u2"))
	urgent, err := flywheel.ListJobs(ctx, db, flywheel.ListJobsParams{Queue: "urgent"})
	require.NoError(t, err)
	require.Len(t, urgent, 1)
	assert.Equal(t, 4, urgent[0].MaxAttempts, "the attempts still come from Defaults")

	require.NoError(t, deploysReplay(ctx, db, time.Now().Add(-time.Hour)))
}

func deploysReplay(ctx context.Context, db flywheel.Executor, deployStart time.Time) error {
	// snippet:replay-new-kind
	res, err := flywheel.Replay(ctx, db, flywheel.ReplayOpts{
		Kinds:       []string{"new_kind"},
		FailedSince: deployStart,
	})
	// end snippet
	_ = res
	return err
}

func deploysValidatedEnqueue(
	ctx context.Context, client *flywheel.Client, reg *flywheel.Registry, kind string, args []byte,
) (string, error) {
	// snippet:validated-enqueue
	id, err := reg.Enqueue(ctx, client, kind, args, flywheel.InsertOpts{Priority: 5})
	switch {
	case errors.Is(err, flywheel.ErrUnknownKind):
		return "", fmt.Errorf("no such kind: %w", err)
	case errors.Is(err, flywheel.ErrValidation): // the args are refused; the error says why
		return "", err
	}
	// end snippet
	return id, err
}

func deploysPublishKinds(ctx context.Context, db flywheel.Executor, reg *flywheel.Registry) error {
	// snippet:publish-kinds
	// In the process that registers the workers, after Register:
	if err := flywheel.PublishKinds(ctx, db, reg); err != nil {
		return err
	}

	// Anywhere:
	kinds, err := flywheel.ListKinds(ctx, db) // []flywheel.KindRecord, sorted by kind
	// end snippet
	_ = kinds
	return err
}

func deploysClientDefaults(ctx context.Context, db flywheel.Executor, reg *flywheel.Registry, id string) error {
	type WelcomeMail = deploysWelcomeMail
	// snippet:client-defaults
	client := flywheel.NewClientWithOptions(db, flywheel.ClientOpts{Registry: reg})

	// Lands on "mail" with 4 attempts and a 30-second timeout.
	if _, err := flywheel.Insert(ctx, client, WelcomeMail{UserID: id}, flywheel.InsertOpts{}); err != nil {
		return err
	}

	// The caller's queue wins; the attempts and the timeout still come from Defaults.
	_, err := flywheel.Insert(ctx, client, WelcomeMail{UserID: id}, flywheel.InsertOpts{Queue: "urgent"})
	// end snippet
	return err
}
