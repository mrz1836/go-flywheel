package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/spf13/cobra"
)

// newEnqueueCmd builds `flywheel enqueue <kind> <json-args>`: enqueue one job of
// an arbitrary kind from a JSON payload. It is the seam for ad-hoc work and for
// triggering an exec/http job by hand (e.g. `enqueue exec '{"command":"..."}'`).
// A --unique collision fails the command with the id of the job holding the key,
// so an operator can inspect or wait on that job instead of hunting for it.
func newEnqueueCmd(configPath *string) *cobra.Command {
	var (
		queue, unique, limitKey string
		times                   jobTimeFlags
		priority                int
	)
	cmd := &cobra.Command{
		Use:   "enqueue <kind> <json-args>",
		Short: "Enqueue a single job from a JSON payload",
		Long: `The job runs once a runner that serves its queue is free, or from --at on. With
--expires-at or --expires-in it is not started at that time or later, and ends as
expired instead.

With --limit-key it starts when that limit has room for it: name=key counts it against
the budget of the key, and a name alone against the one budget of a limit without keys.

The command knows nothing of what a kind's worker declares: a job never expires
without --expires-at or --expires-in, and has the runtime's own queue, priority and
attempts, whatever the worker's Defaults say. The limit that they name holds all the
same, unless --limit-key gives another.`,
		Example: `  flywheel enqueue exec '{"command":"backup.sh"}' --at 2026-06-22T02:00:00Z
  flywheel enqueue code.send '{"to":"a@example.com"}' --expires-in 10m
  flywheel enqueue report.build '{"id":7}' --limit-key customer=42`,
		Args: cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			kind, payload := args[0], []byte(args[1])
			if !json.Valid(payload) {
				return fmt.Errorf("the args argument must be valid JSON")
			}
			opts := flywheel.InsertOpts{Queue: queue, UniqueKey: unique, Priority: priority}
			if err := times.apply(&opts); err != nil {
				return err
			}
			if cmd.Flags().Changed("limit-key") {
				var err error
				if opts.Limit, err = limitKeyFlag(limitKey); err != nil {
					return err
				}
			}

			_, db, err := loadAndOpen(cmd.Context(), *configPath)
			if err != nil {
				return err
			}
			defer db.close()

			id, err := flywheel.Enqueue(cmd.Context(), flywheel.NewClient(db.ex), kind, payload, opts)
			if err != nil {
				return describeCollision(nameLimitKeyFlag(nameExpiryFlag(err)))
			}
			_, _ = fmt.Fprintln(cmd.OutOrStdout(), id)
			return nil
		},
	}
	cmd.Flags().StringVar(&queue, "queue", "", "queue to enqueue on (default: default)")
	cmd.Flags().StringVar(&unique, "unique", "", "unique key for an idempotent enqueue")
	cmd.Flags().IntVar(&priority, "priority", 0, "priority; lower runs first")
	cmd.Flags().StringVar(&limitKey, "limit-key", "", "put the job under a limit: name=key, or a name alone for a limit without keys")
	cmd.Flags().StringVar(&times.at, "at", "", "schedule for a future RFC3339 time")
	cmd.Flags().StringVar(&times.expiresAt, "expires-at", "", "don't start the job at or after this RFC3339 time")
	cmd.Flags().StringVar(&times.expiresIn, "expires-in", "",
		"don't start the job more than this long after it is due (e.g. 90s, 10m, 2d)")
	return cmd
}

// jobTimeFlags are the flags that say when an enqueued job may start, as typed.
type jobTimeFlags struct{ at, expiresAt, expiresIn string }

// apply parses the flags given into opts. Whether the times fit each other is the library's to
// check, and nameExpiryFlag words its refusal.
func (f jobTimeFlags) apply(opts *flywheel.InsertOpts) error {
	if f.expiresAt != "" && f.expiresIn != "" {
		return errors.New("--expires-at and --expires-in: give one of them")
	}
	if f.at != "" {
		at, err := time.Parse(time.RFC3339, f.at)
		if err != nil {
			return fmt.Errorf("invalid --at (want RFC3339): %w", err)
		}
		opts.ScheduleAt = &at
	}
	if f.expiresAt != "" {
		at, err := time.Parse(time.RFC3339, f.expiresAt)
		if err != nil {
			return fmt.Errorf("invalid --expires-at (want RFC3339): %w", err)
		}
		if at.IsZero() {
			return errors.New("invalid --expires-at: it is the zero time: leave the flag out for no expiry")
		}
		opts.ExpiresAt = &at
	}
	if f.expiresIn != "" {
		in, err := parseHumanDuration(f.expiresIn)
		if err != nil {
			return fmt.Errorf("invalid --expires-in %q: %w", f.expiresIn, err)
		}
		// The library takes one below zero for no expiry, which no kind gives a job here.
		if in <= 0 {
			return fmt.Errorf("invalid --expires-in %q: must be positive", f.expiresIn)
		}
		opts.ExpiresIn = in
	}
	return nil
}

// nameExpiryFlag words the library's refusal of an expiry with the flags that gave it. Any
// other error is returned as it is.
func nameExpiryFlag(err error) error {
	var refused *flywheel.ValidationError
	if !errors.As(err, &refused) || !strings.HasPrefix(refused.Field, "expires_") {
		return err
	}
	flags := strings.NewReplacer("expires_at", "--expires-at", "expires_in", "--expires-in", "schedule_at", "--at")
	return fmt.Errorf("invalid %s: it %s", flags.Replace(refused.Field), flags.Replace(refused.Message))
}

// nameLimitKeyFlag words the library's refusal of a limit with the flag that gave it. Any other error is
// returned as it is.
func nameLimitKeyFlag(err error) error {
	var refused *flywheel.ValidationError
	if !errors.As(err, &refused) || refused.Field != "limit" {
		return err
	}
	return fmt.Errorf("invalid --limit-key: it %s", refused.Message)
}

// describeCollision adds the holder's id and key to a unique-key collision, so
// the message names the job an enqueue, or a forced retry, collided with. Any other
// error is returned as it is.
func describeCollision(err error) error {
	var dup *flywheel.AlreadyEnqueuedError
	if !errors.As(err, &dup) {
		return err
	}
	if dup.ExistingID == "" {
		return fmt.Errorf("%w: key %q (the job holding it could not be identified)", err, dup.Key)
	}
	return fmt.Errorf("%w: job %s holds key %q", err, dup.ExistingID, dup.Key)
}
