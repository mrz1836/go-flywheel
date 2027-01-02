package main

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/spf13/cobra"
)

// newJobsRescheduleCmd moves a waiting job to another time through
// RescheduleJob.
func newJobsRescheduleCmd(configPath *string) *cobra.Command {
	var at, reason string
	cmd := &cobra.Command{
		Use:   "reschedule <job-id>",
		Short: "Move a waiting job to another time",
		Long: `A waiting job (available, retryable, scheduled, paused, or held) runs at --at
instead. A time in the past makes it due now. A paused job stays paused, and any
other under a limit is held until its time, and then until the limit has room. An
expiry that the new time reaches, or that has passed, is cleared. A running job and
a finished one are refused.`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			ts, err := time.Parse(time.RFC3339, at)
			if err != nil {
				return fmt.Errorf("invalid --at (want RFC3339): %w", err)
			}
			reschedule := func(ctx context.Context, db flywheel.Executor, id string) error {
				return flywheel.RescheduleJob(ctx, db, id, ts)
			}
			return mutateJob(cmd, *configPath, args[0], reason, reschedule, "rescheduled")
		},
	}
	cmd.Flags().StringVar(&at, "at", "", "the RFC3339 time to run the job at")
	_ = cmd.MarkFlagRequired("at")
	addReasonFlag(cmd, &reason)
	return cmd
}

// newJobsPriorityCmd changes a waiting job's priority through SetJobPriority.
func newJobsPriorityCmd(configPath *string) *cobra.Command {
	var reason string
	cmd := &cobra.Command{
		Use:   "priority <job-id> <priority>",
		Short: "Change a waiting job's priority",
		Long: `A waiting job (available, retryable, scheduled, paused, or held) takes the
priority given, at least 1; lower runs first. A running job and a finished one
are refused.`,
		Args: cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			priority, err := strconv.Atoi(args[1])
			if err != nil {
				return fmt.Errorf("invalid priority %q (want an integer)", args[1])
			}
			reprioritize := func(ctx context.Context, db flywheel.Executor, id string) error {
				return flywheel.SetJobPriority(ctx, db, id, priority)
			}
			return mutateJob(cmd, *configPath, args[0], reason, reprioritize, "reprioritized")
		},
	}
	addReasonFlag(cmd, &reason)
	return cmd
}

// newJobsPauseCmd pauses one job through PauseJob.
func newJobsPauseCmd(configPath *string) *cobra.Command {
	var reason string
	cmd := &cobra.Command{
		Use:   "pause <job-id>",
		Short: "Pause a waiting job so no runner claims it",
		Long: `An available, retryable, scheduled, or held job is paused until resumed; a paused
job is left as it is. A paused job still ends at its expiry, if it has one. A running
job and a finished one are refused.`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return mutateJob(cmd, *configPath, args[0], reason, flywheel.PauseJob, "paused")
		},
	}
	addReasonFlag(cmd, &reason)
	return cmd
}

// newJobsResumeCmd releases one paused job through ResumeJob.
func newJobsResumeCmd(configPath *string) *cobra.Command {
	var reason string
	cmd := &cobra.Command{
		Use:   "resume <job-id>",
		Short: "Return a paused job to available",
		Long: `A paused job returns to available and keeps its scheduled time; any other
waiting job is left as it is. A running job and a finished one are refused.`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return mutateJob(cmd, *configPath, args[0], reason, flywheel.ResumeJob, "resumed")
		},
	}
	addReasonFlag(cmd, &reason)
	return cmd
}

// newJobsDeleteCmd soft-deletes one finished job through DeleteJob, or with
// --purge erases it through PurgeJob.
func newJobsDeleteCmd(configPath *string) *cobra.Command {
	var (
		reason string
		purge  bool
	)
	cmd := &cobra.Command{
		Use:   "delete <job-id>",
		Short: "Delete a finished job, which jobs restore undoes; --purge erases it for good",
		Long: `A succeeded, cancelled, discarded, or expired job is deleted: it leaves every
list and count of jobs, and its unique keys are freed. Its data stays in the
database, args and run output included, until retention or a purge removes it,
and "flywheel jobs restore" brings it back.

With --purge the job is erased at once, deleted before or not, with its runs and
their captured log lines. It cannot be undone. Use it to erase data.

Either way its history stays, with the delete recorded in it. A job that hasn't
finished is refused: cancel it first. So is a job that its group or what follows it
still needs, until the jobs of the group and what follows them have finished.`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			remove, verb := flywheel.DeleteJob, "deleted"
			if purge {
				remove, verb = flywheel.PurgeJob, "purged"
			}
			err := mutateJob(cmd, *configPath, args[0], reason, remove, verb)
			if errors.Is(err, flywheel.ErrStillNeeded) {
				return fmt.Errorf("%w: let the live jobs of its group finish, and then the jobs that follow it or its parent, "+
					`or cancel them with "flywheel jobs cancel"`, err)
			}
			return err
		},
	}
	cmd.Flags().BoolVar(&purge, "purge", false, "erase the job and its runs for good, instead of a delete that can be undone")
	addReasonFlag(cmd, &reason)
	return cmd
}

// newJobsRestoreCmd brings one deleted job back through RestoreJob.
func newJobsRestoreCmd(configPath *string) *cobra.Command {
	var reason string
	cmd := &cobra.Command{
		Use:   "restore <job-id>",
		Short: "Bring a deleted job back",
		Long: `A deleted job comes back in the state it was deleted in, with its args, runs
and history, but without its unique keys, which the delete freed. A job that is
not deleted is left as it is. A purged job, and one retention removed, are not
found. "flywheel jobs ls --deleted" lists the deleted jobs.`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return mutateJob(cmd, *configPath, args[0], reason, flywheel.RestoreJob, "restored")
		},
	}
	addReasonFlag(cmd, &reason)
	return cmd
}
