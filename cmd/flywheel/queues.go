package main

import (
	"context"
	"fmt"
	"text/tabwriter"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/spf13/cobra"
)

// newQueuesCmd builds `flywheel queues`, which lists every queue with its depth
// and pause, and its pause, resume, and concurrency subcommands.
func newQueuesCmd(configPath *string) *cobra.Command {
	var asJSON bool
	cmd := &cobra.Command{
		Use:   "queues",
		Short: "List queues with their depth and pause; pause, resume, or cap one",
		Long: "List every queue that holds an unfinished job or was ever paused or capped: its ready,\n" +
			"scheduled-ahead, running, and paused jobs, and whether the queue itself is paused, by whom, and\n" +
			"why. --json also reports each queue's concurrency cap, as max_concurrency.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			_, db, err := loadAndOpen(cmd.Context(), *configPath)
			if err != nil {
				return err
			}
			defer db.close()

			queues, err := flywheel.ListQueues(cmd.Context(), db.ex)
			if err != nil {
				return err
			}
			if asJSON {
				return writeJSON(cmd.OutOrStdout(), queues)
			}
			tw := tabwriter.NewWriter(cmd.OutOrStdout(), 0, 2, 2, ' ', 0)
			_, _ = fmt.Fprintln(tw, "QUEUE\tREADY\tAHEAD\tRUNNING\tPAUSED-JOBS\tPAUSED\tBY\tREASON")
			for _, q := range queues {
				paused, by, reason := "-", "-", "-"
				if q.IsPaused {
					paused = "yes"
					if q.PausedBy != nil {
						by, reason = actorLabel(*q.PausedBy), orDash(q.PausedBy.Reason)
					}
				}
				_, _ = fmt.Fprintf(tw, "%s\t%d\t%d\t%d\t%d\t%s\t%s\t%s\n",
					q.Queue, q.Ready, q.ScheduledAhead, q.Running, q.Paused, paused, by, reason)
			}
			return tw.Flush()
		},
	}
	cmd.Flags().BoolVar(&asJSON, "json", false, "emit JSON instead of a table")
	cmd.AddCommand(newQueuesPauseCmd(configPath), newQueuesResumeCmd(configPath), newQueuesConcurrencyCmd(configPath))
	return cmd
}

// newQueuesConcurrencyCmd builds `flywheel queues concurrency <queue> <n>`.
func newQueuesConcurrencyCmd(configPath *string) *cobra.Command {
	var reason string
	cmd := &cobra.Command{
		Use:   "concurrency <queue> <n>",
		Short: "Cap how many of a queue's jobs each runner runs at once",
		Long: "Cap a queue's concurrency: every runner serving the queue runs at most n of its jobs at once,\n" +
			"from its next QueueStateRefresh (five seconds by default). n is a positive integer, or none to\n" +
			"clear the cap. Running jobs finish; a lower cap only holds back claims. The cap is per runner,\n" +
			"not fleet-wide, and a runner serving several queues runs at most the smallest of their caps.",
		Args: cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			queue := args[0]
			n, err := parseLimit("n", args[1])
			if err != nil {
				return err
			}
			_, db, err := loadAndOpen(cmd.Context(), *configPath)
			if err != nil {
				return err
			}
			defer db.close()
			if err := flywheel.SetQueueConcurrency(
				flywheel.WithActor(cmd.Context(), operatorActor(reason)), db.ex, queue, n,
			); err != nil {
				return err
			}
			_, _ = fmt.Fprintf(cmd.OutOrStdout(), "concurrency %s: %s\n", queue, limitCell(n, limitNone))
			return nil
		},
	}
	addReasonFlag(cmd, &reason)
	return cmd
}

// newQueuesPauseCmd builds `flywheel queues pause <queue>`.
func newQueuesPauseCmd(configPath *string) *cobra.Command {
	var reason string
	cmd := &cobra.Command{
		Use:   "pause <queue>",
		Short: "Stop every runner from claiming a queue's jobs",
		Long: "Pause a queue for every runner in the fleet: each stops claiming its jobs within one\n" +
			"QueueStateRefresh (five seconds by default). Jobs already running finish, and the queue's\n" +
			"jobs keep their states. A queue no job has used yet can be paused. Pausing a paused queue\n" +
			"changes nothing.",
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return mutateQueue(cmd, *configPath, args[0], reason, flywheel.PauseQueue, "paused")
		},
	}
	addReasonFlag(cmd, &reason)
	return cmd
}

// newQueuesResumeCmd builds `flywheel queues resume <queue>`.
func newQueuesResumeCmd(configPath *string) *cobra.Command {
	var reason string
	cmd := &cobra.Command{
		Use:   "resume <queue>",
		Short: "Let every runner claim a paused queue's jobs again",
		Long: "Resume a paused queue: every runner claims its jobs again within one QueueStateRefresh.\n" +
			"Resuming a queue that is not paused changes nothing.",
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return mutateQueue(cmd, *configPath, args[0], reason, flywheel.ResumeQueue, "resumed")
		},
	}
	addReasonFlag(cmd, &reason)
	return cmd
}

// mutateQueue runs a queue control (pause, resume) on queue as the
// operating-system user, with reason, and reports the result, mirroring
// mutateJob.
func mutateQueue(
	cmd *cobra.Command, configPath, queue, reason string, mutate func(context.Context, flywheel.Executor, string) error, verb string,
) error {
	_, db, err := loadAndOpen(cmd.Context(), configPath)
	if err != nil {
		return err
	}
	defer db.close()
	if err := mutate(flywheel.WithActor(cmd.Context(), operatorActor(reason)), db.ex, queue); err != nil {
		return err
	}
	_, _ = fmt.Fprintf(cmd.OutOrStdout(), "%s %s\n", verb, queue)
	return nil
}
