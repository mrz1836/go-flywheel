package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/spf13/cobra"
)

// newScheduleCmd builds the `flywheel schedule` group: ls, add, rm, enable,
// disable, pause, resume, trigger, skip, history.
func newScheduleCmd(configPath *string) *cobra.Command {
	cmd := &cobra.Command{Use: "schedule", Short: "Inspect and manage periodic schedules"}
	cmd.AddCommand(
		newScheduleLsCmd(configPath),
		newScheduleAddCmd(configPath),
		newScheduleRmCmd(configPath),
		newScheduleEnableCmd(configPath),
		newScheduleDisableCmd(configPath),
		newSchedulePauseCmd(configPath),
		newScheduleResumeCmd(configPath),
		newScheduleTriggerCmd(configPath),
		newScheduleSkipCmd(configPath),
		newScheduleHistoryCmd(configPath),
	)
	return cmd
}

// newScheduleLsCmd lists the periodic definitions.
func newScheduleLsCmd(configPath *string) *cobra.Command {
	var asJSON bool
	cmd := &cobra.Command{
		Use:   "ls",
		Short: "List periodic schedules",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			_, db, err := loadAndOpen(cmd.Context(), *configPath)
			if err != nil {
				return err
			}
			defer db.close()

			views, err := flywheel.ListPeriodics(cmd.Context(), db.ex)
			if err != nil {
				return err
			}
			if asJSON {
				return writeJSON(cmd.OutOrStdout(), views)
			}
			t := newTable(cmd.OutOrStdout(), "SLUG", "KIND", "SCHEDULE", "ACTIVE", "PAUSED", "SOURCE", "NEXT RUN")
			for _, v := range views {
				schedule := v.Cron
				if schedule == "" {
					schedule = fmt.Sprintf("every %ds", v.IntervalSeconds)
				}
				t.row(v.Slug, v.Kind, schedule, v.Active,
					pausedLabel(v), orDash(string(v.Source)), localTime(v.NextRunAt))
			}
			return t.flush()
		},
	}
	cmd.Flags().BoolVar(&asJSON, "json", false, "emit JSON instead of a table")
	return cmd
}

// pausedLabel renders a schedule's pause as `schedule ls` prints it: "-" while
// it is not paused, else "yes" with who paused it — "yes (user:alice)" — or
// "yes" alone for a pause recorded before the actor was.
func pausedLabel(v flywheel.PeriodicView) string {
	switch {
	case !v.Paused:
		return "-"
	case v.PausedBy == nil || v.PausedBy.Type == "":
		return "yes"
	default:
		return "yes (" + actorLabel(*v.PausedBy) + ")"
	}
}

// newScheduleAddCmd upserts a periodic schedule from the command line.
func newScheduleAddCmd(configPath *string) *cobra.Command {
	var (
		cron       string
		every      time.Duration
		args       string
		queue      string
		overlap    string
		catchUp    string
		maxCatchUp int
	)
	cmd := &cobra.Command{
		Use:   "add <slug> <kind>",
		Short: "Add or update a periodic schedule",
		Long: "Add or update a periodic schedule for a worker kind. Provide exactly one of\n" +
			"--cron or --every. --args is the JSON args template fired on each run.\n\n" +
			"`flywheel serve` switches the schedule off at its next start or reload, unless\n" +
			"its config file names the slug. Declare a schedule there to keep it.\n\n" +
			"--overlap skip leaves out a fire while the schedule's previous one is still\n" +
			"running or waiting. --catch-up picks which missed fires run after downtime:\n" +
			"missed (the most recent, up to --max-catch-up, or 10), latest (only the\n" +
			"newest), or none (only one that is barely late). Each add writes all three,\n" +
			"so an add without them puts a schedule back on the defaults.\n\n" +
			"The default here is --overlap allow, so a schedule slower than its interval\n" +
			"runs beside itself. A schedule in the config file skips instead, unless its\n" +
			"entry says otherwise.",
		Args: cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, positional []string) error {
			slug, kind := positional[0], positional[1]
			template := []byte(args)
			if len(template) == 0 {
				template = []byte("{}")
			}
			if !json.Valid(template) {
				return fmt.Errorf("--args must be valid JSON")
			}

			_, db, err := loadAndOpen(cmd.Context(), *configPath)
			if err != nil {
				return err
			}
			defer db.close()

			if err := flywheel.UpsertPeriodic(cmd.Context(), db.ex, flywheel.PeriodicSpec{
				Slug:         slug,
				Kind:         kind,
				Queue:        queue,
				ArgsTemplate: template,
				Cron:         cron,
				Every:        every,
				Active:       true,
				Overlap:      flywheel.OverlapPolicy(overlap),
				CatchUp:      flywheel.CatchUpPolicy(catchUp),
				MaxCatchUp:   maxCatchUp,
			}); err != nil {
				return err
			}
			_, _ = fmt.Fprintf(cmd.OutOrStdout(), "scheduled %s (%s)\n", slug, kind)
			return nil
		},
	}
	cmd.Flags().StringVar(&cron, "cron", "", "standard 5-field cron expression; prefix CRON_TZ=<zone> to pin its zone")
	cmd.Flags().DurationVar(&every, "every", 0, "fixed interval (e.g. 5m, 24h)")
	cmd.Flags().StringVar(&args, "args", "{}", "JSON args template fired on each run")
	cmd.Flags().StringVar(&queue, "queue", "", "queue (default: periodic)")
	cmd.Flags().StringVar(&overlap, "overlap", "", "allow (the default) or skip: leave out a fire while the previous one is live")
	cmd.Flags().StringVar(&catchUp, "catch-up", "", "missed (the default), latest, or none: which missed fires run after downtime")
	cmd.Flags().IntVar(&maxCatchUp, "max-catch-up", 0, "most missed fires --catch-up missed runs at once, 1-1000 (default: the scheduler's, 10)")
	return cmd
}

// newScheduleRmCmd removes a periodic schedule by slug. A slug the config still
// declares is removed all the same, with a warning: serve re-creates it, so
// retiring it means removing it from the config, and reloading serve, first.
func newScheduleRmCmd(configPath *string) *cobra.Command {
	var reason string
	cmd := &cobra.Command{
		Use:   "rm <slug>",
		Short: "Remove a periodic schedule",
		Long: "Remove a periodic schedule. A schedule the config file declares comes back:\n" +
			"`flywheel serve` re-creates it. To retire one, remove it from the config and\n" +
			"reload or restart `flywheel serve` first: until then, serve still declares it.",
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			slug := args[0]
			cfg, err := mutateSchedule(cmd, *configPath, slug, reason, flywheel.DeletePeriodic, "removed")
			if err != nil {
				return err
			}
			if declaresSchedule(cfg, slug) {
				_, _ = fmt.Fprintf(cmd.ErrOrStderr(),
					"warning: %s is declared in %s; flywheel serve re-creates it — "+
						"to retire it, remove it from the config, reload serve, then run this again\n",
					slug, *configPath)
			}
			return nil
		},
	}
	addReasonFlag(cmd, &reason)
	return cmd
}

// activeSwitchHelp is the part of enable's and disable's help that says whose
// switch they flip: the config's, which serve re-applies, unlike a pause.
const activeSwitchHelp = "This is the config's own on/off switch: for a schedule the config file\n" +
	"declares, the next start or reload of `flywheel serve` re-applies the file's\n" +
	"setting. To stop a schedule until further notice, use `flywheel schedule pause`;\n" +
	"a pause is separate, and a schedule fires only when enabled and not paused."

// newScheduleEnableCmd reactivates a periodic schedule by slug.
func newScheduleEnableCmd(configPath *string) *cobra.Command {
	var reason string
	cmd := &cobra.Command{
		Use:   "enable <slug>",
		Short: "Reactivate a periodic schedule",
		Long:  "Reactivate a periodic schedule on its existing cadence.\n\n" + activeSwitchHelp,
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			_, err := mutateSchedule(cmd, *configPath, args[0], reason, setPeriodicActive(true), "enabled")
			return err
		},
	}
	addReasonFlag(cmd, &reason)
	return cmd
}

// newScheduleDisableCmd deactivates a periodic schedule by slug — it is preserved
// (and inspectable) but stops firing.
func newScheduleDisableCmd(configPath *string) *cobra.Command {
	var reason string
	cmd := &cobra.Command{
		Use:   "disable <slug>",
		Short: "Deactivate a periodic schedule (preserved, but stops firing)",
		Long:  "Deactivate a periodic schedule: its row is kept, but it stops firing.\n\n" + activeSwitchHelp,
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			_, err := mutateSchedule(cmd, *configPath, args[0], reason, setPeriodicActive(false), "disabled")
			return err
		},
	}
	addReasonFlag(cmd, &reason)
	return cmd
}

// newSchedulePauseCmd holds a periodic schedule by slug until it is resumed.
func newSchedulePauseCmd(configPath *string) *cobra.Command {
	var reason string
	cmd := &cobra.Command{
		Use:   "pause <slug>",
		Short: "Hold a schedule until it is resumed, through every restart and reload",
		Long: "Pause a periodic schedule: it stops firing and stays paused through every\n" +
			"start and reload of `flywheel serve` until `flywheel schedule resume`. Both still\n" +
			"apply the config's kind, args, and cadence to a schedule it declares, and log that\n" +
			"it is paused. The pause records who paused it, which `schedule ls` shows, and\n" +
			"--reason, which `schedule ls --json` adds. Pausing a paused schedule changes\n" +
			"nothing.",
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			_, err := mutateSchedule(cmd, *configPath, args[0], reason, flywheel.PausePeriodic, "paused")
			return err
		},
	}
	addReasonFlag(cmd, &reason)
	return cmd
}

// newScheduleResumeCmd releases a paused periodic schedule by slug.
func newScheduleResumeCmd(configPath *string) *cobra.Command {
	var reason string
	cmd := &cobra.Command{
		Use:   "resume <slug>",
		Short: "Resume a paused schedule at its next fire time",
		Long: "Resume a paused schedule. A next fire still ahead is kept, and one that has\n" +
			"passed moves to the first fire time after now: the fires the schedule\n" +
			"missed while paused are not run. A disabled schedule stays disabled. Resuming\n" +
			"a schedule that is not paused changes nothing.",
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			_, err := mutateSchedule(cmd, *configPath, args[0], reason, flywheel.ResumePeriodic, "resumed")
			return err
		},
	}
	addReasonFlag(cmd, &reason)
	return cmd
}

// newScheduleTriggerCmd runs a periodic schedule now, by slug.
func newScheduleTriggerCmd(configPath *string) *cobra.Command {
	var reason string
	cmd := &cobra.Command{
		Use:   "trigger <slug>",
		Short: "Run a schedule now, paused or not",
		Long: "Enqueue one job of the schedule's kind, args, and queue now, as a manual run,\n" +
			"and print its id. It works on a paused or disabled schedule, and leaves its\n" +
			"pause and its next fire as they are. The run is remembered in the schedule's\n" +
			"history (`flywheel schedule history`) and recorded with --reason.\n\n" +
			"A schedule with overlap skip, the default for one in the config file, runs one\n" +
			"job at a time, so it is refused while an earlier one is waiting, running,\n" +
			"paused or due for a retry. The error names that job, and what to do about it.",
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			_, db, err := loadAndOpen(cmd.Context(), *configPath)
			if err != nil {
				return err
			}
			defer db.close()
			ctx := flywheel.WithActor(cmd.Context(), operatorActor(reason))
			id, err := flywheel.TriggerPeriodic(ctx, flywheel.NewClient(db.ex), args[0])
			if live, ok := errors.AsType[*flywheel.AlreadyEnqueuedError](err); ok && live.ExistingID != "" {
				return &triggerRefusedError{
					text: fmt.Sprintf("%s was not triggered, since with overlap skip it runs one job at a time: %s",
						args[0], describeLiveJob(ctx, db.ex, live.ExistingID)),
					cause: err,
				}
			}
			if err != nil {
				return err
			}
			_, _ = fmt.Fprintf(cmd.OutOrStdout(), "triggered %s: job %s\n", args[0], id)
			return nil
		},
	}
	addReasonFlag(cmd, &reason)
	return cmd
}

// triggerRefusedError is a trigger's refusal by a live job of its schedule, in words for
// an operator. The library's own is only for errors.Is and errors.As.
type triggerRefusedError struct {
	text  string
	cause error
}

func (e *triggerRefusedError) Error() string { return e.text }

func (e *triggerRefusedError) Unwrap() error { return e.cause }

// describeLiveJob says what the job that holds its schedule is doing, and what an operator
// who wants another run can do about it.
func describeLiveJob(ctx context.Context, db flywheel.Executor, id string) string {
	job, err := flywheel.FindJob(ctx, db, id)
	if err != nil {
		return fmt.Sprintf("job %s had not finished. Try again", id)
	}
	switch flywheel.JobState(job.State) {
	case flywheel.StateRunning:
		return fmt.Sprintf("job %s is running. Wait until it has finished: a cancel would free the schedule, but the job's command runs on", id)
	case flywheel.StateRetryable:
		return fmt.Sprintf("job %s failed and waits for its next attempt. To make that now: flywheel jobs retry %s", id, id)
	case flywheel.StatePaused:
		return fmt.Sprintf("job %s is paused. To let it run: flywheel jobs resume %s", id, id)
	case flywheel.StateAvailable, flywheel.StateScheduled, flywheel.StateHeld:
		return fmt.Sprintf("job %s waits to run. Wait for it, or drop it: flywheel jobs cancel %s", id, id)
	default:
		return fmt.Sprintf("job %s has finished meanwhile. Try again", id)
	}
}

// newScheduleSkipCmd moves a periodic schedule's next fire past now, by slug, so
// the fires it missed never run.
func newScheduleSkipCmd(configPath *string) *cobra.Command {
	var reason string
	cmd := &cobra.Command{
		Use:   "skip <slug>",
		Short: "Skip the fires a schedule missed, so it resumes at its next fire time",
		Long: "Move the schedule's next fire to its first fire time after now, so the fires\n" +
			"it missed (while no scheduler ran, say) never run, and print that time (UTC).\n" +
			"Jobs already enqueued are not touched. A paused schedule stays paused. The\n" +
			"skip is recorded with --reason; a schedule with nothing to skip records nothing.",
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			_, db, err := loadAndOpen(cmd.Context(), *configPath)
			if err != nil {
				return err
			}
			defer db.close()
			ctx := flywheel.WithActor(cmd.Context(), operatorActor(reason))
			next, err := flywheel.SkipMissedFires(ctx, db.ex, args[0])
			if err != nil {
				return err
			}
			_, _ = fmt.Fprintf(cmd.OutOrStdout(), "skipped missed fires of %s; next fire %s\n", args[0],
				next.UTC().Format(time.RFC3339))
			return nil
		},
	}
	addReasonFlag(cmd, &reason)
	return cmd
}

// newScheduleHistoryCmd prints a periodic schedule's latest fires, by slug.
func newScheduleHistoryCmd(configPath *string) *cobra.Command {
	var asJSON bool
	cmd := &cobra.Command{
		Use:   "history <slug>",
		Short: "Show a schedule's latest fires and how each ended",
		Long: "Print the schedule's latest fires, newest first, at most 20: each fire's job,\n" +
			"when it fired (UTC), whether it was a manual run (`flywheel schedule trigger`),\n" +
			"and the job's state, its latest run's outcome, and when that run finished. A\n" +
			"job retention has removed shows no state.",
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			_, db, err := loadAndOpen(cmd.Context(), *configPath)
			if err != nil {
				return err
			}
			defer db.close()

			history, err := flywheel.PeriodicHistory(cmd.Context(), db.ex, args[0])
			if err != nil {
				return err
			}
			if asJSON {
				return writeJSON(cmd.OutOrStdout(), history)
			}
			t := newTable(cmd.OutOrStdout(), "JOB ID", "FIRED AT", "MANUAL", "STATE", "OUTCOME", "FINISHED")
			for _, f := range history {
				manual, finished := "-", "-"
				if f.Manual {
					manual = "yes"
				}
				if f.FinishedAt != nil {
					finished = f.FinishedAt.UTC().Format(time.RFC3339)
				}
				t.row(f.JobID, f.FiredAt.UTC().Format(time.RFC3339), manual, stateCell(f.State), outcomeCell(f.Outcome), finished)
			}
			return t.flush()
		},
	}
	cmd.Flags().BoolVar(&asJSON, "json", false, "emit JSON instead of a table")
	return cmd
}

// setPeriodicActive adapts SetPeriodicActive to the slug-mutator shape so the
// enable/disable commands share mutateSchedule.
func setPeriodicActive(active bool) func(context.Context, flywheel.Executor, string) error {
	return func(ctx context.Context, db flywheel.Executor, slug string) error {
		return flywheel.SetPeriodicActive(ctx, db, slug, active)
	}
}

// mutateSchedule runs a schedule mutator (rm/enable/disable/pause/resume) on slug as
// the operating-system user, with reason, and reports the result, mirroring
// jobs.go's mutateJob. It returns the loaded config, so a caller can relate the
// slug to what the config declares.
func mutateSchedule(
	cmd *cobra.Command, configPath, slug, reason string, mutate func(context.Context, flywheel.Executor, string) error, verb string,
) (*Config, error) {
	cfg, db, err := loadAndOpen(cmd.Context(), configPath)
	if err != nil {
		return nil, err
	}
	defer db.close()
	if err := mutate(flywheel.WithActor(cmd.Context(), operatorActor(reason)), db.ex, slug); err != nil {
		return nil, err
	}
	_, _ = fmt.Fprintf(cmd.OutOrStdout(), "%s %s\n", verb, slug)
	return cfg, nil
}
