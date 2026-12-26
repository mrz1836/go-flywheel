package main

import (
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/spf13/cobra"
)

// newKindsCmd builds `flywheel kinds`, which lists the kind catalog a host's
// processes published with PublishKinds.
func newKindsCmd(configPath *string) *cobra.Command {
	var asJSON bool
	cmd := &cobra.Command{
		Use:   "kinds",
		Short: "List the published kind catalog",
		Long: "List the job kinds a host's processes published with PublishKinds: each kind's default queue, " +
			"priority, attempts, and timeout, what follows its jobs when they end, and when it was last published. The CLI reads the catalog; it " +
			"publishes none of its own.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			_, db, err := loadAndOpen(cmd.Context(), *configPath)
			if err != nil {
				return err
			}
			defer db.close()

			records, err := flywheel.ListKinds(cmd.Context(), db.ex)
			if err != nil {
				return err
			}
			if asJSON {
				return writeJSON(cmd.OutOrStdout(), records)
			}
			t := newTable(cmd.OutOrStdout(), "KIND", "QUEUE", "PRIORITY", "ATTEMPTS", "TIMEOUT", "NEXT", "PUBLISHED")
			for _, r := range records {
				timeout := "-"
				if r.TimeoutMs > 0 {
					timeout = (time.Duration(r.TimeoutMs) * time.Millisecond).String()
				}
				t.row(r.Kind, r.Queue, r.Priority, r.MaxAttempts, timeout, orDash(nextJobs(r.OnEnd)), localTime(r.PublishedAt))
			}
			return t.flush()
		},
	}
	cmd.Flags().BoolVar(&asJSON, "json", false, "emit JSON instead of a table")
	return cmd
}
