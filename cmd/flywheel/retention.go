package main

import (
	"strconv"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/spf13/cobra"
)

// newRetentionCmd builds `flywheel retention`: for each --rule and the default
// age, the cutoff a prune would use now, the oldest finished job it keeps, and
// how many jobs are due. It reads only, so it is how to see what a retention
// setting would delete before changing it.
func newRetentionCmd(configPath *string) *cobra.Command {
	var (
		olderThan string
		ruleSpecs []string
		asJSON    bool
	)
	cmd := &cobra.Command{
		Use:   "retention",
		Short: "Show what retention keeps and what is due, rule by rule",
		Long: "Print one row per --rule, in the order given, then the default's: the jobs it matches (KIND,\n" +
			"STATE; - matches any), how long it keeps them (KEEP), the cutoff a prune would use now (CUTOFF,\n" +
			"held back for the stats rollup once it has counted any hour), the oldest finished job it keeps\n" +
			"(OLDEST), and how many of its jobs finalized before the cutoff (DUE; 10000+ past ten thousand).\n" +
			"Each job counts once, under the most specific rule that matches it, as a prune decides it. The\n" +
			"default age is --older-than, else the config's runtime.retention, else 14d.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			rules, err := parseRetentionRules(ruleSpecs)
			if err != nil {
				return err
			}
			cfg, db, err := loadAndOpen(cmd.Context(), *configPath)
			if err != nil {
				return err
			}
			defer db.close()

			age := cfg.Runtime.Retention.Std()
			if cmd.Flags().Changed("older-than") || age <= 0 {
				if age, err = parseOlderThan(olderThan); err != nil {
					return err
				}
			}
			rows, err := flywheel.RetentionStatus(cmd.Context(), db.ex, age, rules)
			if err != nil {
				return err
			}
			if asJSON {
				return writeJSON(cmd.OutOrStdout(), rows)
			}
			t := newTable(cmd.OutOrStdout(), "KIND", "STATE", "KEEP", "CUTOFF", "OLDEST", "DUE")
			for _, r := range rows {
				oldest := "-"
				if r.Oldest != nil {
					oldest = r.Oldest.UTC().Format(time.RFC3339)
				}
				t.row(orDash(r.Kind), stateCell(r.State),
					ageCell(r.MaxAge), r.Cutoff.UTC().Format(time.RFC3339), oldest, dueCell(r.Due))
			}
			return t.flush()
		},
	}
	cmd.Flags().StringVar(&olderThan, "older-than", defaultPruneAge,
		"the default age, for jobs no rule matches (e.g. 14d, 2w, 720h); else runtime.retention, else 14d")
	addRuleFlag(cmd, &ruleSpecs)
	cmd.Flags().BoolVar(&asJSON, "json", false, "emit the rows as JSON instead of a table")
	return cmd
}

// dueCell prints a due count, with a + when it is capped.
func dueCell(c flywheel.JobCount) string {
	if c.Capped {
		return strconv.FormatInt(c.N, 10) + "+"
	}
	return strconv.FormatInt(c.N, 10)
}
