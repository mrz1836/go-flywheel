package main

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/spf13/cobra"
)

// newLimitsCmd builds `flywheel limits`, which lists every limit with its rule, and its set and keys
// subcommands.
func newLimitsCmd(configPath *string) *cobra.Command {
	var asJSON bool
	cmd := &cobra.Command{
		Use:   "limits",
		Short: "List the limits with their rules; override one; list the keys of one",
		Long: "List every limit that has a rule or is in use: how many jobs of one key may run at once, and how\n" +
			"fast they may start, over every process and queue.\n\n" +
			"SOURCE says where the rule in force comes from: declared by a program, or an override of it that an\n" +
			"operator set. REPLACES is the rule that an override holds in place of. KEY-OVERRIDES is how many keys\n" +
			"have a rule of their own, which holds over this one: limits keys <name> --overridden lists them.\n" +
			"\"no limit\" holds nothing back: an override lifted the limit, or jobs give a name that no rule has,\n" +
			"which is often a misspelling. A name that only jobs give which are due later, or paused, is not listed.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			_, db, err := loadAndOpen(cmd.Context(), *configPath)
			if err != nil {
				return err
			}
			defer db.close()

			limits, err := flywheel.ListLimits(cmd.Context(), db.ex)
			if err != nil {
				return err
			}
			if asJSON {
				return writeJSON(cmd.OutOrStdout(), limits)
			}
			t := newTable(cmd.OutOrStdout(), "LIMIT", "RULE", "SOURCE", "REPLACES", "KEY-OVERRIDES", "CHANGED")
			for _, l := range limits {
				replaces, changed := "-", "-"
				if l.Source == flywheel.LimitSourceOverride && l.Declared != nil {
					replaces = formatLimitRule(*l.Declared)
				}
				if l.UpdatedAt != nil {
					changed = localTime(*l.UpdatedAt)
				}
				t.row(l.Name, ruleCell(l.Rule, l.Source), orDash(string(l.Source)), replaces, l.KeyOverrides, changed)
			}
			return t.flush()
		},
	}
	cmd.Flags().BoolVar(&asJSON, "json", false, "emit JSON instead of a table")
	cmd.AddCommand(newLimitsSetCmd(configPath), newLimitsKeysCmd(configPath))
	return cmd
}

// formatLimitRule renders a rule as an operator would say it: "2 at once, 10 starts every 1s, burst 5",
// or "no limit" for one that holds nothing back.
func formatLimitRule(r flywheel.LimitRule) string {
	var parts []string
	if r.MaxConcurrent > 0 {
		parts = append(parts, fmt.Sprintf("%d at once", r.MaxConcurrent))
	}
	if r.Rate > 0 {
		starts := "starts"
		if r.Rate == 1 {
			starts = "start"
		}
		parts = append(parts, fmt.Sprintf("%d %s every %s", r.Rate, starts, formatInterval(r.Interval)))
	}
	if r.Burst > 1 {
		parts = append(parts, fmt.Sprintf("burst %d", r.Burst))
	}
	if len(parts) == 0 {
		return "no limit"
	}
	return strings.Join(parts, ", ")
}

// formatInterval renders a duration as a flag would take it, without the zeros behind: 1d, 2h, 1m30s.
func formatInterval(d time.Duration) string {
	if day := 24 * time.Hour; d >= day && d%day == 0 {
		return strconv.FormatInt(int64(d/day), 10) + "d"
	}
	s := d.String()
	if strings.HasSuffix(s, "m0s") {
		s = strings.TrimSuffix(s, "0s")
	}
	if strings.HasSuffix(s, "h0m") {
		s = strings.TrimSuffix(s, "0m")
	}
	return s
}

// ruleCell is a rule as a table shows it beside its source: one that holds nothing back says why.
func ruleCell(r flywheel.LimitRule, source flywheel.LimitSource) string {
	text := formatLimitRule(r)
	switch {
	case source == "":
		return text + " (no rule)"
	case r == flywheel.LimitRule{}:
		return text + " (lifted)"
	}
	return text
}

// describeRule is the rule of a key, or of a limit, in a sentence, with where it comes from.
func describeRule(k flywheel.LimitKeyInfo) string {
	source := string(k.Source)
	if source == "" {
		source = "no rule"
	}
	return formatLimitRule(k.Rule) + " (" + source + ")"
}

// limitSetFlags are the flags of `limits set`.
type limitSetFlags struct {
	key, interval              string
	maxConcurrent, rate, burst int
	clear                      bool
	reason                     string
}

// newLimitsSetCmd builds `flywheel limits set <name>`.
func newLimitsSetCmd(configPath *string) *cobra.Command {
	var f limitSetFlags
	cmd := &cobra.Command{
		Use:   "set <name>",
		Short: "Override the rule of a limit without a deploy, for every key or for one",
		Long: "Override the rule of a limit while the fleet runs, for every key, or with --key for one.\n\n" +
			"The flags are the whole rule, and hold in the place of the one in force: what you leave out is no\n" +
			"cap and no rate, and is not taken over from it. An override stays through deploys until --clear\n" +
			"removes it, and the rule beneath holds again: for a key that of the limit, and for the limit the\n" +
			"one that a program declared. An override of a key holds over one of every key.\n\n" +
			"--max-concurrent 0 without a rate lifts the limit. It doesn't stop the jobs: pause their queue for\n" +
			"that. Jobs that a higher limit has room for start within about a second, and a lower one takes\n" +
			"nothing back from the jobs that run or are ready to.",
		Example: `  flywheel limits set customer --max-concurrent 5 --reason "the import is slow"
  flywheel limits set customer --key 42 --max-concurrent 1
  flywheel limits set mail-api --rate 2 --interval 1s --burst 5
  flywheel limits set mail-api --clear`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if name, key, ok := strings.Cut(args[0], "="); ok {
				return fmt.Errorf("limits set: a limit's name has no = in it: write %s --key %s for the rule of one key", name, key)
			}
			if cmd.Flags().Changed("key") && f.key == "" {
				return errors.New("invalid --key: it is required: leave --key out for the rule of every key, and of the jobs without one")
			}
			rule, err := f.rule(cmd)
			if err != nil {
				return err
			}
			_, db, err := loadAndOpen(cmd.Context(), *configPath)
			if err != nil {
				return err
			}
			defer db.close()
			limit := flywheel.LimitKey{Name: args[0], Key: f.key}
			before, err := flywheel.GetLimitKey(cmd.Context(), db.ex, limit)
			if err != nil {
				return nameLimitFlag(err)
			}
			ctx := flywheel.WithActor(cmd.Context(), operatorActor(f.reason))
			if f.key != "" {
				err = flywheel.SetKeyLimit(ctx, db.ex, args[0], f.key, rule)
			} else {
				err = flywheel.SetLimit(ctx, db.ex, args[0], rule)
			}
			if err != nil {
				return nameLimitFlag(err)
			}
			after, err := flywheel.GetLimitKey(cmd.Context(), db.ex, limit)
			if err != nil {
				return err
			}
			note, err := f.note(cmd.Context(), db.ex, args[0], before)
			if err != nil {
				return err
			}
			_, _ = fmt.Fprint(cmd.OutOrStdout(), f.report(limit, before, after)+note)
			return nil
		},
	}
	cmd.Flags().StringVar(&f.key, "key", "", "override the rule of this key alone")
	cmd.Flags().IntVar(&f.maxConcurrent, "max-concurrent", 0, "the most jobs of one key that run at once, at most 1000 (0 is no cap)")
	cmd.Flags().IntVar(&f.rate, "rate", 0, "how many jobs of one key may start in each --interval (0 is no rate)")
	cmd.Flags().StringVar(&f.interval, "interval", "", "the time that --rate counts in (e.g. 1s, 1m, 1d)")
	cmd.Flags().IntVar(&f.burst, "burst", 0, "how many may start at once before --rate spreads them (0 is 1)")
	cmd.Flags().BoolVar(&f.clear, "clear", false, "remove the override, so that the rule beneath it holds again")
	addReasonFlag(cmd, &f.reason)
	return cmd
}

// rule reads the rule that the flags of cmd give, nil for --clear.
func (f *limitSetFlags) rule(cmd *cobra.Command) (*flywheel.LimitRule, error) {
	given := false
	for _, name := range []string{"max-concurrent", "rate", "interval", "burst"} {
		given = given || cmd.Flags().Changed(name)
	}
	switch {
	case f.clear && given:
		return nil, errors.New("limits set: --clear removes the override, and takes no rule")
	case f.clear:
		return nil, nil //nolint:nilnil // nil is no override, not a missing one
	case !given, !cmd.Flags().Changed("max-concurrent") && !cmd.Flags().Changed("rate") && f.interval == "" && f.burst == 0:
		return nil, errors.New("limits set: give the rule: --max-concurrent, or --rate and --interval, or all. " +
			"--max-concurrent 0 lifts the limit, and --clear goes back to the rule beneath the override")
	}
	rule := &flywheel.LimitRule{MaxConcurrent: f.maxConcurrent, Rate: f.rate, Burst: f.burst}
	if f.interval != "" {
		interval, err := parseHumanDuration(f.interval)
		if err != nil {
			return nil, fmt.Errorf("invalid --interval %q: %w", f.interval, err)
		}
		rule.Interval = interval
	}
	return rule, nil
}

// nameLimitFlag words the library's refusal of a rule or a key with the flag that gave it. Any other error
// is returned as it is.
func nameLimitFlag(err error) error {
	var refused *flywheel.ValidationError
	if !errors.As(err, &refused) {
		return err
	}
	switch refused.Field {
	case "max_concurrent", "rate", "interval", "burst", "key":
		return fmt.Errorf("invalid --%s: it %s", strings.ReplaceAll(refused.Field, "_", "-"), refused.Message)
	case "name":
		return fmt.Errorf("limits set: the name %s", refused.Message)
	}
	return err
}

// fewKeys is how many keys with a rule of their own `limits set` counts at most.
const fewKeys = 20

// note says what else the operator may want to know of the limit name, whose rule was before: how many
// keys the new one is not for, since they have one of their own, or that nothing knows the name.
func (f *limitSetFlags) note(ctx context.Context, db flywheel.Executor, name string, before flywheel.LimitKeyInfo) (string, error) {
	own, err := flywheel.ListLimitKeys(ctx, db, flywheel.LimitKeysParams{Name: name, Overridden: true, Limit: fewKeys})
	if err != nil {
		return "", err
	}
	if f.key == "" && len(own.Items) > 0 {
		keys := strconv.Itoa(len(own.Items)) + " keys have a rule of their own"
		switch {
		case own.NextCursor != "":
			keys = "more than " + keys
		case len(own.Items) == 1:
			keys = "1 key has a rule of its own"
		}
		return "note: " + keys + ", which holds over this one: flywheel limits keys " + name + " --overridden\n", nil
	}
	others := slices.ContainsFunc(own.Items, func(k flywheel.LimitKeyInfo) bool { return k.Key != f.key })
	if f.clear || before.Source != "" || others {
		return "", nil
	}
	given, err := limitIsGiven(ctx, db, name)
	if err != nil || given {
		return "", err
	}
	return "note: no rule, unfinished job or published kind has this name: check that it is the one your jobs give\n", nil
}

// limitIsGiven reports whether a published kind or an unfinished job gives the limit name. The jobs that
// are held until they are due, and those that are paused, no index has by their limit, so it goes
// through them all until it finds one.
func limitIsGiven(ctx context.Context, db flywheel.Executor, name string) (bool, error) {
	kinds, err := flywheel.ListKinds(ctx, db)
	if err != nil || slices.ContainsFunc(kinds, func(k flywheel.KindRecord) bool { return k.LimitName == name }) {
		return err == nil, err
	}
	for _, q := range []flywheel.JobQuery{
		{States: []flywheel.JobState{flywheel.StateAvailable, flywheel.StateRunning, flywheel.StateRetryable, flywheel.StateScheduled}},
		{HoldReasons: []flywheel.HoldReason{flywheel.HoldLimit}},
		{HoldReasons: []flywheel.HoldReason{flywheel.HoldDue}},
		{States: []flywheel.JobState{flywheel.StatePaused}},
	} {
		q.LimitNames = []string{name}
		n, err := flywheel.CountJobsWithOptions(ctx, db, q, flywheel.CountOpts{Cap: 1})
		if err != nil || n.N > 0 {
			return err == nil, err
		}
	}
	return false, nil
}

// report says what the override of limit did, by the rule in force before it and after.
func (f *limitSetFlags) report(limit flywheel.LimitKey, before, after flywheel.LimitKeyInfo) string {
	what := "limits set " + limit.String() + ": "
	same := before.Source == after.Source && before.Rule == after.Rule
	switch {
	case f.clear && same:
		return what + "it has no override to clear: " + describeRule(after) + " holds\n"
	case f.clear:
		return what + describeRule(after) + " again, in place of " + describeRule(before) + "\n"
	case same:
		return what + formatLimitRule(after.Rule) + ", as before\n"
	}
	return what + formatLimitRule(after.Rule) + ", in place of " + describeRule(before) + "\n"
}

// newLimitsKeysCmd builds `flywheel limits keys <name>`.
func newLimitsKeysCmd(configPath *string) *cobra.Command {
	var (
		key, cursor string
		limit       int
		overridden  bool
		asJSON      bool
	)
	cmd := &cobra.Command{
		Use:   "keys <name>",
		Short: "List the keys of a limit that are in use, with how many jobs of each wait",
		Long: "List the keys of one limit that have a job which runs or is ready to (IN-USE), or one that waits for\n" +
			"the limit to have room (HELD), sorted by key. Each count stops at 10000. RULE is the one that the\n" +
			"key goes by, and NEXT-START when its rate lets the next job start, - for at once. Jobs that are due\n" +
			"later, or paused, are not counted. To list the jobs of a key: flywheel jobs ls --limit-key name=key,\n" +
			"and of all of them: flywheel jobs ls --limit-name name.\n\n" +
			"With --key it shows that key alone, and with --overridden it lists the keys that have a rule of their\n" +
			"own (limits set --key), both in use or not.",
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if name, one, ok := strings.Cut(args[0], "="); ok {
				return fmt.Errorf("limits keys: a limit's name has no = in it: write %s --key %s for that key alone", name, one)
			}
			keyed := cmd.Flags().Changed("key") // which may be empty: the jobs that give none
			if keyed && (overridden || cmd.Flags().Changed("cursor") || cmd.Flags().Changed("limit")) {
				return errors.New("limits keys: --key is one key, and takes no --overridden, --cursor or --limit")
			}
			_, db, err := loadAndOpen(cmd.Context(), *configPath)
			if err != nil {
				return err
			}
			defer db.close()

			var page flywheel.LimitKeysPage
			if keyed {
				page.Items = make([]flywheel.LimitKeyInfo, 1)
				page.Items[0], err = flywheel.GetLimitKey(cmd.Context(), db.ex, flywheel.LimitKey{Name: args[0], Key: key})
			} else {
				page, err = flywheel.ListLimitKeys(cmd.Context(), db.ex, flywheel.LimitKeysParams{
					Name: args[0], Overridden: overridden, Cursor: cursor, Limit: limit,
				})
			}
			if err != nil {
				return err
			}
			if asJSON {
				return writeJSON(cmd.OutOrStdout(), page)
			}
			t := newTable(cmd.OutOrStdout(), "KEY", "IN-USE", "HELD", "RULE", "SOURCE", "NEXT-START")
			for _, k := range page.Items {
				next := "-"
				if k.NextStart != nil {
					next = localTime(*k.NextStart)
				}
				t.row(orDash(k.Key), formatJobCount(k.InUse), formatJobCount(k.Held), ruleCell(k.Rule, k.Source), orDash(string(k.Source)), next)
			}
			if err := t.flush(); err != nil {
				return err
			}
			if page.NextCursor != "" {
				_, _ = fmt.Fprintf(cmd.OutOrStdout(), "next: --cursor %s\n", page.NextCursor)
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&key, "key", "", "show this key alone, in use or not")
	cmd.Flags().BoolVar(&overridden, "overridden", false, "list the keys that have a rule of their own, in use or not")
	cmd.Flags().StringVar(&cursor, "cursor", "", "read the next page: the cursor printed under the previous one")
	cmd.Flags().IntVar(&limit, "limit", 50, "maximum rows (at most 200)")
	cmd.Flags().BoolVar(&asJSON, "json", false, "emit the page as JSON (items, next_cursor) instead of a table")
	return cmd
}

// limitKeyFlag parses a --limit-key value, a name or name=key, into its two parts. A key that is left
// empty behind its = is refused: it is most often a variable that wasn't set.
func limitKeyFlag(value string) (limit flywheel.LimitKey, err error) {
	name, key, keyed := strings.Cut(value, "=")
	switch {
	case name == "":
		return limit, fmt.Errorf("invalid --limit-key %q: it has no name: write name=key, or a name alone", value)
	case keyed && key == "":
		return limit, fmt.Errorf("invalid --limit-key %q: it has no key after the =", value)
	}
	return flywheel.LimitKey{Name: name, Key: key}, nil
}

// limitFilter adds the limits of --limit-name values to q, whose jobs match whatever their key, and those
// of --limit-key values, which are a name and a key, or a name alone for the jobs that give none.
func limitFilter(q *flywheel.JobQuery, names, keys []string) error {
	for _, name := range names {
		switch {
		case name == "":
			return errors.New(`invalid --limit-name "": it is empty`)
		case strings.Contains(name, "="):
			return fmt.Errorf("invalid --limit-name %q: a name has no = in it: --limit-key %s finds the jobs of one key", name, name)
		}
	}
	q.LimitNames = names
	for _, value := range keys {
		limit, err := limitKeyFlag(value)
		if err != nil {
			return err
		}
		q.LimitKeys = append(q.LimitKeys, limit)
	}
	return nil
}

// describeHold says why a job is held at now, for `jobs inspect`, whose text has the limit beside it.
func describeHold(h flywheel.JobHold, now time.Time) string {
	switch {
	case h.Reason != flywheel.HoldDue || h.Until == nil:
		return "for its limit to have room, since " + localTime(h.Since)
	case !h.Until.After(now):
		return "until a runner or a scheduler looks at it; it was due " + localTime(*h.Until)
	}
	return "until it is due, " + localTime(*h.Until)
}
