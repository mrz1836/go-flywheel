package core

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// softDeleteHandling is how one statement on the jobs table treats soft-deleted
// rows. Exactly one field is set.
type softDeleteHandling struct {
	// filters is true when the statement must leave soft-deleted jobs out: the
	// declaration it appears in has to spell deleted_at IS NULL.
	filters bool
	// unscoped is why the statement deliberately reaches soft-deleted jobs too,
	// or why the question does not arise.
	unscoped string
}

// softDeleteInventory lists every SQL string literal in this package that
// names the jobs table, and every builder call that targets it by name
// (Table("jobs …")), keyed by file and declaration, with an ordinal when one
// declaration has several. Nothing adds deleted_at IS NULL to a literal that
// leaves it out, so each one is listed here with the decision behind it.
func softDeleteInventory() map[string]softDeleteHandling {
	return map[string]softDeleteHandling{
		"bulk.go bulkRun.countContinuations": {filters: true},
		"bulk.go bulkRun.countSelection":     {filters: true},
		"bulk.go bulkRun.lockCandidates":     {filters: true},
		"bulk.go bulkRun.probe":              {filters: true},
		"bulk.go bulkRun.readBatch":          {filters: true},
		"bulk.go bulkRun.readSample":         {filters: true},
		"client.go insertJobsSQL":            {unscoped: "an insert: there is no row yet to have been deleted"},
		"insert_batch.go insertBatchSQL":     {unscoped: "an insert: there is no row yet to have been deleted"},
		"client.go keyHoldersSQL": {
			unscoped: "the unique indexes have no deleted_at condition, so a soft-deleted job still holds its key",
		},
		"continuations.go stillEndedSQL": {
			unscoped: "a followed job that was soft-deleted since has still ended",
		},
		"continuations.go stillEndedGroupSQL": {
			unscoped: "as stillEndedSQL; its probe for a live child leaves deleted ones out (liveChildQuery)",
		},
		"continuations.go followedJobsSQL": {
			unscoped: "a job's end is followed whether or not the job is soft-deleted",
		},
		"continuations.go lastRunsSQL": {
			unscoped: "it reads how a job ended whose end is followed, soft-deleted or not",
		},
		"continuations.go addKindListSQL": {
			unscoped: "it writes the jobs its caller names: one the runner has just claimed and that is not deleted, or some that the transaction has just ended",
		},
		"continuations.go addKindListPostgresSQL": {unscoped: "as addKindListSQL, on PostgreSQL"},
		"groups.go groupGateSQL": {
			unscoped: "a soft-deleted parent's group is judged as any other",
		},
		"groups.go groupGatePostgresSQL":  {unscoped: "as groupGateSQL, on PostgreSQL"},
		"groups.go groupKeyShareSQL":      {unscoped: "as groupGateSQL, of which it is a second, locked read"},
		"groups.go groupShareSQL":         {unscoped: "as groupKeyShareSQL"},
		"groups.go lockDeclaringSQL":      {unscoped: "the finalize's fence, right after it, finds no deleted job"},
		"groups.go groupLockSQL":          {unscoped: "as groupGateSQL"},
		"groups.go setListCount #1":       {unscoped: "it writes the row of a parent the transaction has updated, soft-deleted or not"},
		"groups.go setListCount #2":       {unscoped: "as the other, on PostgreSQL"},
		"groups.go liveChildSQL":          {filters: true},
		"groups.go liveChildInStateSQL":   {filters: true},
		"groups.go lockLiveChildrenSQL":   {filters: true},
		"groups.go childAttemptMayRunSQL": {filters: true},
		"groups.go groupKeyHoldersSQL":    {filters: true},
		"groups.go openGroupsSQL":         {filters: true},
		"groups.go forgetGroupsSQL": {
			unscoped: "the ids are of jobs a retry has just put back to work, which finds live ones alone",
		},
		"finalize.go attemptJobStateSQL": {
			unscoped: "a worker hears that its job was cancelled even when the job was deleted since",
		},
		"still_needed.go anyFollowerSQL": {filters: true},
		"still_needed.go batchItemSQL":   {filters: true},
		"still_needed.go followerSQL":    {filters: true},
		"still_needed.go openParentSQL": {
			unscoped: "a soft-deleted parent's group is judged as any other",
		},
		"still_needed.go readNeeded": {
			unscoped: "the ids are of jobs its caller has read: live ones, or with a purge also a deleted one",
		},
		"sweep.go crashStaleStubs": {
			unscoped: "the job ids come from the reclaim, which already left soft-deleted jobs out",
		},
		"expiry.go anyExpired":          {filters: true},
		"expiry.go endExpiredPostgres":  {filters: true},
		"expiry.go endExpiredSQLite #1": {filters: true},
		"expiry.go endExpiredSQLite #2": {filters: true},
		"finalize.go finalizeFenceSQL":  {filters: true},
		"driver.go insertRunStubSQL": {
			unscoped: "a job soft-deleted while it was claimed still has its attempt recorded; only a missing row, or a lost claim, has none",
		},
		"driver.go insertRunStubPostgresSQL": {
			unscoped: "a job soft-deleted while it was claimed still has its attempt recorded; only a missing row, or a lost claim, has none",
		},
		"finalize.go jobExistsSQL": {
			unscoped: "it asks whether the row is gone, which a soft delete does not make it",
		},
		"finalize.go liveJobStateSQL":                      {filters: true},
		"driver.go renewLeaseSQL":                          {filters: true},
		"driver.go renewLeasePostgresSQL":                  {filters: true},
		"driver_postgres.go postgresDriver.Dequeue":        {filters: true},
		"driver_postgres.go postgresDriver.reclaimExpired": {filters: true},
		"driver_sqlite.go expiredLeasesSQL":                {filters: true},
		"driver_sqlite.go leaseClaimed":                    {filters: true},
		"driver_sqlite.go reclaimJobsSQL":                  {filters: true},
		"driver_sqlite.go selectClaimable":                 {filters: true},
		"health.go RecentFailures":                         {filters: true},
		"health.go SampleQueueHealthWithOptions #1":        {filters: true},
		"health.go SampleQueueHealthWithOptions #2":        {filters: true},
		"health.go SampleQueueHealthWithOptions #3":        {filters: true},
		"health.go healthCountsSQL #1":                     {filters: true},
		"health.go healthCountsSQL #2":                     {filters: true},
		"health.go finalAttemptErrorsSQL": {
			unscoped: "the job ids come from a read of failed jobs scoped to live ones",
		},
		"hold_gate.go askGate #1":            {filters: true},
		"hold_gate.go askGate #2":            {filters: true},
		"hold_gate.go askGate #3":            {filters: true},
		"hold_postgres.go readKeysSQL #1":    {filters: true},
		"hold_postgres.go readKeysSQL #2":    {filters: true},
		"hold_postgres.go readKeysSQL #3":    {filters: true},
		"hold_postgres.go readKeysSQL #4":    {filters: true},
		"hold_postgres.go holdPausedSQL #1":  {filters: true},
		"hold_postgres.go holdPausedSQL #2":  {filters: true},
		"hold_postgres.go takeDuePostgres":   {unscoped: "it filters: holdUpSQL spells deleted_at IS NULL"},
		"hold_postgres.go writeKeysSQL":      {unscoped: "it writes the live jobs that its transaction has locked"},
		"hold_postgres.go pruneKeysSQL":      {unscoped: "it filters: limitHeldSQL spells deleted_at IS NULL"},
		"hold_sql.go heldQueuesSQL":          {filters: true},
		"hold_sql.go keyQueuesSQL":           {unscoped: "it filters: limitHeldSQL spells deleted_at IS NULL"},
		"hold_sql.go heldNamesSQL":           {unscoped: "as keyQueuesSQL"},
		"hold_controls.go holdLimited":       {filters: true},
		"hold_nudge.go heldKeys #1":          {filters: true},
		"hold_nudge.go heldKeys #2":          {filters: true},
		"hold_nudge.go heldKeys #3":          {filters: true},
		"hold_kinds.go holdForKind":          {filters: true},
		"hold_sqlite.go pruneKeysSQLite":     {unscoped: "as pruneKeysSQL"},
		"hold_sqlite.go readKeysSQLite #1":   {filters: true},
		"hold_sqlite.go readKeysSQLite #2":   {filters: true},
		"hold_sqlite.go holdPausedSQLite #1": {filters: true},
		"hold_sqlite.go holdPausedSQLite #2": {filters: true},
		"hold_sqlite.go takeDueSQLite":       {unscoped: "as takeDuePostgres"},
		"hold_sqlite.go writeKeysSQLite":     {filters: true},
		"limit_list.go readLimitKeys":        {filters: true},
		"limit_list.go usedKeysSQL":          {filters: true},
		"limit_list.go usedNamesSQL":         {filters: true},
		"inspect.go CountActiveByKind":       {filters: true},
		"inspect.go QueueDepths":             {filters: true},
		"inspect.go claimableCountsSQL":      {filters: true},
		"inspect.go finishedPage":            {filters: true},
		"inspect.go heldCountsSQL":           {filters: true},
		"inspect.go listRunning":             {filters: true},
		"inspect.go unclaimableCountsSQL":    {filters: true},
		"job_locks.go lockJobSQL":            {filters: true},
		"job_locks.go lockAnyJobSQL": {
			unscoped: "RestoreJob and PurgeJob act on soft-deleted jobs",
		},
		"job_controls.go restoreJobSQL": {
			unscoped: "it changes only a soft-deleted job: it spells deleted_at IS NOT NULL",
		},
		"job_locks.go lockJobStatesSQL":     {filters: true},
		"job_locks.go updateJobs":           {filters: true},
		"job_locks.go updateLockedJob":      {filters: true},
		"job_detail.go GetJobWithOptions":   {filters: true},
		"job_count.go CountJobsWithOptions": {filters: true}, // or, for JobQuery.Deleted, deleted jobs alone
		"job_query.go listPageSQL":          {filters: true},
		"job_query.go deletedPageSQL": {
			unscoped: "it lists the soft-deleted jobs alone: it spells deleted_at IS NOT NULL",
		},
		"periodic_controls.go historyJobsSQL": {
			unscoped: "a fire of a soft-deleted job still happened; its state is reported",
		},
		"progress.go ChildOutputsWithOptions": {filters: true},
		"progress.go Progress":                {filters: true},
		"progress.go ProgressByKind":          {filters: true},
		"progress.go ProgressMany":            {filters: true},
		"progress.go progressCountsSQL":       {filters: true},
		"progress.go readParentStates":        {filters: true},
		"read.go countActive":                 {filters: true},
		"read.go ListJobs":                    {filters: true},
		"read.go Overview":                    {filters: true},
		"read.go findJobViewSQL":              {filters: true},
		"replay.go countReplayScope":          {filters: true},
		"replay.go readReplayBatch":           {filters: true},
		"replay.go activeKeyHeld": {
			unscoped: "jobs_active_key has no deleted_at condition, so a soft-deleted holder still blocks",
		},
		"retention.go readFinishedPage #1": {
			unscoped: "retention reclaims storage: a soft-deleted finished job is pruned too, so its history does not orphan",
		},
		"retention.go readFinishedPage #2": {
			unscoped: "it locks the jobs the page chose to delete, soft-deleted ones included",
		},
		"retention.go readFinishedPage #3": {
			unscoped: "it joins the jobs the page already chose, soft-deleted ones included",
		},
		"retention.go deleteJobRowsOn": {
			unscoped: "a hard delete of jobs already chosen, soft-deleted ones included; never a soft delete",
		},
		"retention_status.go retentionDue": {
			unscoped: "it counts what a retention pass would delete, which includes soft-deleted jobs",
		},
		"retention_status.go retentionOldest": {
			unscoped: "it reports what a retention pass would delete, which includes soft-deleted jobs",
		},
		"runner_step.go NextDue #1":           {filters: true},
		"runner_step.go NextDue #2":           {filters: true},
		"runner_step.go NextDue #3":           {filters: true},
		"runner_step.go NextDue #4":           {filters: true},
		"runner_step.go NextExpiry":           {filters: true},
		"runner_step.go Runner.claimByID #1":  {filters: true},
		"runner_step.go Runner.claimByID #2":  {filters: true},
		"runner_step.go Runner.whyNotClaimed": {filters: true},
		"job_controls.go retryActiveKeySQL":   {filters: true},
		"scope.go scopeBatch":                 {filters: true},
		"scope.go scopeByParent":              {filters: true},
		"seed.go seedJobSQL": {
			unscoped: "a soft-deleted job's history can still be seeded, as before the executor path",
		},
		"stats_rollup.go resolvedKindExpr": {
			unscoped: "a run of a soft-deleted job still counts in the stats; the job only names its kind",
		},
		"stats_rollup.go resolvedQueueExpr": {
			unscoped: "a run of a soft-deleted job still counts in the stats; the job only names its queue",
		},
		"stats_rollup.go resolvedJobStateExpr": {
			unscoped: "a run of a soft-deleted job still counts in the stats; the job only says whether it was discarded",
		},
		"stats_rollup.go countEnqueued": {
			unscoped: "it counts soft-deleted jobs too: the insert happened",
		},
		"stats_rollup.go probeJobIDs": {
			unscoped: "an ordered probe of inserted ids, soft-deleted jobs included, to match countEnqueued",
		},
		"tree.go treeCountsSQL #1":  {filters: true},
		"tree.go treeCountsSQL #2":  {filters: true},
		"tree.go treeLinkSQL":       {filters: true},
		"tree.go treeLinkNewestSQL": {filters: true},
	}
}

// jobsStatement matches SQL that reads, joins, updates or inserts the jobs
// table by name.
var jobsStatement = regexp.MustCompile(`(?i)\b(from|join|update|into)\s+jobs\b`)

// liveJobsPredicate is the condition that leaves soft-deleted jobs out.
var liveJobsPredicate = regexp.MustCompile(`(?i)\bdeleted_at\s+IS\s+NULL\b`)

// jobsTableTarget matches the argument of a Table call that targets jobs.
var jobsTableTarget = regexp.MustCompile(`^\s*jobs\b`)

// jobsLiteral is one string literal, or Table argument, that names jobs.
type jobsLiteral struct {
	key      string // file, declaration and ordinal
	position string // file:line, for the failure message
	text     string
	// declFilters reports whether the declaration the literal appears in spells
	// deleted_at IS NULL in any of its string literals.
	declFilters bool
}

// scanJobsLiterals parses the package's non-test Go files and returns every
// string literal that names the jobs table in a statement, and every
// Table("jobs …") argument.
func scanJobsLiterals(t *testing.T) []jobsLiteral {
	t.Helper()
	entries, err := os.ReadDir(".")
	require.NoError(t, err)
	fset := token.NewFileSet()
	var found []jobsLiteral
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, name, nil, parser.SkipObjectResolution)
		require.NoError(t, err)
		for _, decl := range file.Decls {
			for declName, node := range declarationsOf(decl) {
				found = append(found, jobsLiteralsIn(fset, name, declName, node)...)
			}
		}
	}
	return found
}

// declarationsOf names each declaration in decl: a function or method
// (Type.Method), or each named const or var of a group.
func declarationsOf(decl ast.Decl) map[string]ast.Node {
	out := map[string]ast.Node{}
	switch d := decl.(type) {
	case *ast.FuncDecl:
		name := d.Name.Name
		if d.Recv != nil && len(d.Recv.List) == 1 {
			typ := d.Recv.List[0].Type
			if star, ok := typ.(*ast.StarExpr); ok {
				typ = star.X
			}
			if id, ok := typ.(*ast.Ident); ok {
				name = id.Name + "." + name
			}
		}
		out[name] = d
	case *ast.GenDecl:
		for _, spec := range d.Specs {
			if vs, ok := spec.(*ast.ValueSpec); ok && len(vs.Names) > 0 {
				out[vs.Names[0].Name] = vs
			}
		}
	}
	return out
}

// jobsLiteralsIn returns the literals in node that name jobs, keyed under
// file and declName.
func jobsLiteralsIn(fset *token.FileSet, file, declName string, node ast.Node) []jobsLiteral {
	declFilters := false
	ast.Inspect(node, func(n ast.Node) bool {
		if s, ok := stringLiteral(n); ok && liveJobsPredicate.MatchString(s) {
			declFilters = true
		}
		return true
	})
	var found []jobsLiteral
	add := func(lit *ast.BasicLit, text string) {
		found = append(found, jobsLiteral{
			position: fset.Position(lit.Pos()).String(), text: text, declFilters: declFilters,
		})
	}
	ast.Inspect(node, func(n ast.Node) bool {
		if call, ok := n.(*ast.CallExpr); ok {
			if sel, ok := call.Fun.(*ast.SelectorExpr); ok && sel.Sel.Name == "Table" && len(call.Args) > 0 {
				if s, ok := stringLiteral(call.Args[0]); ok && jobsTableTarget.MatchString(s) {
					add(call.Args[0].(*ast.BasicLit), s)
					return false
				}
			}
		}
		if s, ok := stringLiteral(n); ok && jobsStatement.MatchString(s) {
			add(n.(*ast.BasicLit), s)
		}
		return true
	})
	for i := range found {
		found[i].key = file + " " + declName
		if len(found) > 1 {
			found[i].key += " #" + strconv.Itoa(i+1)
		}
	}
	return found
}

// stringLiteral returns n's value when n is a string literal.
func stringLiteral(n ast.Node) (string, bool) {
	lit, ok := n.(*ast.BasicLit)
	if !ok || lit.Kind != token.STRING {
		return "", false
	}
	s, err := strconv.Unquote(lit.Value)
	return s, err == nil
}

// TestSoftDeleteInventory holds every SQL literal that names the jobs table to
// a written decision about soft-deleted jobs. Plain SQL gets no
// filter it does not spell, so a forgotten predicate would silently put soft-deleted jobs back into a
// claim, a count or a page. A new literal fails here until it is listed with
// its decision, and a listed "filters" entry fails if its declaration stops
// spelling the predicate.
func TestSoftDeleteInventory(t *testing.T) {
	t.Parallel()

	inventory := softDeleteInventory()
	seen := map[string]bool{}
	var unlisted []string
	for _, lit := range scanJobsLiterals(t) {
		seen[lit.key] = true
		handling, listed := inventory[lit.key]
		if !listed {
			unlisted = append(unlisted, lit.key+" ("+lit.position+"): "+strings.Join(strings.Fields(lit.text), " "))
			continue
		}
		if handling.filters {
			assert.Truef(t, lit.declFilters,
				"%s (%s) is listed as leaving soft-deleted jobs out, but its declaration no longer spells deleted_at IS NULL",
				lit.key, lit.position)
		} else {
			assert.NotEmptyf(t, handling.unscoped, "%s is listed without a decision", lit.key)
		}
	}
	sort.Strings(unlisted)
	assert.Empty(t, unlisted,
		"SQL that names the jobs table must be listed in softDeleteInventory, with deleted_at IS NULL or a reason it reaches soft-deleted jobs")

	var stale []string
	for key := range inventory {
		if !seen[key] {
			stale = append(stale, key)
		}
	}
	sort.Strings(stale)
	assert.Empty(t, stale, "softDeleteInventory lists statements that no longer exist")
}
