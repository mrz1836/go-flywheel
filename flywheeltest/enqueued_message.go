package flywheeltest

import (
	"encoding/json"
	"fmt"
	"maps"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode"
	"unicode/utf8"

	core "github.com/mrz1836/go-flywheel/internal/core"
)

// What a failure message shows at most: this many jobs, this much of each one's
// args, and this much of a value that differs.
const (
	maxJobsShown  = 10
	maxArgsBytes  = 500
	maxValueBytes = 200
)

// openTransactionLine ends the message of a check that found nothing through a pool.
const openTransactionLine = "  a job enqueued in a transaction that is still open is seen only through it: " +
	"if yours is, pass the transaction as db"

// noMatchMessage says that no job of kind is the wanted one, and shows what is
// there instead: the jobs of the kind, the closest first, how many of them were
// deleted, and how many jobs there are of each other kind.
func noMatchMessage(t testing.TB, db core.Executor, kind string, want wantedJob, found []candidate) string {
	t.Helper()
	deleted := len(listJobs(t, db, core.JobQuery{Kinds: []string{kind}, Deleted: true}))
	text := []string{fmt.Sprintf("no %q job matches", kind), wantLine(want)}
	if len(found)+deleted == 0 {
		text[0] = fmt.Sprintf("no %q job was enqueued", kind)
	}
	text = append(text, candidateLines(found)...)
	if deleted == 1 {
		text = append(text, "  1 deleted job of this kind doesn't count")
	} else if deleted > 1 {
		text = append(text, fmt.Sprintf("  %d deleted jobs of this kind don't count", deleted))
	}
	if others := countOtherKinds(t, db, core.JobQuery{}, kind); others != "" {
		text = append(text, "  jobs of other kinds: "+others)
	} else if len(found)+deleted == 0 {
		text = append(text, emptyTableLine(t, db))
	}

	// Nothing can tell that the job is in a transaction of somebody else's, but a
	// pool is where it would be missed. When a job has the wanted args, it is an
	// option that is wrong.
	_, isPool := db.(core.Beginner)
	if isPool && !slices.ContainsFunc(found, func(c candidate) bool { return !c.argsDiffer }) {
		text = append(text, openTransactionLine)
	}
	return strings.Join(text, "\n")
}

// candidateLines shows the jobs found and how each differs, the closest first:
// those with the wanted args, then those that differ in less, then the newest.
// The one the reader looks for is most likely the one with the wanted args,
// however many of its options are wrong.
func candidateLines(found []candidate) []string {
	if len(found) == 0 {
		return nil
	}
	slices.Reverse(found) // newest first, which the stable sort keeps
	slices.SortStableFunc(found, func(a, b candidate) int {
		if a.argsDiffer != b.argsDiffer {
			if b.argsDiffer {
				return -1
			}
			return 1
		}
		return len(a.differences) - len(b.differences)
	})
	text := []string{"  found 1 job of this kind:"}
	if len(found) > 1 {
		text[0] = fmt.Sprintf("  found %d jobs of this kind, the closest first:", len(found))
	}
	for _, c := range found[:min(len(found), maxJobsShown)] {
		text = append(text, jobLine(c.job))
		for _, difference := range c.differences {
			text = append(text, "        "+difference)
		}
	}
	return appendMore(text, len(found))
}

// manyMatchesMessage says that more than one job is the wanted one, and shows
// them, oldest first.
func manyMatchesMessage(kind string, want wantedJob, matching []candidate) string {
	text := []string{
		fmt.Sprintf("%d %q jobs match, want exactly one", len(matching), kind),
		wantLine(want),
		"  found:",
	}
	for _, c := range matching[:min(len(matching), maxJobsShown)] {
		text = append(text, jobLine(c.job))
	}
	text = append(appendMore(text, len(matching)),
		"  if the code should enqueue them all, set another option in want to pick one, or read them with Enqueued")
	return strings.Join(text, "\n")
}

// notWantedMessage says that count jobs of kind were enqueued where none should
// be, and shows the first of them.
func notWantedMessage(kind string, shown []core.JobDetail, count int) string {
	text := []string{fmt.Sprintf("a %q job was enqueued, want none", kind)}
	if count > 1 {
		text[0] = fmt.Sprintf("%d %q jobs were enqueued, want none", count, kind)
	}
	for _, job := range shown {
		text = append(text, jobLine(job))
	}
	return strings.Join(appendMore(text, count), "\n")
}

// noJobMessage says that no job matches q, and what there is: the job that one should
// follow and what does, and how many jobs there are of each kind.
func noJobMessage(t testing.TB, db core.Executor, q core.JobQuery) string {
	t.Helper()
	text := []string{"no job matches", wantQueryLine(q)}
	if q.SourceJobID != "" {
		text = append(text, "  the "+followedLine(t, db, q.SourceJobID))
	}
	if kinds := countOtherKinds(t, db, core.JobQuery{}, ""); kinds != "" {
		text = append(text, "  jobs there are: "+kinds)
	} else {
		text = append(text, emptyTableLine(t, db))
	}
	if _, isPool := db.(core.Beginner); isPool {
		text = append(text, openTransactionLine)
	}
	return strings.Join(text, "\n")
}

// followedLine says what became of the job with this id, and what followed it.
func followedLine(t testing.TB, db core.Executor, id string) string {
	t.Helper()
	jobs := listJobs(t, db, core.JobQuery{IDs: []string{id}})
	if len(jobs) == 0 {
		return "job it should follow is not in this database"
	}
	said := fmt.Sprintf("%s job it should follow is %s", jobs[0].Kind, jobs[0].State)
	if kinds := countOtherKinds(t, db, core.JobQuery{SourceJobID: id}, ""); kinds != "" {
		return said + ", and is followed by " + kinds
	}
	if slices.Contains(core.NonTerminalStates(), core.JobState(jobs[0].State)) {
		return said + ", so nothing follows it yet"
	}
	return said + ", and nothing follows it"
}

// manyJobsMessage says that count jobs match q, and shows the first of them.
func manyJobsMessage(q core.JobQuery, shown []core.JobDetail, count int) string {
	text := []string{fmt.Sprintf("%d jobs match, want exactly one", count), wantQueryLine(q), "  found:"}
	for _, job := range shown {
		text = append(text, jobLine(job)+"   kind "+orNone(job.Kind))
	}
	text = append(appendMore(text, count),
		"  if the code should enqueue them all, ask for more to pick one, or read them with flywheel.QueryJobs")
	return strings.Join(text, "\n")
}

// wantQueryLine shows each filter of q that is set, by the name of its field.
func wantQueryLine(q core.JobQuery) string {
	var parts []string
	for i, v := 0, reflect.ValueOf(q); i < v.NumField(); i++ {
		if !v.Field(i).IsZero() {
			value, _ := json.Marshal(v.Field(i).Interface()) // a filter that can't be written was refused by the read
			parts = append(parts, v.Type().Field(i).Name+" "+string(value))
		}
	}
	if len(parts) == 0 {
		parts = []string{"any job"}
	}
	return "  want  " + strings.Join(parts, "   ")
}

// failedReadMessage says that reading what from db failed with err, and what to do
// about it.
func failedReadMessage(db core.Executor, what string, err error) string {
	return fmt.Sprintf("can't read %s: %v", what, err) + adviceFor(db, err)
}

// wantLine shows the wanted args and each option that is set.
func wantLine(want wantedJob) string {
	parts := []string{"  want  args " + excerpt(showJSON(want.args), 0, maxArgsBytes)}
	for _, option := range want.options {
		parts = append(parts, option.name+" "+option.value)
	}
	return strings.Join(parts, "   ")
}

// jobLine shows a stored job: its id, state, args and queue.
func jobLine(job core.JobDetail) string {
	return fmt.Sprintf("    %s  %s  args %s   queue %s", job.ID, job.State, showArgs(job), orNone(job.Queue))
}

// showArgs shows a stored job's args as wantLine shows the wanted ones, whatever
// the order and spaces they are stored with. Text that isn't JSON is shown as it
// is.
func showArgs(job core.JobDetail) string {
	args := string(job.Args)
	if value, err := decodeJSON(job.Args); err == nil {
		args = showJSON(value)
	}
	return excerpt(args, 0, maxArgsBytes)
}

// appendMore says how many jobs text leaves out of count.
func appendMore(text []string, count int) []string {
	if count > maxJobsShown {
		text = append(text, fmt.Sprintf("    and %d more", count-maxJobsShown))
	}
	return text
}

// emptyTableLine says that the jobs table has no job, or only deleted ones.
func emptyTableLine(t testing.TB, db core.Executor) string {
	t.Helper()
	if len(listJobs(t, db, core.JobQuery{Deleted: true})) > 0 {
		return "  the jobs table has only deleted jobs, which don't count"
	}
	return "  the jobs table is empty"
}

// countOtherKinds counts the jobs that q matches of every kind but kind, or returns ""
// when there are none.
func countOtherKinds(t testing.TB, db core.Executor, q core.JobQuery, kind string) string {
	t.Helper()
	counts := map[string]int{}
	for _, job := range listJobs(t, db, q) {
		if job.Kind != kind {
			counts[job.Kind]++
		}
	}
	kinds := slices.Sorted(maps.Keys(counts))
	for i, name := range kinds {
		kinds[i] = fmt.Sprintf("%s (%d)", name, counts[name])
	}
	return strings.Join(kinds, ", ")
}

// orNone shows a text value: as it is when it is one plain word, quoted when it
// is not, and none when there is none.
func orNone(value string) string {
	switch {
	case hardToRead(value):
		return quoteOrNone(value)
	case value == "none", strings.Contains(value, " "):
		return strconv.Quote(value)
	case value == "":
		return "none"
	}
	return value
}

// quoteOrNone shows a text value in quotes and in ASCII, or none when there is
// none.
func quoteOrNone(value string) string {
	if value == "" {
		return "none"
	}
	return strconv.QuoteToASCII(value)
}

// hardToRead reports whether a reader could miss a character of text or take it
// for another: a combining mark, a space other than ' ', or one that doesn't
// print. Two texts with such a character can differ and look the same.
func hardToRead(text string) bool {
	return !utf8.ValidString(text) || strings.ContainsFunc(text, func(r rune) bool {
		return unicode.IsMark(r) || !unicode.IsPrint(r)
	})
}

// readable returns text, some JSON, in ASCII when it is hard to read.
func readable(text string) string {
	text, _ = readablePair(text, "")
	return text
}

// readablePair returns two JSON texts that differ, both in ASCII when either is
// hard to read.
func readablePair(got, want string) (gotText, wantText string) {
	if !hardToRead(got) && !hardToRead(want) {
		return got, want
	}
	ascii := func(text string) string {
		var b strings.Builder
		for _, r := range text {
			if r < unicode.MaxASCII {
				b.WriteRune(r)
				continue
			}
			quoted := strconv.QuoteRuneToASCII(r)
			b.WriteString(quoted[1 : len(quoted)-1])
		}
		return b.String()
	}
	return ascii(got), ascii(want)
}

// showTime shows a time to the microsecond, in UTC.
func showTime(at time.Time) string {
	return at.UTC().Format("2006-01-02 15:04:05.999999 UTC")
}

// showJSON shows a value as JSON, with the keys of an object in alphabetical
// order and markup left as it is.
func showJSON(value any) string {
	var text strings.Builder
	encoder := json.NewEncoder(&text)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(value); err != nil {
		return fmt.Sprint(value)
	}
	return strings.TrimSuffix(text.String(), "\n")
}

// showValue shows one JSON value in a difference.
func showValue(value any) string {
	return excerpt(readable(showJSON(value)), 0, maxValueBytes)
}

// plainKey matches an object key that a path can name without quotes.
var plainKey = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_-]*$`)

// keyPath returns what an object key adds to a path.
func keyPath(key string) string {
	if plainKey.MatchString(key) {
		return "." + key
	}
	return "[" + readable(strconv.Quote(key)) + "]"
}

// excerpts shows two values that differ, each cut to what a message has room
// for. Two long ones that start alike are cut to where they part.
func excerpts(got, want string) (gotText, wantText string) {
	const lead = 40 // how much of the common start is kept
	common := 0
	for common < min(len(got), len(want)) && got[common] == want[common] {
		common++
	}
	start := 0
	if common > maxValueBytes-lead {
		start = common - lead
	}
	return excerpt(got, start, maxValueBytes), excerpt(want, start, maxValueBytes)
}

// excerpt returns at most limit bytes of text, from start on. It never cuts a
// character in two, marks what it left out, and then says how long the text is.
func excerpt(text string, start, limit int) string {
	boundary := func(i int) int {
		i = min(i, len(text))
		for i > 0 && i < len(text) && !utf8.RuneStart(text[i]) {
			i--
		}
		return i
	}
	from, to := boundary(start), boundary(start+limit)
	shown := text[from:to]
	if from > 0 {
		shown = "…" + shown
	}
	if to < len(text) {
		shown += "…"
	}
	if from > 0 || to < len(text) {
		shown += fmt.Sprintf(" (%d bytes)", len(text))
	}
	return shown
}
