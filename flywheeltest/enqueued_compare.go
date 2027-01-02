package flywheeltest

import (
	"encoding"
	"encoding/json"
	"fmt"
	"maps"
	"math/big"
	"reflect"
	"slices"
	"strconv"
	"testing"
	"time"

	core "github.com/mrz1836/go-flywheel/internal/core"
)

// wantedJob is the job RequireEnqueued looks for: its args as decoded JSON, and
// the options that are set.
type wantedJob struct {
	args    any
	options []wantedOption
}

// wantedOption is one option that is set in want: its name, its value as a
// message shows it, and how a job is held against it.
type wantedOption struct {
	name, value string
	// differences returns a line for each way in which job is not as wanted.
	differences func(job core.JobDetail) []string
}

// candidate is a job of the wanted kind, and how it differs from the wanted one:
// a line for the args, however much of them differs, and those of each option.
type candidate struct {
	job         core.JobDetail
	argsDiffer  bool
	differences []string
}

// newWantedJob returns the job args and want describe, or fails the test when no
// job can have them.
func newWantedJob(t testing.TB, args any, want core.InsertOpts) wantedJob {
	t.Helper()
	if want.Exec != nil {
		t.Fatal("want.Exec is set: to look for a job in a transaction, pass the transaction as db and leave Exec nil")
	}
	decodedArgs, err := storedForm(args)
	if err != nil {
		t.Fatalf("the args can't be stored as JSON, so no job has them: %v", err)
	}
	if keys, isObject := decodedArgs.(map[string]any); isObject && len(keys) == 0 {
		if field, reason := fieldLeftOut(reflect.ValueOf(args)); field != "" {
			t.Fatalf("the args are stored as {}: field %s is set, but JSON leaves it out because %s, so its value can't be checked, "+
				"and the worker would not receive it either", field, reason)
		}
	}
	metadata, err := storedForm(want.Metadata)
	if err != nil {
		t.Fatalf("want.Metadata can't be stored as JSON, so no job has it: %v", err)
	}
	next := make([]core.ContinuationView, len(want.OnEnd))
	for i, c := range want.OnEnd {
		if next[i], err = storedNext(c); err != nil {
			t.Fatalf("the args of want.OnEnd[%d] can't be stored as JSON, so no job has them: %v", i, err)
		}
	}
	keys, _ := metadata.(map[string]any)
	return wantedJob{args: decodedArgs, options: wantedOptions(want, keys, next)}
}

// storedNext returns c as a job that has it shows it. Args left nil stay absent, which
// is how the job stores that its own args are passed on.
func storedNext(c core.Continuation) (core.ContinuationView, error) {
	view := core.ContinuationView{
		On: c.On, Kind: c.Kind, Queue: c.Queue, Priority: c.Priority, ExecutorClass: c.ExecutorClass, Tags: c.Tags,
	}
	if c.Limit != (core.LimitKey{}) {
		view.Limit = &c.Limit
	}
	if c.Args == nil {
		return view, nil
	}
	var err error
	view.Args, err = core.StoredArgs(c.Args)
	return view, err
}

// storedForm returns v as a read of the database decodes it: through JSON.
func storedForm(v any) (any, error) {
	text, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	return decodeJSON(text)
}

// fieldLeftOut returns a field of v, a struct or a pointer to one, that is set
// though JSON leaves it out, and the reason it does. It returns none for a type
// that writes its own JSON. The fields of an embedded struct are v's own, as they
// are to encoding/json.
func fieldLeftOut(v reflect.Value) (field, reason string) {
	for v.Kind() == reflect.Pointer {
		v = v.Elem()
	}
	if v.Kind() != reflect.Struct || writesJSON(v.Type()) || v.CanAddr() && writesJSON(v.Addr().Type()) {
		return "", ""
	}
	for i := range v.NumField() {
		f, name := v.Type().Field(i), v.Type().Name()+"."+v.Type().Field(i).Name
		embedded := f.Type
		if embedded.Kind() == reflect.Pointer {
			embedded = embedded.Elem()
		}
		switch {
		case v.Field(i).IsZero():
		case f.Tag.Get("json") == "-":
			return name, `its tag is json:"-"`
		case f.Anonymous && embedded.Kind() == reflect.Struct:
			if field, reason = fieldLeftOut(v.Field(i)); field != "" {
				return field, reason
			}
		case !f.IsExported():
			return name, "it isn't exported"
		}
	}
	return "", ""
}

// writesJSON reports whether a value of type typ writes its own JSON.
func writesJSON(typ reflect.Type) bool {
	return typ.Implements(reflect.TypeFor[json.Marshaler]()) || typ.Implements(reflect.TypeFor[encoding.TextMarshaler]())
}

// wantedOptions returns every option set in want, whose Metadata decodes to
// metadata and whose OnEnd is stored as next, in the order a message shows them. A new
// field of InsertOpts is compared here, as the insert stores it.
func wantedOptions(want core.InsertOpts, metadata map[string]any, next []core.ContinuationView) []wantedOption {
	var options []wantedOption
	equal := func(name, value string, stored func(core.JobDetail) string) {
		options = append(options, wantedOption{name, orNone(value), func(job core.JobDetail) []string {
			if got := stored(job); got != value {
				gotText, wantText := orNone(got), orNone(value)
				if hardToRead(got) || hardToRead(value) {
					gotText, wantText = quoteOrNone(got), quoteOrNone(value)
				}
				return []string{fmt.Sprintf("%s: got %s, want %s", name, gotText, wantText)}
			}
			return nil
		}})
	}
	text := func(name, value string, stored func(core.JobDetail) string) {
		if value != "" {
			equal(name, value, stored)
		}
	}
	number := func(name string, value int, stored func(core.JobDetail) int) {
		if value != 0 {
			equal(name, strconv.Itoa(value), func(job core.JobDetail) string { return strconv.Itoa(stored(job)) })
		}
	}

	text("queue", want.Queue, func(job core.JobDetail) string { return job.Queue })
	number("priority", want.Priority, func(job core.JobDetail) int { return job.Priority })
	number("max_attempts", want.MaxAttempts, func(job core.JobDetail) int { return job.MaxAttempts })
	text("executor_class", string(want.ExecutorClass), func(job core.JobDetail) string { return job.ExecutorClass })
	text("unique_key", want.UniqueKey, func(job core.JobDetail) string { return job.UniqueKey })
	text("unique_active_key", want.UniqueActiveKey, func(job core.JobDetail) string { return job.UniqueActiveKey })
	if want.Parent != nil {
		equal("parent", *want.Parent, func(job core.JobDetail) string { return job.ParentJobID })
	}
	if want.Timeout != 0 {
		equal("timeout", storedTimeout(want.Timeout), func(job core.JobDetail) string {
			if job.TimeoutMs == nil {
				return ""
			}
			return (time.Duration(*job.TimeoutMs) * time.Millisecond).String()
		})
	}
	if want.Limit != (core.LimitKey{}) {
		options = append(options, wantedLimit(want.Limit))
	}
	if want.ScheduleAt != nil {
		options = append(options, wantedTime("schedule_at", *want.ScheduleAt, func(job core.JobDetail) *time.Time { return &job.ScheduledAt }))
	}
	if want.ExpiresAt != nil {
		options = append(options, wantedTime("expires_at", *want.ExpiresAt, func(job core.JobDetail) *time.Time { return job.ExpiresAt }))
	}
	if want.ExpiresIn != 0 {
		options = append(options, wantedExpiresIn(want.ExpiresIn))
	}
	if len(want.Tags) > 0 {
		options = append(options, wantedTags(want.Tags))
	}
	if len(metadata) > 0 {
		options = append(options, wantedMetadata(metadata))
	}
	text("request_id", want.RequestID, func(job core.JobDetail) string {
		stored, _ := decodeJSON(job.Metadata)
		keys, _ := stored.(map[string]any)
		id, _ := keys[core.MetadataKeyRequestID].(string)
		return id
	})
	if len(next) > 0 {
		options = append(options, wantedOnEnd(next))
	}
	return options
}

// storedTimeout returns timeout as an insert stores it, in whole milliseconds:
// "" when it is negative, which stores none.
func storedTimeout(timeout time.Duration) string {
	if timeout < 0 {
		return ""
	}
	return timeout.Truncate(time.Millisecond).String()
}

// isLimit reports whether got, nil for none, is the limit want: the same key, and the same name where
// want has one. A kind can give the name, and then an insert gives the key alone.
func isLimit(got *core.LimitKey, want core.LimitKey) bool {
	return got != nil && got.Key == want.Key && (want.Name == "" || got.Name == want.Name)
}

// wantedLimit wants a job under limit.
func wantedLimit(limit core.LimitKey) wantedOption {
	const name = "limit"
	return wantedOption{name, limit.String(), func(job core.JobDetail) []string {
		if isLimit(job.Limit, limit) {
			return nil
		}
		got := "none"
		if job.Limit != nil {
			got = job.Limit.String()
		}
		return []string{fmt.Sprintf("%s: got %s, want %s", name, got, limit)}
	}}
}

// wantedTime wants a job whose time stored, nil for none, is at. PostgreSQL keeps whole
// microseconds, and a driver cuts or rounds the rest, so less than one apart is equal.
func wantedTime(name string, at time.Time, stored func(core.JobDetail) *time.Time) wantedOption {
	return wantedOption{name, showTime(at), func(job core.JobDetail) []string {
		got := "none"
		if t := stored(job); t != nil {
			if t.Sub(at).Abs() < time.Microsecond {
				return nil
			}
			got = showTime(*t)
		}
		return []string{fmt.Sprintf("%s: got %s, want %s", name, got, showTime(at))}
	}}
}

// wantedExpiresIn wants a job that expires in after it is due, or one that never does for a
// negative in, as in an insert. Less than a microsecond apart is equal, as in wantedTime. It
// may be later by a tenth of in, or by a second: on PostgreSQL the due time of a job that is
// given none is the start of its transaction, and its expiry counts from the insert.
func wantedExpiresIn(in time.Duration) wantedOption {
	const name = "expires_in"
	want := "none"
	if in > 0 {
		want = in.String()
	}
	return wantedOption{name, want, func(job core.JobDetail) []string {
		got := "none"
		if job.ExpiresAt != nil {
			after := job.ExpiresAt.Sub(job.ScheduledAt)
			// Of the difference, since a sum of the longest durations there are would overflow.
			if late := after - in; in > 0 && late > -time.Microsecond && late < max(in/10, time.Second)+time.Microsecond {
				return nil
			}
			got = after.Round(time.Microsecond).String()
		} else if in < 0 {
			return nil
		}
		return []string{fmt.Sprintf("%s: got %s, want %s", name, got, want)}
	}}
}

// wantedTags wants a job that has every one of tags.
func wantedTags(tags []string) wantedOption {
	const name = "tags"
	return wantedOption{name, readable(showJSON(tags)), func(job core.JobDetail) []string {
		var missing []string
		for _, tag := range tags {
			if !slices.Contains(job.Tags, tag) {
				missing = append(missing, tag)
			}
		}
		if missing == nil {
			return nil
		}
		gotText, missingText := readablePair(showJSON(job.Tags), showJSON(missing))
		return []string{fmt.Sprintf("%s: got %s, missing %s", name, gotText, missingText)}
	}}
}

// wantedMetadata wants a job whose metadata has every key of wanted, with an
// equal value.
func wantedMetadata(wanted map[string]any) wantedOption {
	const name = "metadata"
	return wantedOption{name, showValue(wanted), func(job core.JobDetail) []string {
		decoded, err := decodeJSON(job.Metadata)
		if err != nil {
			return []string{fmt.Sprintf("%s: not valid JSON: %v", name, err)}
		}
		stored, _ := decoded.(map[string]any)
		var differences []string
		for _, key := range slices.Sorted(maps.Keys(wanted)) {
			if d := memberDifference(name+keyPath(key), stored, wanted, key); d != "" {
				differences = append(differences, d)
			}
		}
		return differences
	}}
}

// wantedOnEnd wants a job that has every one of wanted among what follows its end.
func wantedOnEnd(wanted []core.ContinuationView) wantedOption {
	const name = "on_end"
	return wantedOption{name, readable(showJSON(wanted)), func(job core.JobDetail) []string {
		var missing []core.ContinuationView
		for _, want := range wanted {
			if !slices.ContainsFunc(job.OnEnd, func(got core.ContinuationView) bool { return isNext(got, want) }) {
				missing = append(missing, want)
			}
		}
		if missing == nil {
			return nil
		}
		got := "none"
		if len(job.OnEnd) > 0 {
			got = showJSON(job.OnEnd)
		}
		gotText, missingText := readablePair(got, showJSON(missing))
		return []string{fmt.Sprintf("%s: got %s, missing %s", name, gotText, missingText)}
	}}
}

// isNext reports whether got, which a job has, is the continuation want describes: the
// same condition, kind and args, and the same routing where want has any. Its tags must
// all be there.
func isNext(got, want core.ContinuationView) bool {
	if got.On != want.On || got.Kind != want.Kind || (got.Args == nil) != (want.Args == nil) ||
		want.Queue != "" && got.Queue != want.Queue ||
		want.Priority != 0 && got.Priority != want.Priority ||
		want.Limit != nil && !isLimit(got.Limit, *want.Limit) ||
		want.ExecutorClass != "" && got.ExecutorClass != want.ExecutorClass {
		return false
	}
	for _, tag := range want.Tags {
		if !slices.Contains(got.Tags, tag) {
			return false
		}
	}
	if want.Args == nil {
		return true
	}
	gotArgs, gotErr := decodeJSON(got.Args)
	wantArgs, wantErr := decodeJSON(want.Args)
	return gotErr == nil && wantErr == nil && firstDifference("args", gotArgs, wantArgs) == ""
}

// compare holds job against the wanted one.
func (w wantedJob) compare(job core.JobDetail) candidate {
	c := candidate{job: job}
	if args, err := decodeJSON(job.Args); err != nil {
		c.differences = append(c.differences, "args: not valid JSON: "+err.Error())
	} else if d := firstDifference("args", args, w.args); d != "" {
		c.differences = append(c.differences, d)
	}
	c.argsDiffer = len(c.differences) > 0
	for _, option := range w.options {
		c.differences = append(c.differences, option.differences(job)...)
	}
	return c
}

// firstDifference returns a line that names the first path, from path on, at
// which got is not want, or "" when the two are equal. Both are JSON values from
// decodeJSON. Keys are compared in alphabetical order.
func firstDifference(path string, got, want any) string {
	switch want := want.(type) {
	case map[string]any:
		if got, ok := got.(map[string]any); ok {
			keys := maps.Clone(got)
			maps.Copy(keys, want)
			for _, key := range slices.Sorted(maps.Keys(keys)) {
				if d := memberDifference(path+keyPath(key), got, want, key); d != "" {
					return d
				}
			}
			return ""
		}
	case []any:
		if got, ok := got.([]any); ok {
			return firstItemDifference(path, got, want)
		}
	case json.Number:
		if got, ok := got.(json.Number); ok && sameNumber(got, want) {
			return ""
		}
	default: // a string, a bool or null
		if got == want {
			return ""
		}
	}
	gotText, wantText := excerpts(readablePair(showJSON(got), showJSON(want)))
	return fmt.Sprintf("%s: got %s, want %s", path, gotText, wantText)
}

// memberDifference is firstDifference for one key of two JSON objects, at path.
func memberDifference(path string, got, want map[string]any, key string) string {
	gotValue, isThere := got[key]
	wantValue, isWanted := want[key]
	switch {
	case !isThere:
		return fmt.Sprintf("%s: missing, want %s", path, showValue(wantValue))
	case !isWanted:
		return fmt.Sprintf("%s: got %s, want no such key", path, showValue(gotValue))
	}
	return firstDifference(path, gotValue, wantValue)
}

// firstItemDifference is firstDifference for two JSON arrays, at path.
func firstItemDifference(path string, got, want []any) string {
	for i := range max(len(got), len(want)) {
		at := fmt.Sprintf("%s[%d]", path, i)
		switch {
		case i >= len(got):
			return fmt.Sprintf("%s: missing, want %s", at, showValue(want[i]))
		case i >= len(want):
			return fmt.Sprintf("%s: got %s, want no such item", at, showValue(got[i]))
		}
		if d := firstDifference(at, got[i], want[i]); d != "" {
			return d
		}
	}
	return ""
}

// sameNumber reports whether two JSON numbers have the same value: PostgreSQL
// stores 1e-7 as 0.0000001. Rat refuses an exponent past a million rather than
// work the number out, and one that large is the same number only when its text
// is. PostgreSQL stores no such number, and SQLite keeps the text as it was.
func sameNumber(a, b json.Number) bool {
	if a == b {
		return true
	}
	x, okX := new(big.Rat).SetString(a.String())
	y, okY := new(big.Rat).SetString(b.String())
	return okX && okY && x.Cmp(y) == 0
}
