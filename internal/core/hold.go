package core

import (
	"cmp"
	"slices"
	"strconv"
	"strings"
	"time"
)

// A job is held while the runtime itself keeps it out of the claim: its state is held, and
// hold_reason, hold_until and held_at say why, until when and since when. They are NULL in
// every other state, and the partial indexes on them rest on that. So whatever takes a job out
// of the state clears them with it (clearHold).
//
// A job under a limit is inserted held, for its due time. The words for what follows are:
//
//   - A job has a place under its limit while it is available, running, retryable or scheduled
//     (placeStatesSQL). Nothing else is written for it, so whatever ends, holds or pauses the
//     job frees the place with the state, and no crash leaks one. A slot is a Runner's.
//   - The gate lets a job in: it gives a held job a place, and nothing else does. That happens
//     in a look at the job's key, which locks the key, reads what it has, decides, and writes
//     that.
//   - A pass of the gate looks at the keys of jobs that have come due, at those that were
//     nudged and at those whose time for another look has come. A release looks at keys of
//     which places have just been freed, and the sweep's walk at all there are, for what was
//     missed.
//   - A nudge is a row that commits with a change, and has the next pass look at keys.
//
// This file has the types and the columns. hold_decide.go decides who gets in, without a
// database. hold_lock.go locks keys, and hold_gate.go has the look and the pass,
// hold_release.go the release, hold_sweep.go the walk and hold_nudge.go the nudges. The
// statements are in hold_postgres.go and hold_sqlite.go, and what both share in hold_sql.go.
// hold_runner.go is a Runner's part, hold_controls.go that of the controls, and hold_kinds.go
// has the limit that a kind names. limit_rules.go and limit_list.go set the rules and list
// them.

// LimitKey is a limit and a key of it. The limit's rule counts the jobs of each key
// separately, such as those of each customer. It is written name=key.
type LimitKey struct {
	// Name is the name of the rule. It has no "=" in it, and no space at either end.
	Name string `json:"name"`
	// Key is what the rule counts separately, such as a customer's id. Jobs of the Name without a
	// Key are counted together.
	Key string `json:"key,omitempty"`
}

// String returns the key as name=key, or the name alone when it has no key.
func (k LimitKey) String() string {
	if k.Key == "" {
		return k.Name
	}
	return k.Name + "=" + k.Key
}

// maxLimitBytes is the most bytes in the name or the key of a limit. Both are in indexes.
const maxLimitBytes = 256

// check refuses a limit that no job can have.
func (k LimitKey) check() error {
	switch {
	case k.Name == "" && k.Key != "":
		return newValidationError("limit", "has a key and no name: give the Name too, or insert through a Client whose Registry knows the kind "+
			"(ClientOpts.Registry), when its worker names the limit")
	}
	if fault := limitNameFault(k.Name); fault != "" {
		return newValidationError("limit", "has a name that "+fault)
	}
	if fault := limitKeyFault(k.Key); fault != "" {
		return newValidationError("limit", "has a key that "+fault)
	}
	return nil
}

// limitNameFault says what is wrong with name as a limit's, and nothing when it may be one. It
// names no function or field, since it is read in the command line and the operator API too.
func limitNameFault(name string) string {
	switch {
	case strings.Contains(name, "="):
		return `has an "=" in it, where a key begins: give the key apart`
	case strings.TrimSpace(name) != name:
		return "begins or ends with a space, and so is another than the one without"
	}
	return limitKeyFault(name)
}

// limitKeyFault is limitNameFault for a key, which may have more in it.
func limitKeyFault(key string) string {
	switch {
	case len(key) > maxLimitBytes:
		return "is longer than " + strconv.Itoa(maxLimitBytes) + " bytes"
	case storableText(key) != key:
		return "holds a NUL or invalid UTF-8"
	}
	return ""
}

// limited reports whether k is a limit, and not the zero value, which is none.
func (k LimitKey) limited() bool { return k.Name != "" }

// compare orders keys by their bytes, name first. Every transaction locks its keys in this
// order, which is that of the columns too, whose collation is C on PostgreSQL.
func (k LimitKey) compare(o LimitKey) int {
	return cmp.Or(strings.Compare(k.Name, o.Name), strings.Compare(k.Key, o.Key))
}

// inLockOrder returns those of keys that are a limit, each once, in the order they are locked.
func inLockOrder(keys []LimitKey) []LimitKey {
	keys = slices.DeleteFunc(slices.Clone(keys), func(k LimitKey) bool { return !k.limited() })
	slices.SortFunc(keys, LimitKey.compare)
	return slices.Compact(keys)
}

// HoldReason is why a job is held. JobView.Limit says under which limit. Its string values are
// the stable wire form persisted on jobs rows.
type HoldReason string

// Recognized HoldReason values.
const (
	// HoldDue is a job under a limit whose time has not come yet, or has only just: when it
	// does, the limit decides whether the job may run. JobHold.Until has the time.
	HoldDue HoldReason = "due"
	// HoldLimit is a job whose time has come, and for which its limit has had no room yet.
	HoldLimit HoldReason = "limit"
)

// Valid reports whether r is a recognized HoldReason.
func (r HoldReason) Valid() bool {
	switch r {
	case HoldDue, HoldLimit:
		return true
	default:
		return false
	}
}

// JobHold says why a job is held, and since when.
type JobHold struct {
	Reason HoldReason `json:"reason"`
	// Since is when this hold began. A job that is held for one reason after another has a
	// new one each time.
	Since time.Time `json:"since"`
	// Until is when the runtime looks at the job again by itself, nil when it waits for
	// something else to happen first.
	Until *time.Time `json:"until,omitempty"`
}

// limitOf returns the limit r is under, nil for none.
func limitOf(r jobRow) *LimitKey {
	if r.LimitName == nil {
		return nil
	}
	return new(limitKeyOf(r.LimitName, r.LimitKey))
}

// limitKeyOf returns the limit that the columns limit_name and limit_key hold, zero for none.
// The name alone says whether there is one.
func limitKeyOf(name, key *string) LimitKey {
	if name == nil {
		return LimitKey{}
	}
	return LimitKey{Name: *name, Key: deref(key)}
}

// setLimit puts a row that is being inserted under limit, unless that is zero: the job is
// held, and its hold is written by the insert (insertJobsSQL).
func (r *jobRow) setLimit(limit LimitKey) {
	if limit.limited() {
		r.State, r.LimitName, r.LimitKey = string(StateHeld), &limit.Name, &limit.Key
	}
}

// hasPlace reports whether a job in state has a place under its limit (placeStatesSQL).
func hasPlace(state JobState) bool {
	return state == StateRunning || slices.Contains(claimableStates, string(state))
}

// holdOf returns why r is held, nil for a job in any other state.
func holdOf(r jobRow) *JobHold {
	if r.HeldAt == nil {
		return nil
	}
	return &JobHold{Reason: HoldReason(deref(r.HoldReason)), Since: *r.HeldAt, Until: r.HoldUntil}
}

// clearHold has upd, the columns that a control writes to move a job to another state, end its
// hold.
func clearHold(upd map[string]any) map[string]any {
	upd["hold_reason"], upd["hold_until"], upd["held_at"] = nil, nil, nil
	return upd
}
