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
// A job under a limit is inserted held, for due, and comes out of its hold in one place, the
// gate (gatePass), which lets in as many of a key's jobs as its rule allows. A job uses a slot
// of its key exactly while it is in one of the states of slotStatesSQL. Nothing is written to
// take a slot or to give it back: whatever ends the job, holds it or pauses it frees the slot
// with the state. So no crash leaks one. What frees a slot calls freeSlots last, which has the
// key's next job let in.

// LimitKey is a limit and a key of it. The limit's rule counts the jobs of each key separately,
// such as those of each customer. It is written name=key.
type LimitKey struct {
	// Name is the name of the rule. It has no "=" in it.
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
		return newValidationError("limit", "has a key and no name")
	case len(k.Name) > maxLimitBytes || len(k.Key) > maxLimitBytes:
		return newValidationError("limit", "has a name or a key longer than "+strconv.Itoa(maxLimitBytes)+" bytes")
	case strings.Contains(k.Name, "="):
		return newValidationError("limit", `has an "=" in its name, where its key begins`)
	case storableText(k.Name) != k.Name || storableText(k.Key) != k.Key:
		return newValidationError("limit", "holds a NUL or invalid UTF-8")
	}
	return nil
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

// HoldReason is why a job is held. Its string values are the stable wire form persisted on
// jobs rows.
type HoldReason string

// Recognized HoldReason values.
const (
	// HoldDue is a job under a limit whose time has not come yet, or has only just: when it
	// does, the limit decides whether the job may run.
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
	// Name is what the job waits for, as LimitKey.String writes it for HoldLimit. It is empty
	// for HoldDue, which waits for the time in Until.
	Name string `json:"name,omitempty"`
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

// limitKeyOf returns the limit that the columns limit_name and limit_key hold, zero for none. The
// name alone says whether there is one.
func limitKeyOf(name, key *string) LimitKey {
	if name == nil {
		return LimitKey{}
	}
	return LimitKey{Name: *name, Key: deref(key)}
}

// setLimit puts a row that is being inserted under limit, unless that is zero: the job is held,
// and its hold is written by the insert (insertJobsSQL).
func (r *jobRow) setLimit(limit LimitKey) {
	if limit.limited() {
		r.State, r.LimitName, r.LimitKey = string(StateHeld), &limit.Name, &limit.Key
	}
}

// slotStatesSQL is the condition that a job uses a slot of its key, as jobs_limit_used spells it.
// See that index for why the state is an expression.
const slotStatesSQL = `state || '' IN ('available', 'running', 'retryable', 'scheduled')`

// usesSlot reports whether a job in state uses a slot of its key (slotStatesSQL).
func usesSlot(state JobState) bool {
	return state == StateRunning || slices.Contains(claimableStates, string(state))
}

// holdOf returns why r is held, nil for a job in any other state.
func holdOf(r jobRow) *JobHold {
	if r.HeldAt == nil {
		return nil
	}
	hold := &JobHold{Reason: HoldReason(deref(r.HoldReason)), Since: *r.HeldAt, Until: r.HoldUntil}
	if limit := limitOf(r); limit != nil && hold.Reason == HoldLimit {
		hold.Name = limit.String()
	}
	return hold
}

// clearHold has upd, the columns that a control writes to move a job to another state, end its
// hold.
func clearHold(upd map[string]any) map[string]any {
	upd["hold_reason"], upd["hold_until"], upd["held_at"] = nil, nil, nil
	return upd
}
