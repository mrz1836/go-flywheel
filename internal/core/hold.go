package core

import "time"

// A job is held while the runtime itself keeps it out of the claim: its state is held, and
// hold_reason, hold_until and held_at say why, until when and since when. They are NULL in
// every other state, and the partial indexes on them rest on that. So whatever takes a job out
// of the state clears them with it (clearHold).

// LimitKey is a limit, and whose budget of it: the rule called Name, counted separately for
// each Key.
type LimitKey struct {
	// Name is the rule's name.
	Name string `json:"name"`
	// Key is whose budget it is. Empty is one budget for the whole name.
	Key string `json:"key,omitempty"`
}

// String returns the key as name=key, or the name alone when it has no key.
func (k LimitKey) String() string {
	if k.Key == "" {
		return k.Name
	}
	return k.Name + "=" + k.Key
}

// HoldReason is why a job is held. Its string values are the stable wire form persisted on
// jobs rows.
type HoldReason string

// Recognized HoldReason values.
const (
	// HoldDue is a job under a limit whose time has not come yet, or has only just: when it
	// does, the limit decides whether the job may run.
	HoldDue HoldReason = "due"
	// HoldLimit is a job whose time has come, and for which its limit has no room.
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
	return &LimitKey{Name: *r.LimitName, Key: deref(r.LimitKey)}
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
