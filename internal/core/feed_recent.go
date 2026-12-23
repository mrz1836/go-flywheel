package core

import (
	"context"
	"fmt"
)

// recentCursorPrefix versions RecentRunFinishes' cursor. It differs from the
// feed's on purpose: a position there resumes toward newer finishes and one here
// toward older ones, so neither read accepts the other's cursor.
const recentCursorPrefix = "rr1."

// RecentRunFinishesParams configures a RecentRunFinishes page. The zero value
// reads the newest 100 finishes.
type RecentRunFinishesParams struct {
	// Before is the NextCursor of the previous page; empty starts at the newest
	// finish. A cursor of ListRunFinishes is refused.
	Before string
	// Kinds and Queues keep the finishes of any of these kinds and queues; empty
	// keeps every one.
	Kinds  []string
	Queues []string
	// Limit caps the finishes a page returns: zero or negative selects 100, and a
	// larger value than MaxReadLimit reads MaxReadLimit.
	Limit int
}

// RecentRunFinishesPage is one page of RecentRunFinishes.
type RecentRunFinishesPage struct {
	// Finishes is the page, descending by finish time, then run id; empty, never
	// nil, when no finish matched.
	Finishes []RunFinish `json:"finishes"`
	// NextCursor reads the older finishes: pass it as Before. It is empty once the
	// page has reached the oldest entry. A page can be short, or empty, and still
	// have one (see RecentRunFinishes, Cost).
	NextCursor string `json:"next_cursor,omitempty"`
}

// RecentRunFinishes reads the finish log newest first, one page at a time,
// through db as given and with no transaction of its own: what an operator's
// "what just finished" view shows. Its first page starts at the newest finish
// committed, and each NextCursor reads further back.
//
// # Not a feed
//
// Use ListRunFinishes to consume finishes. This read has no settle window, so a
// finalize that stamped its finish before a page was read, and committed after,
// can land above a cursor already issued, and paging back from it never returns
// that finish. A view that reads its first page again shows it; a consumer that
// must see every finish once would miss it. The two reads' cursors are not
// interchangeable, and each refuses the other's.
//
// # Cost
//
// A page walks job_run_finishes' primary key backwards, at most 1,000 entries,
// and reads each entry's run by primary key. Kinds and Queues are applied to
// those entries, so a filter that matches rarely returns a short or empty page
// with a NextCursor rather than a long scan; page on from it. An entry whose run
// retention has deleted is scanned and skipped.
//
// # Refusals
//
// Before any statement runs, it returns a *ValidationError for a cursor this
// function did not issue (before).
func RecentRunFinishes(ctx context.Context, db Executor, p RecentRunFinishesParams) (RecentRunFinishesPage, error) {
	query, args := recentScanSQL, []any{feedScanLimit}
	if p.Before != "" {
		pos, err := decodeRecentCursor(p.Before)
		if err != nil {
			return RecentRunFinishesPage{}, err
		}
		query, args = recentScanBeforeSQL, []any{pos.At, pos.At, pos.At, pos.RunID, feedScanLimit}
	}
	entries, err := queryFeedEntries(ctx, withSQLiteTimes(db), query, args...)
	if err != nil {
		return RecentRunFinishesPage{}, fmt.Errorf("flywheel: recent run finishes: %w", err)
	}

	limit := readLimit(p.Limit, defaultFeedLimit)
	page := RecentRunFinishesPage{Finishes: make([]RunFinish, 0, min(len(entries), limit))}
	// passed counts the entries the page has dealt with: every one scanned, or
	// those up to the finish that filled it.
	passed := len(entries)
	for i, e := range entries {
		if !e.found || !feedMatches(p.Kinds, e.Kind) || !feedMatches(p.Queues, e.Queue) {
			continue
		}
		page.Finishes = append(page.Finishes, e.RunFinish)
		if len(page.Finishes) == limit {
			passed = i + 1
			break
		}
	}
	// A scan shorter than its limit reached the oldest entry, so a page that dealt
	// with all of it is the last.
	if passed < len(entries) || len(entries) == feedScanLimit {
		last := entries[passed-1]
		page.NextCursor = encodeFeedPos(recentCursorPrefix, feedPos{At: last.FinishedAt, RunID: last.RunID})
	}
	return page, nil
}

// The statements RecentRunFinishes scans the log with, newest first and at most
// feedScanLimit entries, each with its run.
const (
	// recentScanSQL starts at the newest entry. Its value is the scan's limit.
	recentScanSQL = feedEntrySQL +
		`ORDER BY finished_at DESC, run_id DESC LIMIT $1) f ` + recentJoinSQL
	// recentScanBeforeSQL starts before a position. As in feedScanSQL, the plain
	// bound on finished_at is what starts the range on the primary key, and the OR
	// drops the entries at the position's time from its run id on. Its values are
	// the position's time three times, its run id and the scan's limit.
	recentScanBeforeSQL = feedEntrySQL +
		`WHERE finished_at <= $1 AND (finished_at < $2 OR (finished_at = $3 AND run_id < $4)) ` +
		`ORDER BY finished_at DESC, run_id DESC LIMIT $5) f ` + recentJoinSQL
	// recentJoinSQL joins each entry's run, keeping an entry whose run is gone so
	// the cursor can pass it.
	recentJoinSQL = `LEFT JOIN job_runs r ON r.id = f.run_id ` +
		`ORDER BY f.finished_at DESC, f.run_id DESC`
)

// decodeRecentCursor reads a cursor RecentRunFinishes issued, refusing any
// other. A position always names a run: an empty id would not compare with a
// host's uuid column.
func decodeRecentCursor(raw string) (feedPos, error) {
	pos, ok := decodeFeedPos(recentCursorPrefix, raw)
	if !ok || pos.RunID == "" {
		return feedPos{}, newValidationError("before", "is malformed: pass the NextCursor of a previous page")
	}
	return pos, nil
}
