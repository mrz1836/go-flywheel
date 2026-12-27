package core

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"strings"
)

// defaultChildrenLimit is a ListChildren page when Limit is not positive.
const defaultChildrenLimit = 50

// childrenCursorPrefix versions ListChildren's cursor, so a later shape can
// tell its own cursors from this one's.
const childrenCursorPrefix = "jc1."

// ListChildrenParams configures a ListChildren page. The zero value lists a
// parent's newest 50 children in every state.
type ListChildrenParams struct {
	// States keeps the children in any of these states; empty keeps every one.
	States []JobState
	// Cursor is the NextCursor of the previous page; empty reads the first page.
	Cursor string
	// Limit caps the page: zero or negative selects 50, and a larger value than
	// MaxReadLimit reads MaxReadLimit.
	Limit int
}

// ListChildren lists a parent's children newest first by id, one page at a
// time, reading through db as given, with no transaction of its own. Each item
// is built as QueryJobs builds one: its view, its metadata, and its latest
// attempt's run in summary. Soft-deleted children never appear, and a parent
// with no children, or none that exists, reads an empty page.
//
// The page is one range of jobs_parent_state per call. NextCursor, set only
// when another page exists, continues the same parent's listing. Before any
// statement runs, it returns a *ValidationError for an unknown state (states)
// and for a cursor it did not issue (cursor).
func ListChildren(ctx context.Context, db Executor, parentJobID string, p ListChildrenParams) (JobPage, error) {
	for _, s := range p.States {
		if !s.Valid() {
			return JobPage{}, newValidationError("states", fmt.Sprintf("%q is not a job state", s))
		}
	}
	after := ""
	if p.Cursor != "" {
		id, err := decodeChildrenCursor(p.Cursor)
		if err != nil {
			return JobPage{}, err
		}
		after = id
	}
	limit := readLimit(p.Limit, defaultChildrenLimit)
	ex := withSQLiteTimes(db)

	var a sqlArgs
	where := append(jobFilterConds(&a, JobQuery{States: p.States}, dialectOf(ex)),
		"jobs.parent_job_id = "+a.bind(parentJobID))
	if after != "" {
		where = append(where, "jobs.id < "+a.bind(after))
	}
	query := listPageSQL(&a, dialectOf(ex), where, "jobs.id DESC", limit+1)
	rows, err := queryListRows(ctx, ex, query, a.vals)
	if err != nil {
		return JobPage{}, fmt.Errorf("flywheel: list children: %w", err)
	}
	page := JobPage{Items: make([]JobListItem, 0, min(len(rows), limit))}
	if len(rows) > limit {
		rows = rows[:limit]
		page.NextCursor = childrenCursorPrefix + base64.RawURLEncoding.EncodeToString([]byte(rows[limit-1].Job.ID))
	}
	for i := range rows {
		page.Items = append(page.Items, jobListItemFromRow(rows[i]))
	}
	return page, nil
}

// decodeChildrenCursor reads the last id of the page a ListChildren cursor
// follows, refusing a cursor ListChildren did not issue.
func decodeChildrenCursor(raw string) (string, error) {
	malformed := newValidationError("cursor", "is malformed: pass the NextCursor of a previous page")
	body, ok := strings.CutPrefix(raw, childrenCursorPrefix)
	if !ok {
		return "", malformed
	}
	id, err := base64.RawURLEncoding.DecodeString(body)
	if err != nil || len(id) == 0 {
		return "", malformed
	}
	return string(id), nil
}

const (
	// DefaultTreeDepth is how many levels below its root JobTree lists when
	// JobTreeParams.MaxDepth is zero.
	DefaultTreeDepth = 5
	// MaxTreeDepth is the most levels below its root JobTree lists.
	MaxTreeDepth = 10
	// DefaultTreeNodes is how many nodes JobTree lists when
	// JobTreeParams.MaxNodes is zero.
	DefaultTreeNodes = 500
	// MaxTreeNodes is the most nodes JobTree lists.
	MaxTreeNodes = 2000
)

// JobTreeParams bounds a JobTree walk.
type JobTreeParams struct {
	// MaxDepth is how many levels below the root the walk lists: zero or
	// negative selects DefaultTreeDepth, and a larger value than MaxTreeDepth
	// reads MaxTreeDepth.
	MaxDepth int
	// MaxNodes is how many nodes the walk lists, the root included: zero or
	// negative selects DefaultTreeNodes, and a larger value than MaxTreeNodes
	// reads MaxTreeNodes.
	MaxNodes int
}

// JobTreeNode is one job of a tree: its view, its depth, how many children it
// has, and the jobs the walk listed under it: those that follow it, and its children.
type JobTreeNode struct {
	JobView
	// Depth is 0 for the root, 1 for the jobs under it, and so on.
	Depth int `json:"depth"`
	// ChildCount is every child the job has, listed or not, soft-deleted ones
	// aside. The jobs that follow it are not among them.
	ChildCount int64 `json:"child_count"`
	// Continuations are the jobs that follow this one (Continuation) and that the walk
	// listed, newest first by id.
	Continuations []JobTreeNode `json:"continuations,omitempty"`
	// Children are the job's children that the walk listed, newest first by id: all
	// ChildCount of them, unless a bound left some out or a chain comes back to one.
	Children []JobTreeNode `json:"children,omitempty"`
}

// JobTreeResult is a JobTree walk: the root, the nodes it listed, and whether a
// bound stopped it.
type JobTreeResult struct {
	Root JobTreeNode `json:"root"`
	// Nodes counts every node listed, the root included.
	Nodes int `json:"nodes"`
	// Truncated reports that a depth or node bound left a job unlisted.
	Truncated bool `json:"truncated"`
}

// JobTree walks what came of a job, breadth first, reading through db as given, with no
// transaction of its own: the jobs that follow it (Continuations), its children, and the
// same of each of those. It lists at most p.MaxDepth levels below the root and p.MaxNodes
// nodes in all, sets Truncated when either bound leaves a job unlisted, and reports every
// listed node's full child count. Soft-deleted jobs are neither listed nor counted, and a
// job that a chain comes back to is listed once. An unknown root returns ErrJobNotFound.
//
// The walk reads one level at a time, the same statements on every dialect: a grouped
// count of what is under the level's jobs, then the jobs that fit the node budget,
// which takes the level's jobs in order, and what follows a job before its children, so
// that a wide fan-out doesn't hide what follows it. That is at most three statements a
// level, and one more where something follows, each bounded by the budget and served by
// jobs_parent_state or jobs_source, so a fan-out of any width costs what the bounds
// allow and never more.
func JobTree(ctx context.Context, db Executor, rootJobID string, p JobTreeParams) (JobTreeResult, error) {
	ex := withSQLiteTimes(db)
	root, err := findJobView(ctx, ex, rootJobID)
	if errors.Is(err, ErrJobNotFound) {
		return JobTreeResult{}, ErrJobNotFound
	}
	if err != nil {
		return JobTreeResult{}, fmt.Errorf("flywheel: job tree: %w", err)
	}
	maxDepth := boundedOr(p.MaxDepth, DefaultTreeDepth, MaxTreeDepth)
	maxNodes := boundedOr(p.MaxNodes, DefaultTreeNodes, MaxTreeNodes)

	w := treeWalk{nodes: []treeWalkNode{{view: root}}, listed: map[string]bool{root.ID: true}}
	level := []int{0}
	for depth := 0; len(level) > 0; depth++ {
		if level, err = w.descend(ctx, ex, level, depth == maxDepth, maxNodes); err != nil {
			return JobTreeResult{}, fmt.Errorf("flywheel: job tree: %w", err)
		}
	}
	return JobTreeResult{Root: w.build(0, 0), Nodes: len(w.nodes), Truncated: w.truncated}, nil
}

// treeWalk is a JobTree walk in progress: the nodes listed so far, in the order
// listed, each naming the nodes under it by index; the ids listed, so a looping chain
// is listed once; and whether a bound has cut the walk.
type treeWalk struct {
	nodes     []treeWalkNode
	listed    map[string]bool
	truncated bool
}

// treeWalkNode is one listed node: its view, its child count, and the indexes of the nodes
// listed under it, the ones that follow it and its children.
type treeWalkNode struct {
	view                JobView
	count               int64
	followers, children []int
}

// treeLink is one of the two links from a job to those under it, and what a level of the
// walk takes along it.
type treeLink struct {
	// column holds the id of the job above: parent_job_id, or source_job_id when follows.
	column  string
	follows bool
	// counts is how many jobs each job of the level has under it, by its id, and take how
	// many of them the node budget leaves room for.
	counts, take map[string]int64
	// whole are the jobs of the level under which every one is taken, and partial the one,
	// if any, under which only the newest partialTake are.
	whole       []string
	partial     string
	partialTake int64
}

// choose takes n of the jobs under the job id.
func (l *treeLink) choose(id string, n int64) {
	l.take[id] = n
	if n == l.counts[id] {
		l.whole = append(l.whole, id)
	} else {
		l.partial, l.partialTake = id, n
	}
}

// descend counts the jobs under level's nodes and, unless last, lists the ones the node
// budget leaves room for, returning them as the next level.
func (w *treeWalk) descend(ctx context.Context, ex Executor, level []int, last bool, maxNodes int) ([]int, error) {
	ids := make([]string, len(level))
	for i, n := range level {
		ids[i] = w.nodes[n].view.ID
	}
	followers, children, err := countTreeLinks(ctx, ex, ids)
	if err != nil {
		return nil, err
	}
	links := []*treeLink{followers, children}
	budget := int64(maxNodes - len(w.nodes))
	for _, n := range level {
		id := w.nodes[n].view.ID
		w.nodes[n].count = children.counts[id]
		for _, l := range links {
			under, room := l.counts[id], budget
			if last {
				room = 0
			}
			taken := min(under, room)
			if taken < under {
				w.truncated = true
			}
			if taken > 0 {
				budget -= taken
				l.choose(id, taken)
			}
		}
	}
	found := make([]map[string][]JobView, len(links))
	for i, l := range links {
		if found[i], err = readTreeLink(ctx, ex, l); err != nil {
			return nil, err
		}
	}
	var next []int
	for _, n := range level {
		id := w.nodes[n].view.ID
		for i, l := range links {
			under := found[i][id]
			for _, view := range under[:min(int64(len(under)), l.take[id])] {
				if w.listed[view.ID] {
					continue
				}
				w.listed[view.ID] = true
				w.nodes = append(w.nodes, treeWalkNode{view: view})
				listed, above := len(w.nodes)-1, &w.nodes[n]
				if l.follows {
					above.followers = append(above.followers, listed)
				} else {
					above.children = append(above.children, listed)
				}
				next = append(next, listed)
			}
		}
	}
	return next, nil
}

// treeCountsSQL counts the jobs that follow each of some jobs, by their ids (%[1]s), and
// the children of each (%[2]s), soft-deleted ones aside: a range of jobs_source and one of
// jobs_parent_state. The ids are read as text, since a host may give the two columns types
// that no one column of a result can have.
const treeCountsSQL = `SELECT CAST(source_job_id AS text), true, count(*) FROM jobs WHERE source_job_id IN %[1]s ` +
	`AND deleted_at IS NULL GROUP BY source_job_id UNION ALL ` +
	`SELECT CAST(parent_job_id AS text), false, count(*) FROM jobs WHERE parent_job_id IN %[2]s ` +
	`AND deleted_at IS NULL GROUP BY parent_job_id`

// countTreeLinks counts the jobs that follow each job in ids, and its children, in one
// statement, and returns the two links with nothing taken yet.
func countTreeLinks(ctx context.Context, ex Executor, ids []string) (followers, children *treeLink, err error) {
	followers = &treeLink{column: "source_job_id", follows: true, counts: map[string]int64{}, take: map[string]int64{}}
	children = &treeLink{column: "parent_job_id", counts: map[string]int64{}, take: map[string]int64{}}
	var (
		a       sqlArgs
		id      string
		follows bool
		n       int64
	)
	query := fmt.Sprintf(treeCountsSQL, a.bindList(ids), a.bindList(ids))
	if err := scanEach(ctx, ex, []any{&id, &follows, &n}, func() {
		if follows {
			followers.counts[id] = n
		} else {
			children.counts[id] = n
		}
	}, query, a.vals...); err != nil {
		return nil, nil, fmt.Errorf("count the jobs of a level: %w", err)
	}
	return followers, children, nil
}

// The reads of the jobs under some jobs, soft-deleted ones aside: %[1]s is the link's
// column, which is read back beside the view. The first reads them all, of the jobs whose
// ids are %[2]s, and the second the newest under one, to which the caller appends the LIMIT.
const (
	treeLinkSQL = "SELECT " + jobViewSelect + ", %[1]s FROM jobs WHERE %[1]s IN %[2]s AND deleted_at IS NULL " +
		"ORDER BY %[1]s, id DESC"
	treeLinkNewestSQL = "SELECT " + jobViewSelect + ", %[1]s FROM jobs WHERE %[1]s = $1 AND deleted_at IS NULL ORDER BY id DESC "
)

// readTreeLink reads the jobs that l takes, each job's newest first, by the id of the job
// they are under: those taken whole in one statement, and the ones taken in part in another.
func readTreeLink(ctx context.Context, ex Executor, l *treeLink) (map[string][]JobView, error) {
	var (
		out   = make(map[string][]JobView, len(l.take))
		row   jobRow
		above string
	)
	read := func(query string, args []any) error {
		return scanEach(ctx, ex, append(jobViewDest(&row), &above), func() {
			out[above] = append(out[above], jobViewFromRow(row))
		}, query, args...)
	}
	if len(l.whole) > 0 {
		var a sqlArgs
		query := fmt.Sprintf(treeLinkSQL, l.column, a.bindList(l.whole))
		if err := read(query, a.vals); err != nil {
			return nil, fmt.Errorf("read the jobs of a level: %w", err)
		}
	}
	if l.partial != "" {
		a := sqlArgs{vals: []any{l.partial}}
		query := fmt.Sprintf(treeLinkNewestSQL, l.column) + limitSQL(&a, dialectOf(ex), int(l.partialTake))
		if err := read(query, a.vals); err != nil {
			return nil, fmt.Errorf("read the jobs of a level: %w", err)
		}
	}
	return out, nil
}

// build renders the listed node i, at depth, and the nodes listed under it.
func (w *treeWalk) build(i, depth int) JobTreeNode {
	n := JobTreeNode{JobView: w.nodes[i].view, Depth: depth, ChildCount: w.nodes[i].count}
	for _, k := range w.nodes[i].followers {
		n.Continuations = append(n.Continuations, w.build(k, depth+1))
	}
	for _, k := range w.nodes[i].children {
		n.Children = append(n.Children, w.build(k, depth+1))
	}
	return n
}
