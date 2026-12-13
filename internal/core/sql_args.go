package core

import (
	"strconv"
	"strings"
)

// sqlArgs collects a statement's bound values while its text is assembled, and
// hands back the placeholder for each: $1, $2, … in the order they were bound,
// which is the executor's form on every dialect (docs/DATABASE.md). A value
// used twice in one statement is bound once and its placeholder written twice.
type sqlArgs struct {
	vals []any
}

// bind adds v and returns its placeholder.
func (a *sqlArgs) bind(v any) string {
	a.vals = append(a.vals, v)
	return "$" + strconv.Itoa(len(a.vals))
}

// bindList adds each of vs and returns the parenthesized list of their
// placeholders, for IN: one placeholder per element, never an array, so the
// planner sees the list it can match an index against. The list is spelled as
// GORM spelled an expanded slice, ($2,$3), and an empty one is (NULL), which
// matches nothing, so a statement moved off GORM keeps its exact text.
func (a *sqlArgs) bindList(vs []string) string {
	if len(vs) == 0 {
		return "(NULL)"
	}
	holders := make([]string, len(vs))
	for i, v := range vs {
		holders[i] = a.bind(v)
	}
	return "(" + strings.Join(holders, ",") + ")"
}
