//go:build loadtest

package loadtest

import (
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
)

// upperValuer is a driver.Valuer of the test's own, so the rendering is shown
// to go through Value rather than through the value's Go type.
type upperValuer string

func (v upperValuer) Value() (driver.Value, error) { return strings.ToUpper(string(v)), nil }

// failingValuer is a driver.Valuer whose Value fails.
type failingValuer struct{}

func (failingValuer) Value() (driver.Value, error) { return nil, errors.New("no value") }

// TestInlineSQLRendersEachValueAsALiteral covers every kind of value the
// runtime binds, each rendered as the PostgreSQL literal that reads back as the
// value pgx would have sent.
func TestInlineSQLRendersEachValueAsALiteral(t *testing.T) {
	t.Parallel()

	text := "x"
	pacific := time.FixedZone("", -7*3600)
	india := time.FixedZone("", 5*3600+30*60)
	tests := []struct {
		name string
		v    any
		want string
	}{
		{"a string is quoted", "q0", `'q0'`},
		{"a quote inside a string is doubled", "o'brien", `'o''brien'`},
		{"an empty string is an empty literal", "", `''`},
		{"a named string type is quoted too", flywheel.StateAvailable, `'available'`},
		{"nil is NULL", nil, "NULL"},
		{"a nil pointer is NULL", (*string)(nil), "NULL"},
		{"a pointer is the value it points at", &text, `'x'`},
		{"bytes are their text", []byte(`{"n":1,"s":"it's"}`), `'{"n":1,"s":"it''s"}'`},
		{"a named []byte is its text too", json.RawMessage(`{"a":1}`), `'{"a":1}'`},
		{"nil bytes are NULL", []byte(nil), "NULL"},
		{"true", true, "true"},
		{"false", false, "false"},
		{"an int", 8, "8"},
		{"an int64", int64(1) << 40, "1099511627776"},
		{"a negative number is parenthesized, so a minus before it cannot start a comment", -3, "(-3)"},
		{"a uint", uint16(7), "7"},
		{"a float", 1.5, "1.5"},
		{"a float that is not a number", math.NaN(), `'NaN'`},
		{"an infinite float", math.Inf(-1), `'-Infinity'`},
		{
			"a time carries its offset, so the session's zone cannot shift it",
			time.Date(2026, 7, 27, 14, 8, 23, 323_000_000, pacific),
			`'2026-07-27 14:08:23.323-07:00'`,
		},
		{"a UTC time", time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), `'2026-01-01 00:00:00+00:00'`},
		{"a time keeps its microseconds", time.Date(2026, 1, 1, 0, 0, 0, 1_000, time.UTC), `'2026-01-01 00:00:00.000001+00:00'`},
		{"a half-hour offset", time.Date(2026, 1, 1, 9, 30, 0, 0, india), `'2026-01-01 09:30:00+05:30'`},
		{"a Valuer renders its Value", upperValuer("abc"), `'ABC'`},
		{"a valid sql.NullString", sql.NullString{String: "v", Valid: true}, `'v'`},
		{"an invalid sql.NullString is NULL", sql.NullString{}, "NULL"},
		{"a nil pointer to a Valuer is NULL, not a call on nil", (*sql.NullString)(nil), "NULL"},
		{"a sql.NullTime carries its offset", sql.NullTime{Time: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), Valid: true}, `'2026-01-01 00:00:00+00:00'`},
		{"a Valuer that fails is NULL", failingValuer{}, "NULL"},
		{"a string slice is an array literal", []string{"a", "b"}, `'{"a","b"}'`},
		{
			"an array element's quotes and backslashes are escaped",
			[]string{`o'b`, `c"d\e`},
			`'{"o''b","c\"d\\e"}'`,
		},
		{"an int slice", []int64{1, -2}, `'{1,-2}'`},
		{"an empty slice is an empty array", []string{}, `'{}'`},
		{"a nil slice is NULL", []string(nil), "NULL"},
		{"a nil element is NULL", []any{"a", nil}, `'{"a",NULL}'`},
		{"a map is its JSON", map[string]any{"a": 1}, `'{"a":1}'`},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			if got, want := inlineSQL("SELECT $1", []any{tc.v}), "SELECT "+tc.want; got != want {
				t.Errorf("inlineSQL(%#v)\n got: %s\nwant: %s", tc.v, got, want)
			}
		})
	}
}

// TestInlineSQLReadsMultiDigitPlaceholders is the trap a one-digit reader
// falls into: $10 is the tenth value, not the first followed by a zero.
func TestInlineSQLReadsMultiDigitPlaceholders(t *testing.T) {
	t.Parallel()

	args := make([]any, 12)
	for i := range args {
		args[i] = fmt.Sprintf("v%d", i+1)
	}
	got := inlineSQL(`SELECT $1, $10, $2, $12 FROM t WHERE a IN ($11,$1)`, args)
	want := `SELECT 'v1', 'v10', 'v2', 'v12' FROM t WHERE a IN ('v11','v1')`
	if got != want {
		t.Errorf("inlineSQL\n got: %s\nwant: %s", got, want)
	}
}

// TestInlineSQLLeavesDollarsOutsideTheCodeAlone proves a $n is a placeholder
// only where PostgreSQL reads it as one: never inside a string literal, its
// doubled quotes included, a quoted identifier or a comment. A $ that starts no
// number, and a number past the values bound, are left as written.
func TestInlineSQLLeavesDollarsOutsideTheCodeAlone(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name, query, want string
	}{
		{
			"a string literal, with a doubled quote before the dollar",
			`SELECT '$1', 'it''s $2', $1 WHERE y = $2`,
			`SELECT '$1', 'it''s $2', 'a' WHERE y = 'b'`,
		},
		{
			"a quoted identifier",
			`SELECT "col$1" FROM t WHERE x = $1`,
			`SELECT "col$1" FROM t WHERE x = 'a'`,
		},
		{
			"a line comment, which may hold a quote of its own",
			"SELECT $1 -- the job's $2\n, $2",
			"SELECT 'a' -- the job's $2\n, 'b'",
		},
		{
			"a block comment",
			`SELECT /* it's $1 */ $2`,
			`SELECT /* it's $1 */ 'b'`,
		},
		{
			"a dollar-quoted string, tagged or not",
			`SELECT $$it's $1$$, $q$ $2 $q$, $2`,
			`SELECT $$it's $1$$, $q$ $2 $q$, 'b'`,
		},
		{
			"a dollar that starts no number, and a placeholder past the values",
			`SELECT $ || $x, $0, $3, $2`,
			`SELECT $ || $x, $0, $3, 'b'`,
		},
		{
			"a placeholder at the end of the statement",
			`LIMIT $1`,
			`LIMIT 'a'`,
		},
		{
			"a cast after a placeholder",
			`WHERE at <= $2::timestamptz`,
			`WHERE at <= 'b'::timestamptz`,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			if got := inlineSQL(tc.query, []any{"a", "b"}); got != tc.want {
				t.Errorf("inlineSQL(%q)\n got: %s\nwant: %s", tc.query, got, tc.want)
			}
		})
	}
}

// TestInlineSQLRendersTheClaimAsItsHelpersExpect renders a claim statement in
// the shape the PostgreSQL driver writes it, its values in the order it binds
// them, and checks the two edits made to a captured claim still find what they
// look for: the class clause the predicate rewrite respells, spelled as
// orClassPredicate spells it, and the lease token pinLeaseToken pins.
func TestInlineSQLRendersTheClaimAsItsHelpersExpect(t *testing.T) {
	t.Parallel()

	const claim = `
WITH claimed AS (
    SELECT id FROM jobs
    WHERE state IN ('available', 'retryable', 'scheduled')
      AND deleted_at IS NULL
      AND scheduled_at <= $1
      AND queue IN ($2,$3)
      AND (executor_class = $4 OR executor_class = '')
    ORDER BY priority, scheduled_at
    LIMIT $5
    FOR UPDATE SKIP LOCKED
)
UPDATE jobs
SET state = 'running', attempt = attempt + 1, leased_until = $6, lease_token = $7, updated_at = $1
FROM claimed
WHERE jobs.id = claimed.id
RETURNING jobs.id`
	now := time.Date(2026, 7, 27, 14, 8, 23, 323_000_000, time.UTC)
	sql := inlineSQL(claim, []any{now, "q0", "q1", "o'brien", 8, now.Add(time.Minute), "MINTED-BY-THE-DRIVER"})

	for _, want := range []string{
		"scheduled_at <= '2026-07-27 14:08:23.323+00:00'",
		"queue IN ('q0','q1')",
		orClassPredicate("o'brien"),
		"LIMIT 8",
		"leased_until = '2026-07-27 14:09:23.323+00:00'",
		"lease_token = 'MINTED-BY-THE-DRIVER'",
		"updated_at = '2026-07-27 14:08:23.323+00:00'",
	} {
		if !strings.Contains(sql, want) {
			t.Errorf("the rendered claim must contain %q:\n%s", want, sql)
		}
	}
	if strings.Contains(sql, "$") {
		t.Errorf("a placeholder survived the rendering:\n%s", sql)
	}
	if _, err := rewriteClassPredicate(sql, "o'brien"); err != nil {
		t.Errorf("the predicate rewrite must find the rendered class clause: %v", err)
	}
	pinned := pinLeaseToken(sql)
	if !strings.Contains(pinned, "lease_token = '"+pinnedLeaseToken+"'") || strings.Contains(pinned, "MINTED") {
		t.Errorf("pinLeaseToken must replace the rendered token:\n%s", pinned)
	}
}
