//go:build loadtest

package loadtest

import (
	"database/sql/driver"
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"strconv"
	"strings"
	"time"
)

// pgTimestamptzLayout renders a time as a PostgreSQL timestamptz literal with
// its offset, so the literal names the instant that was bound whatever zone the
// session explaining it runs in.
const pgTimestamptzLayout = "2006-01-02 15:04:05.999999-07:00"

// maxValuerDepth bounds how many driver.Valuer results inlineSQL follows: a
// Value that returned another Valuer forever would otherwise never end.
const maxValuerDepth = 8

// inlineSQL returns query with each $n placeholder replaced by args[n-1]
// written as a PostgreSQL literal, so a statement recorded as the runtime sent
// it (statementLog) can be explained, or run again, as it ran.
//
// A placeholder is a $ and the digits after it, read whole, so $10 is the
// tenth value; only where PostgreSQL reads one: not inside a string literal,
// its doubled quotes included, a quoted identifier, a dollar-quoted string, a
// comment, or an identifier. $0, and a number past the values given, are left
// as written.
//
// A value renders as the literal that reads back as what pgx would have sent
// for it (sqlLiteral).
func inlineSQL(query string, args []any) string {
	var b strings.Builder
	b.Grow(len(query) + 16*len(args))
	for i := 0; i < len(query); {
		end := i + 1
		switch c := query[i]; {
		case c == '\'' || c == '"':
			end = quotedEnd(query, i)
		case c == '-' && strings.HasPrefix(query[i:], "--"):
			end = lineCommentEnd(query, i)
		case c == '/' && strings.HasPrefix(query[i:], "/*"):
			end = blockCommentEnd(query, i)
		case c == '$' && (i == 0 || !isIdentByte(query[i-1])):
			if n, digitsEnd := placeholderAt(query, i); digitsEnd > i {
				if n >= 1 && n <= len(args) {
					b.WriteString(sqlLiteral(args[n-1]))
				} else {
					b.WriteString(query[i:digitsEnd])
				}
				i = digitsEnd
				continue
			}
			end = dollarQuotedEnd(query, i)
		}
		b.WriteString(query[i:end])
		i = end
	}
	return b.String()
}

// quotedEnd returns the index just past the string literal or quoted
// identifier opening at query[start]: past its closing quote, a doubled quote
// being one quote inside it, or the end of query when it is never closed.
func quotedEnd(query string, start int) int {
	quote := query[start]
	for i := start + 1; i < len(query); i++ {
		if query[i] != quote {
			continue
		}
		if i+1 < len(query) && query[i+1] == quote {
			i++
			continue
		}
		return i + 1
	}
	return len(query)
}

// lineCommentEnd returns the index of the newline ending the -- comment that
// opens at query[start], or the end of query.
func lineCommentEnd(query string, start int) int {
	if i := strings.IndexByte(query[start:], '\n'); i >= 0 {
		return start + i
	}
	return len(query)
}

// blockCommentEnd returns the index just past the */ closing the comment that
// opens at query[start], or the end of query.
func blockCommentEnd(query string, start int) int {
	if i := strings.Index(query[start+2:], "*/"); i >= 0 {
		return start + 2 + i + 2
	}
	return len(query)
}

// placeholderAt reads the $n placeholder at query[start], a $: its number, and
// the index just past its digits, which is start when no digit follows.
func placeholderAt(query string, start int) (n, end int) {
	end = start + 1
	for end < len(query) && query[end] >= '0' && query[end] <= '9' {
		end++
	}
	if end == start+1 {
		return 0, start
	}
	n, err := strconv.Atoi(query[start+1 : end])
	if err != nil {
		return 0, end
	}
	return n, end
}

// dollarQuotedEnd returns the index just past the dollar-quoted string that
// opens at query[start] ($$...$$ or $tag$...$tag$), or start+1 when the $ at
// start opens none, so it is copied as it is.
func dollarQuotedEnd(query string, start int) int {
	i := start + 1
	for i < len(query) && query[i] != '$' && isIdentByte(query[i]) && (i > start+1 || query[i] < '0' || query[i] > '9') {
		i++
	}
	if i >= len(query) || query[i] != '$' {
		return start + 1
	}
	tag := query[start : i+1]
	if j := strings.Index(query[i+1:], tag); j >= 0 {
		return i + 1 + j + len(tag)
	}
	return len(query)
}

// isIdentByte reports whether c can continue an unquoted identifier.
func isIdentByte(c byte) bool {
	return c == '_' || c == '$' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c >= 0x80
}

// sqlLiteral writes v as the PostgreSQL literal that reads back as what pgx
// sends for it:
//
//   - nil, a nil pointer, a nil slice or map, and a driver.Valuer whose Value
//     is nil or fails (pgx would have refused the statement) are NULL;
//   - a driver.Valuer (pgx's own types among them) is its Value, and a pointer
//     is what it points at;
//   - a string, of any string type, is quoted, with its quotes doubled, and a
//     []byte is its text;
//   - a time.Time is a timestamptz literal carrying its offset;
//   - a number is its Go formatting, parenthesized when negative so that a minus
//     written before its placeholder cannot make a comment of the two; a float
//     that is not finite is quoted, as PostgreSQL spells it;
//   - a bool is true or false;
//   - a slice is an array literal, '{"a","b"}';
//   - a map or a struct is its JSON text, quoted.
func sqlLiteral(v any) string { return literal(v, false) }

// literal writes v as a literal, or, inArray, as an element of an array
// literal, which sqlLiteral then quotes whole.
func literal(v any, inArray bool) string {
	text := func(s string) string {
		if inArray {
			return `"` + strings.NewReplacer(`\`, `\\`, `"`, `\"`).Replace(s) + `"`
		}
		return pgLiteral(s)
	}
	number := func(s string, negative bool) string {
		if negative && !inArray {
			return "(" + s + ")"
		}
		return s
	}

	v = driverValue(v)
	switch x := v.(type) {
	case nil:
		return "NULL"
	case []byte:
		if x == nil {
			return "NULL"
		}
		return text(string(x))
	case time.Time:
		return text(x.Format(pgTimestamptzLayout))
	}

	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.String:
		return text(rv.String())
	case reflect.Bool:
		return strconv.FormatBool(rv.Bool())
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return number(strconv.FormatInt(rv.Int(), 10), rv.Int() < 0)
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		return strconv.FormatUint(rv.Uint(), 10)
	case reflect.Float32, reflect.Float64:
		f := rv.Float()
		switch {
		case math.IsNaN(f):
			return text("NaN")
		case math.IsInf(f, 1):
			return text("Infinity")
		case math.IsInf(f, -1):
			return text("-Infinity")
		}
		return number(strconv.FormatFloat(f, 'g', -1, rv.Type().Bits()), f < 0)
	case reflect.Slice, reflect.Array:
		if rv.Kind() == reflect.Slice && rv.IsNil() {
			return "NULL"
		}
		if rv.Kind() == reflect.Slice && rv.Type().Elem().Kind() == reflect.Uint8 {
			return text(string(rv.Bytes())) // a named []byte, such as json.RawMessage
		}
		elems := make([]string, rv.Len())
		for i := range elems {
			elems[i] = literal(rv.Index(i).Interface(), true)
		}
		array := "{" + strings.Join(elems, ",") + "}"
		if inArray {
			return array
		}
		return pgLiteral(array)
	case reflect.Map, reflect.Struct:
		if rv.Kind() == reflect.Map && rv.IsNil() {
			return "NULL"
		}
		data, err := json.Marshal(v)
		if err != nil {
			return "NULL"
		}
		return text(string(data))
	}
	return text(fmt.Sprint(v))
}

// driverValue resolves v to the value a driver sends for it: nil for nil or a
// nil pointer, a driver.Valuer's Value (nil when it fails), and what a pointer
// points at.
func driverValue(v any) any {
	for range maxValuerDepth {
		if v == nil {
			return nil
		}
		rv := reflect.ValueOf(v)
		if rv.Kind() == reflect.Pointer && rv.IsNil() {
			return nil
		}
		if valuer, ok := v.(driver.Valuer); ok {
			dv, err := valuer.Value()
			if err != nil {
				return nil
			}
			v = dv
			continue
		}
		if rv.Kind() != reflect.Pointer {
			return v
		}
		v = rv.Elem().Interface()
	}
	return v
}
