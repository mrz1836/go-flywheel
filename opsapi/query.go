package opsapi

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
)

// call is one request to one route: what serve reads its parameters through.
// Each reader records the first parameter that fails, and returns its type's
// zero value, so serve reads every parameter unconditionally and the handler
// answers the first failure before any read runs.
type call struct {
	h      *handler
	route  *route
	r      *http.Request
	values url.Values
	// err is the first failure: a *flywheel.ValidationError naming a parameter
	// the client got wrong, or another error for a fault of the server's.
	err error
	// reads records each parameter serve read, and how.
	reads map[string]paramKind
}

// newCall returns the call of r to rt on h.
func newCall(h *handler, rt *route, r *http.Request) *call {
	c := &call{h: h, route: rt, r: r, reads: map[string]paramKind{}}
	values, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		c.fail(&flywheel.ValidationError{Field: "query", Message: "does not parse: " + err.Error()})
	}
	c.values = values
	return c
}

// parse refuses a parameter the route does not read, then reads the route's
// parameters and returns its read.
func (c *call) parse() readFunc {
	c.refuseUnknown()
	return c.route.serve(c)
}

// refuseUnknown refuses each parameter the route does not read, the first by
// name first. A write reads none: its input is its body.
func (c *call) refuseUnknown() {
	names := make([]string, 0, len(c.values))
	for name := range c.values {
		names = append(names, name)
	}
	slices.Sort(names)
	for _, name := range names {
		switch {
		case c.route.isWrite():
			c.fail(invalid(name, "is a query parameter, and a write reads only its JSON body"))
		case !slices.ContainsFunc(c.route.params, func(p param) bool { return p.name == name }):
			c.fail(invalid(name, "is not a parameter of "+c.route.path))
		}
	}
}

// fail records err, unless an earlier failure is recorded.
func (c *call) fail(err error) {
	if c.err == nil {
		c.err = err
	}
}

// invalid is a parameter the client got wrong.
func invalid(name, message string) error {
	return &flywheel.ValidationError{Field: name, Message: message}
}

// record notes that serve read name as kind. A parameter the route does not
// declare that way is the route's bug, a fault of the server's.
func (c *call) record(name string, kind paramKind) {
	c.reads[name] = kind
	if !slices.ContainsFunc(c.route.params, func(p param) bool { return p.name == name && p.kind == kind }) {
		c.fail(fmt.Errorf("opsapi: %s reads parameter %q, which it does not declare that way", c.route.path, name))
	}
}

// single returns name's one value, and whether it was given.
func (c *call) single(name string, kind paramKind) (string, bool) {
	c.record(name, kind)
	values := c.values[name]
	switch len(values) {
	case 0:
		return "", false
	case 1:
		return values[0], true
	}
	c.fail(invalid(name, "is given more than once, and takes one value"))
	return "", false
}

// path returns the path wildcard name.
func (c *call) path(name string) string { return c.r.PathValue(name) }

// text returns name's value as given.
func (c *call) text(name string) string {
	v, _ := c.single(name, kindString)
	return v
}

// texts returns name's values as given, in order: nil when it is absent.
func (c *call) texts(name string) []string {
	c.record(name, kindStrings)
	return c.values[name]
}

// textsAs returns name's values as T.
func textsAs[T ~string](c *call, name string) []T {
	values := c.texts(name)
	if values == nil {
		return nil
	}
	out := make([]T, len(values))
	for i, v := range values {
		out[i] = T(v)
	}
	return out
}

// limitKeys returns name's values as limits, each written as flywheel.LimitKey.String writes it: nil
// when it is absent. One that ends with its = is refused, as a key that somebody forgot to fill in.
func (c *call) limitKeys(name string) []flywheel.LimitKey {
	c.record(name, kindLimitKeys)
	values := c.values[name]
	if values == nil {
		return nil
	}
	out := make([]flywheel.LimitKey, len(values))
	for i, v := range values {
		limit, key, keyed := strings.Cut(v, "=")
		if limit == "" || keyed && key == "" {
			c.fail(invalid(name, fmt.Sprintf("%q is not a limit: write <name>=<key>, or <name> alone for the jobs without a key; limit_names has those of every key", v)))
		}
		out[i] = flywheel.LimitKey{Name: limit, Key: key}
	}
	return out
}

// integer returns name as an int, zero when it is absent.
func (c *call) integer(name string) int {
	v, ok := c.single(name, kindInt)
	if !ok {
		return 0
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		c.fail(invalid(name, fmt.Sprintf("%q is not an integer", v)))
	}
	return n
}

// integer64 returns name as an int64, zero when it is absent.
func (c *call) integer64(name string) int64 {
	v, ok := c.single(name, kindInt64)
	if !ok {
		return 0
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		c.fail(invalid(name, fmt.Sprintf("%q is not an integer", v)))
	}
	return n
}

// integerPtr returns name as an int, nil when it is absent.
func (c *call) integerPtr(name string) *int {
	v, ok := c.single(name, kindIntPtr)
	if !ok {
		return nil
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		c.fail(invalid(name, fmt.Sprintf("%q is not an integer", v)))
		return nil
	}
	return &n
}

// boolean returns name as strconv.ParseBool reads it, false when it is absent.
func (c *call) boolean(name string) bool {
	v, ok := c.single(name, kindBool)
	if !ok {
		return false
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		c.fail(invalid(name, fmt.Sprintf("%q is not true or false", v)))
	}
	return b
}

// instant returns name as an RFC 3339 time, zero when it is absent.
//
// A query string reads an unencoded '+' as a space, and RFC 3339 never holds
// one, so a space is read back as the '+' of a positive offset: a client that
// pastes a time from a response into a URL without encoding it still gets it.
func (c *call) instant(name string) time.Time {
	v, ok := c.single(name, kindTime)
	if !ok {
		return time.Time{}
	}
	t, err := time.Parse(time.RFC3339Nano, strings.ReplaceAll(v, " ", "+"))
	if err != nil {
		c.fail(invalid(name, fmt.Sprintf("%q is not an RFC 3339 time", v)))
	}
	return t
}

// duration returns name as a Go duration, zero when it is absent.
func (c *call) duration(name string) time.Duration {
	v, ok := c.single(name, kindDuration)
	if !ok {
		return 0
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		c.fail(invalid(name, fmt.Sprintf("%q is not a duration such as 90s or 1h30m", v)))
	}
	return d
}

// location returns name as an IANA time zone, nil when it is absent.
func (c *call) location(name string) *time.Location {
	v, ok := c.single(name, kindLocation)
	if !ok {
		return nil
	}
	loc, err := time.LoadLocation(v)
	if err != nil {
		c.fail(invalid(name, fmt.Sprintf("%q is not an IANA time zone name", v)))
		return nil
	}
	return loc
}

// level returns name as a slog level, nil when it is absent.
func (c *call) level(name string) *slog.Level {
	v, ok := c.single(name, kindLevel)
	if !ok {
		return nil
	}
	var l slog.Level
	if err := l.UnmarshalText([]byte(v)); err != nil {
		c.fail(invalid(name, fmt.Sprintf("%q is not a log level such as INFO or WARN", v)))
		return nil
	}
	return &l
}

// jsonValue returns name as a JSON value, nil when it is absent.
func (c *call) jsonValue(name string) json.RawMessage {
	v, ok := c.single(name, kindJSON)
	if !ok {
		return nil
	}
	if !json.Valid([]byte(v)) {
		c.fail(invalid(name, "is not JSON"))
		return nil
	}
	return json.RawMessage(v)
}

// finishedCursor returns name as a finished-jobs cursor, <RFC 3339
// finalized_at>,<id>: the previous page's last job. Nil when it is absent.
func (c *call) finishedCursor(name string) *flywheel.FinishedCursor {
	v, ok := c.single(name, kindFinishedCursor)
	if !ok {
		return nil
	}
	at, id, found := strings.Cut(v, ",")
	t, err := time.Parse(time.RFC3339Nano, strings.ReplaceAll(at, " ", "+"))
	if !found || id == "" || err != nil {
		c.fail(invalid(name, "is not <finalized_at>,<id>: the previous page's last job, its RFC 3339 finalized_at, a comma, and its id"))
		return nil
	}
	return &flywheel.FinishedCursor{FinalizedAt: t, ID: id}
}
