package opsapi

import (
	"context"

	flywheel "github.com/mrz1836/go-flywheel"
)

// paramKind is how a query parameter's value is written.
type paramKind int

const (
	kindString         paramKind = iota + 1 // as given
	kindStrings                             // the parameter repeated, one value each
	kindInt                                 // a decimal integer
	kindInt64                               // a decimal integer, 64 bits
	kindIntPtr                              // a decimal integer, set only when present
	kindBool                                // strconv.ParseBool
	kindTime                                // RFC 3339
	kindDuration                            // a Go duration
	kindLocation                            // an IANA time zone name
	kindLevel                               // a slog level
	kindJSON                                // a JSON value
	kindFinishedCursor                      // <RFC 3339 finalized_at>,<id>
)

// param is one query parameter a route reads.
type param struct {
	// name is the parameter's name: its params field's, in snake_case.
	name string
	// kind is how its value is written.
	kind paramKind
	// required marks a parameter whose zero value the read refuses. The read
	// does the refusing; the document says so.
	required bool
	// doc describes a parameter no params field documents.
	doc string
}

// readFunc runs a route's read on db.
type readFunc func(ctx context.Context, db flywheel.Executor) (any, error)

// route is one operation of the API.
type route struct {
	// path is the route's pattern below the base path.
	path string
	// action is what Authorize is asked to allow.
	action Action
	// op is the document's operationId.
	op string
	// fn is the read function whose godoc describes the route.
	fn string
	// summary is the document's one-line summary.
	summary string
	// in holds a value of each params struct whose fields the parameters fill,
	// so the document describes each parameter with its field's godoc.
	in []any
	// params are the query parameters the route reads.
	params []param
	// result is a value of the response's type.
	result any
	// notFound and badRequest are the codes the route answers with 404, and
	// with 400 beyond invalid_request.
	notFound   []string
	badRequest []string
	// pool marks a read that runs on the pool, outside the PostgreSQL timeout
	// transaction (see handler.run).
	pool bool
	// local marks a route that reads no database.
	local bool
	// serve reads the request's parameters through c and returns the read.
	serve func(c *call) readFunc
}

// routes returns the API's routes.
func routes() []route { return nil }
