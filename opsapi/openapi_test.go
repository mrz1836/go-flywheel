package opsapi

import (
	"bytes"
	"encoding/json"
	"go/ast"
	"go/parser"
	"go/token"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The OpenAPI document is generated, never written by hand: from the route
// table, from reflection over the types each route returns, and from the godoc
// of internal/core, where those types and the read functions live, and of this
// package's actions. TestOpenAPIDocumentIsCurrent regenerates it and holds the
// committed openapi.json to the result.

// updateGoldenEnv regenerates openapi.json in place when set.
const updateGoldenEnv = "FLYWHEEL_UPDATE_GOLDEN"

// documentFile is the committed document, beside this file.
const documentFile = "openapi.json"

// regenerate is the command that rewrites the document.
const regenerate = "FLYWHEEL_UPDATE_GOLDEN=1 go test -run TestOpenAPIDocumentIsCurrent ./opsapi/"

// closedEnums are the string types whose values are a closed set: the runtime
// refuses any other. Their constants become the schema's enum.
func closedEnums() []string {
	return []string{
		"ActorType", "AnomalySignal", "AuditAction", "AuditOrder", "AuditTarget", "EndCondition", "EndReason", "ErrorClass",
		"HoldReason", "JobSort", "JobState", "LimitSource", "RunOutcome", "SeriesInterval", "StatsGroupBy",
	}
}

// infoDescription is the document's description: the conventions every
// operation shares.
const infoDescription = `go-flywheel's reads and controls, served as JSON to operators by the handler a host mounts (package opsapi). There is no web UI: this document is how one is built or generated.

The host authenticates every request. Each operation names, in x-flywheel-action, the action the host's Authorize callback is asked to allow; every read's action ends in ".read", and no write's does.

Times are RFC 3339, and durations in a response are integer nanoseconds, or milliseconds in a field whose name ends in _ms. A list parameter is repeated, one value each. A parameter an operation does not list, and one given twice that takes one value, are refused. A missing parameter means what the read function's zero value means.

A list holds at most 200 rows: a larger limit is clamped, not refused. A paged read returns an opaque cursor; pass it back unchanged.

The writes are off until the server turns them on; until then each answers 403 not_enabled. A write takes a JSON body, with Content-Type: application/json, and no query parameters; an empty body reads as {}. A body field the operation does not list, and a value of the wrong type, are refused. Durations in a body are strings, such as "90s" or "1h30m". A write that changes state records the actor and a reason in the control history (GET /v1/audit), and needs the reason, in the body or from the server's Authorize, unless the server makes it optional; a preview changes nothing and needs none. A write runs to its end even when its client disconnects.

Every error is {"error":{"code":"…","message":"…","field":"…"}}. The code is stable, and is what a client branches on; field names the input a 400 refused, when there is one. A write that fails after making progress adds "result" beside "error": a bulk run's result says where to resume.`

// errorMeanings says what each code means, for the responses' descriptions.
func errorMeanings() map[string]string {
	return map[string]string{
		codeInvalidRequest:   "a parameter or a body field is unknown, repeated, or does not parse, or the call refused a value; field names it when one input is at fault",
		codeStatsNotRolledUp: "the window needs more raw history than the read aggregates; narrow it, or turn the rollup on",
		codeUnsupported:      "the database's dialect cannot serve a filter the request uses",
		codeUnauthenticated:  "Authorize found no valid credentials",
		codeForbidden:        "Authorize refused the request",
		codeJobNotFound:      "no job has this id",
		codePeriodicNotFound: "no schedule has this slug",
		codeNoLeader:         "no scheduler has led with election on",
		codeNotConfigured:    "the server has no retention policy configured",
		codeRouteNotFound:    "no route serves the path",
		codeMethodNotAllowed: "the route does not take the method",
		codeInternal:         "the read failed on the server; the host's error report has why",
		codeTimeout:          "the call did not finish within the server's timeout",
		codeNotEnabled:       "the server has not turned this write on",
		codeBodyTooLarge:     "the body is over 8 MiB",
		codeUnsupportedMedia: "a write's body must be sent as Content-Type: application/json",
		codeJobRunning:       "the job is running, and this control leaves a running job alone",
		codeJobTerminal:      "the job has already finished, and this control needs one that hasn't (a retry needs force)",
		codeJobNotTerminal:   "the job has not finished, and only a finished job is deleted or purged",
		codeJobStillNeeded:   "its group or what follows it still needs the job: a job of its group or an item of its batch is still live, or what follows it or its parent has not finished; let them finish or cancel them, then try again",
		codeAlreadyEnqueued:  "another live job holds the unique key; the message names it when it is known",
		codeBulkTooLarge:     "the selection matches more jobs than max_jobs; result says how many matched",
		codeBulkUnbounded:    "the bulk action names neither a filter nor ids",
		codeReplayUnbounded:  "the replay names neither kinds nor failed_since",
		codeNodeNotFound:     "no running node has this id",
		codeAuditHookFailed:  "the server's audit hook failed, so the write rolled back; the host's error report has why",
	}
}

// familyDescriptions describe each family of actions, the operations' tags.
func familyDescriptions() map[string]string {
	return map[string]string{
		"jobs":         "Jobs: the filtered list, counts, one job, its children, the tree of what came of it, and its progress; and the controls on one job.",
		"deleted_jobs": "The deleted jobs, listed and counted, until they are restored or removed for good.",
		"runs":         "Attempts and the activity views: a job's runs, what is running, what just finished or failed, the slowest runs, and the finish feed.",
		"logs":         "The lines a run's worker logged.",
		"queues":       "The queues, a queue's depth history, and the queue controls: pause, resume, and the concurrency cap.",
		"stats":        "Stats, series, anomalies, error groups and baselines.",
		"periodics":    "The schedules, their fires and next fires, and the schedule controls: pause, resume, trigger, and skipping missed fires.",
		"kinds":        "The published kind catalog.",
		"limits":       "The limits: their rules, the keys in use, and the overrides of a rule.",
		"nodes":        "The nodes, their starts, the scheduler's leader, and draining a node.",
		"retention":    "What retention would delete now.",
		"audit":        "The control history: who changed what, and why.",
		"openapi":      "This document.",
		"children":     "The controls on a parent's children: pause, resume, cancel and replay.",
		"replay":       "Replays of finished jobs, by kind or failure window, and their previews.",
		"bulk":         "The bulk actions on the jobs a filter or a list of ids selects, and their previews.",
	}
}

// requestTwins are, for each request type, the core option structs whose field
// of the same name describes a field the type does not document itself.
func requestTwins() map[string][]any {
	return map[string][]any{
		"retryOptions":  {flywheel.RetryOpts{}},
		"scopeRequest":  {flywheel.ScopeOpts{}},
		"replayRequest": {flywheel.ReplayOpts{}},
		"bulkFilter":    {flywheel.JobQuery{}},
		"bulkRequest":   {flywheel.BulkSpec{}},
		"limitRequest":  {flywheel.LimitRule{}},
	}
}

// TestOpenAPIDocumentIsCurrent regenerates the document and holds the committed
// openapi.json to it: a route, a parameter, a response type's field, its JSON
// tag, or its godoc that changed without the document fails here.
func TestOpenAPIDocumentIsCurrent(t *testing.T) {
	t.Parallel()
	got := buildDocument(t)
	if os.Getenv(updateGoldenEnv) != "" {
		require.NoError(t, os.WriteFile(documentFile, got, 0o600))
		return
	}
	want, err := os.ReadFile(documentFile)
	require.NoError(t, err, "opsapi/openapi.json is missing; generate it with\n\t%s", regenerate)
	if !bytes.Equal(want, got) {
		t.Fatalf("opsapi/openapi.json is out of date with the routes, or with the types and godoc they serve; "+
			"regenerate it with\n\t%s\nand commit the diff", regenerate)
	}
}

// TestOpenAPIMatchesRoutes proves the document and the handler agree: every
// operation it lists is a route the handler serves, under that pattern and
// method; every read reads exactly the parameters it declares, each the way it
// declares it; every write names its action, its body and its success; every
// reference resolves and every schema is used; and the error codes are the
// API's.
func TestOpenAPIMatchesRoutes(t *testing.T) {
	t.Parallel()
	var doc map[string]any
	require.NoError(t, json.Unmarshal(buildDocument(t), &doc))

	var pattern string
	db := flywheeltest.NewDB(t)
	served, err := New(Config{
		DB: db, Writes: true, AllowRunningRetry: true, Client: flywheel.NewClient(db),
		Authorize: func(r *http.Request, _ Action, _ Target) (flywheel.Actor, error) {
			pattern = r.Method + " " + r.Pattern
			return flywheel.Actor{}, ErrUnauthenticated
		},
	})
	require.NoError(t, err)
	all := append(routes(), writeRoutes()...)
	unique := map[string]bool{}
	for _, rt := range all {
		unique[rt.path] = true
	}
	paths, _ := doc["paths"].(map[string]any)
	require.Len(t, paths, len(unique), "a path per route path")
	wildcard := regexp.MustCompile(`\{[a-z_]+\}`)
	operations := 0
	for path, item := range paths {
		for method := range item.(map[string]any) {
			operations++
			pattern = ""
			m := strings.ToUpper(method)
			rec := sendWith(t, served, t.Context(), m, wildcard.ReplaceAllString(path, "x"), `{}`, http.Header{"Content-Type": {"application/json"}})
			assert.Equal(t, http.StatusUnauthorized, rec.Code, "%s %s", m, path)
			assert.Equal(t, m+" "+path, pattern, "the handler serves %s %s", m, path)
		}
	}
	require.Equal(t, len(all), operations, "an operation per route")

	for _, rt := range all {
		method := http.MethodGet
		if rt.isWrite() {
			method = rt.method
		}
		item, _ := paths[rt.path].(map[string]any)
		op, ok := item[strings.ToLower(method)].(map[string]any)
		require.True(t, ok, "%s %s is in the document", method, rt.path)
		assert.Equal(t, string(rt.action), op["x-flywheel-action"], "%s %s", method, rt.path)
		responses, _ := op["responses"].(map[string]any)
		if !rt.isWrite() {
			assert.Contains(t, responses, "200", rt.path)
			continue
		}
		assert.Contains(t, responses, strconv.Itoa(rt.status), "%s %s answers its success", method, rt.path)
		for _, status := range []string{"400", "401", "403", "413", "415", "500", "504"} {
			assert.Contains(t, responses, status, "%s %s", method, rt.path)
		}
		_, conflicts := responses["409"]
		assert.Equal(t, len(rt.conflict) > 0, conflicts, "%s %s lists a 409 exactly when it has conflicts", method, rt.path)
		body, _ := op["requestBody"].(map[string]any)
		content, _ := body["content"].(map[string]any)
		media, _ := content["application/json"].(map[string]any)
		schema, _ := media["schema"].(map[string]any)
		assert.Equal(t, "#/components/schemas/"+componentName(reflect.TypeOf(rt.body)), schema["$ref"], "%s %s takes its body", method, rt.path)
	}

	h, ok := served.(*handler)
	require.True(t, ok, "New returns the API's handler")
	for _, rt := range routes() {
		c := newCall(h, &rt, httptest.NewRequest(http.MethodGet, rt.path, nil))
		rt.serve(c)
		declared := map[string]paramKind{}
		for _, p := range rt.params {
			declared[p.name] = p.kind
		}
		assert.Equal(t, declared, c.reads, "%s reads exactly the parameters it declares, as declared", rt.path)
	}

	refs := map[string]bool{}
	collectRefs(doc, refs)
	components, _ := doc["components"].(map[string]any)
	defined := map[string]bool{}
	for kind, group := range components {
		members, _ := group.(map[string]any)
		for name := range members {
			defined["#/components/"+kind+"/"+name] = true
		}
	}
	for ref := range refs {
		assert.True(t, defined[ref], "%s resolves", ref)
	}
	for def := range defined {
		assert.True(t, refs[def], "%s is used", def)
	}

	ids := map[string]bool{}
	for path, item := range paths {
		for _, op := range item.(map[string]any) {
			id, _ := op.(map[string]any)["operationId"].(string)
			assert.False(t, ids[id], "%s: operationId %q is unique", path, id)
			ids[id] = true
		}
	}

	assert.ElementsMatch(t, []string{
		"invalid_request", "stats_not_rolled_up", "unsupported_dialect", "unauthenticated", "forbidden",
		"job_not_found", "periodic_not_found", "no_leader", "not_configured", "route_not_found",
		"method_not_allowed", "internal", "timeout",
		"not_enabled", "body_too_large", "unsupported_media_type", "job_running", "job_terminal", "job_not_terminal", "job_still_needed",
		"already_enqueued", "bulk_too_large", "bulk_unbounded", "replay_unbounded", "node_not_found", "audit_hook_failed",
	}, errorCodes())
}

// collectRefs gathers every $ref under v.
func collectRefs(v any, refs map[string]bool) {
	switch v := v.(type) {
	case map[string]any:
		for k, child := range v {
			if ref, ok := child.(string); ok && k == "$ref" {
				refs[ref] = true
				continue
			}
			collectRefs(child, refs)
		}
	case []any:
		for _, child := range v {
			collectRefs(child, refs)
		}
	}
}

// buildDocument generates the document.
func buildDocument(t testing.TB) []byte {
	t.Helper()
	core := parseDocs(t, filepath.Join("..", "internal", "core"))
	own := parseDocs(t, ".")
	g := &docGen{t: t, docs: core, own: own, schemas: map[string]any{}}

	all := append(routes(), writeRoutes()...)
	paths := map[string]any{}
	for _, rt := range all {
		item, _ := paths[rt.path].(map[string]any)
		if item == nil {
			item = map[string]any{}
			paths[rt.path] = item
		}
		method := "get"
		if rt.isWrite() {
			method = strings.ToLower(rt.method)
		}
		item[method] = g.operation(&rt)
	}
	var tags []any
	seen := map[string]bool{}
	families := familyDescriptions()
	for _, rt := range all {
		constant := actionConst(rt.action)
		require.NotEmpty(t, own.constDoc(constant), "%s documents %s", constant, rt.action)
		name := family(rt.action)
		if seen[name] {
			continue
		}
		seen[name] = true
		require.NotEmpty(t, families[name], "the %s family is described", name)
		tags = append(tags, map[string]any{"name": name, "description": families[name]})
	}
	doc := map[string]any{
		"openapi": "3.1.0",
		"info": map[string]any{
			"title":       "go-flywheel operator API",
			"version":     "1",
			"description": infoDescription,
			"license":     map[string]any{"name": "MIT", "identifier": "MIT"},
		},
		"servers": []any{map[string]any{"url": "/"}},
		"tags":    tags,
		"paths":   paths,
		"components": map[string]any{
			"schemas":   g.withErrorSchema(),
			"responses": g.sharedResponses(),
		},
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "    ") // the indent magex format:fix gives JSON, so it leaves the file alone
	require.NoError(t, enc.Encode(doc))
	return buf.Bytes()
}

// family is an action's family, the operation's tag: "jobs" for "jobs.read".
func family(a Action) string {
	name, _, _ := strings.Cut(string(a), ".")
	return name
}

// actionConst is the name of a's constant: ActionJobsRead for "jobs.read",
// ActionJobsRetryRunning for "jobs.retry_running".
func actionConst(a Action) string {
	var b strings.Builder
	b.WriteString("Action")
	for _, part := range strings.FieldsFunc(string(a), func(r rune) bool { return r == '.' || r == '_' }) {
		if part == "openapi" {
			b.WriteString("OpenAPI")
			continue
		}
		b.WriteString(strings.ToUpper(part[:1]) + part[1:])
	}
	return b.String()
}

// goDocs is the godoc of one package's source.
type goDocs struct {
	funcs  map[string]string
	types  map[string]string
	consts map[string]string
	fields map[string]map[string]string
	values map[string][]string
}

// parseDocs reads the godoc of the package in dir, its tests left out.
func parseDocs(t testing.TB, dir string) goDocs {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(dir, "*.go"))
	require.NoError(t, err)
	d := goDocs{
		funcs: map[string]string{}, types: map[string]string{}, consts: map[string]string{},
		fields: map[string]map[string]string{}, values: map[string][]string{},
	}
	fset := token.NewFileSet()
	for _, file := range files {
		if strings.HasSuffix(file, "_test.go") {
			continue
		}
		f, parseErr := parser.ParseFile(fset, file, nil, parser.ParseComments)
		require.NoError(t, parseErr)
		for _, decl := range f.Decls {
			switch decl := decl.(type) {
			case *ast.FuncDecl:
				if decl.Recv == nil {
					d.funcs[decl.Name.Name] = docText(decl.Doc)
				}
			case *ast.GenDecl:
				d.genDecl(fset, decl)
			}
		}
	}
	return d
}

// genDecl records a type or const declaration's godoc.
func (d goDocs) genDecl(fset *token.FileSet, decl *ast.GenDecl) {
	for _, spec := range decl.Specs {
		switch spec := spec.(type) {
		case *ast.TypeSpec:
			doc := spec.Doc
			if doc == nil && len(decl.Specs) == 1 {
				doc = decl.Doc
			}
			d.types[spec.Name.Name] = docText(doc)
			if st, ok := spec.Type.(*ast.StructType); ok {
				d.fields[spec.Name.Name] = fieldDocs(fset, st)
			}
		case *ast.ValueSpec:
			if decl.Tok != token.CONST {
				continue
			}
			ident, typed := spec.Type.(*ast.Ident)
			for i, name := range spec.Names {
				if !name.IsExported() {
					continue
				}
				d.consts[name.Name] = docText(spec.Doc)
				if !typed || i >= len(spec.Values) {
					continue
				}
				if lit, ok := spec.Values[i].(*ast.BasicLit); ok && lit.Kind == token.STRING {
					value, err := strconv.Unquote(lit.Value)
					if err == nil {
						d.values[ident.Name] = append(d.values[ident.Name], value)
					}
				}
			}
		}
	}
}

// fieldDocs returns each named field's godoc. A field with no comment of its
// own takes the nearest one above it in its run of fields (no blank line
// between), when that comment names it: "From and To bound the window".
func fieldDocs(fset *token.FileSet, st *ast.StructType) map[string]string {
	out := map[string]string{}
	runDoc, prevEnd := "", -1
	for _, field := range st.Fields.List {
		start := fset.Position(field.Pos()).Line
		if field.Doc != nil {
			start = fset.Position(field.Doc.Pos()).Line
		}
		if start != prevEnd+1 {
			runDoc = ""
		}
		prevEnd = fset.Position(field.End()).Line
		own := docText(field.Doc)
		if own == "" {
			own = docText(field.Comment)
		}
		if own != "" {
			runDoc = own
		}
		for _, name := range field.Names {
			switch {
			case own != "":
				out[name.Name] = own
			case runDoc != "" && regexp.MustCompile(`\b`+name.Name+`\b`).MatchString(runDoc):
				out[name.Name] = runDoc
			}
		}
	}
	return out
}

// docText is a comment's text, each paragraph on one line.
func docText(cg *ast.CommentGroup) string {
	if cg == nil {
		return ""
	}
	paras := strings.Split(strings.TrimSpace(cg.Text()), "\n\n")
	for i, p := range paras {
		paras[i] = strings.Join(strings.Fields(p), " ")
	}
	return strings.Join(paras, "\n\n")
}

// firstParagraph is the first paragraph of text.
func firstParagraph(text string) string {
	first, _, _ := strings.Cut(text, "\n\n")
	return first
}

// unnamed drops the Go identifier godoc opens with, for a reader of HTTP:
// "ListFinished returns the jobs" reads "Returns the jobs", and "JobView is the
// projection" reads "The projection".
func unnamed(name, doc string) string {
	rest, ok := strings.CutPrefix(doc, name+" ")
	if !ok {
		return doc
	}
	for _, verb := range []string{"is ", "are "} {
		if after, found := strings.CutPrefix(rest, verb); found {
			rest = after
			break
		}
	}
	if rest == "" {
		return doc
	}
	return strings.ToUpper(rest[:1]) + rest[1:]
}

// constDoc is a constant's godoc.
func (d goDocs) constDoc(name string) string { return d.consts[name] }

// docGen builds the document's operations and schemas.
type docGen struct {
	t testing.TB
	// docs is internal/core's godoc, and own this package's.
	docs    goDocs
	own     goDocs
	schemas map[string]any
}

// docsFor is the godoc of the package that declares t.
func (g *docGen) docsFor(t reflect.Type) goDocs {
	if t.PkgPath() == reflect.TypeFor[route]().PkgPath() {
		return g.own
	}
	return g.docs
}

// The types with a schema of their own.
var (
	timeType     = reflect.TypeFor[time.Time]()
	durationType = reflect.TypeFor[time.Duration]()
	rawType      = reflect.TypeFor[json.RawMessage]()
	locationType = reflect.TypeFor[*time.Location]()
	levelType    = reflect.TypeFor[*slog.Level]()
	cursorType   = reflect.TypeFor[*flywheel.FinishedCursor]()
)

// operation builds rt's operation.
func (g *docGen) operation(rt *route) map[string]any {
	op := map[string]any{
		"operationId":       rt.op,
		"summary":           rt.summary,
		"tags":              []any{family(rt.action)},
		"x-flywheel-action": string(rt.action),
	}
	switch {
	case rt.local:
		op["description"] = "This document, with its server URL set to the path the handler is mounted at."
	case rt.description != "":
		op["description"] = rt.description
	default:
		doc := firstParagraph(g.docs.funcs[rt.fn])
		require.NotEmpty(g.t, doc, "%s: %s has godoc", rt.path, rt.fn)
		op["description"] = unnamed(rt.fn, doc)
	}
	if params := g.parameters(rt); len(params) > 0 {
		op["parameters"] = params
	}
	if rt.isWrite() {
		op["requestBody"] = map[string]any{
			"description": "A JSON object; an empty body reads as {}.",
			"content": map[string]any{"application/json": map[string]any{
				"schema": map[string]any{"$ref": "#/components/schemas/" + g.request(reflect.TypeOf(rt.body))},
			}},
		}
		op["responses"] = g.writeResponses(rt)
		return op
	}

	var result map[string]any
	switch {
	case rt.local:
		result = map[string]any{"type": "object", "description": "The OpenAPI document."}
	default:
		result = g.schema(reflect.TypeOf(rt.result), false)
	}
	responses := map[string]any{
		"200": map[string]any{
			"description": rt.summary + ".",
			"content":     map[string]any{"application/json": map[string]any{"schema": result}},
		},
		"400": errorResponse(append([]string{codeInvalidRequest}, rt.badRequest...), ""),
		"401": map[string]any{"$ref": "#/components/responses/Unauthenticated"},
		"403": map[string]any{"$ref": "#/components/responses/Forbidden"},
		"500": map[string]any{"$ref": "#/components/responses/Internal"},
	}
	if len(rt.notFound) > 0 {
		responses["404"] = errorResponse(rt.notFound, "")
	}
	if !rt.local {
		responses["504"] = map[string]any{"$ref": "#/components/responses/Timeout"}
	}
	op["responses"] = responses
	return op
}

// writeResponses are a write's responses: its success, and every error it can
// answer. A route whose result a failure carries beside its error, a bulk run's
// or a parent-scoped control's, describes its errors with the failure schema
// that says so.
func (g *docGen) writeResponses(rt *route) map[string]any {
	failure := ""
	switch reflect.TypeOf(rt.result) {
	case reflect.TypeFor[flywheel.BulkResult]():
		failure = "BulkFailure"
	case reflect.TypeFor[flywheel.ScopeResult]():
		failure = "ScopeFailure"
	}
	success := map[string]any{"description": rt.summary + "."}
	if rt.status == http.StatusOK {
		success["content"] = map[string]any{"application/json": map[string]any{"schema": g.schema(reflect.TypeOf(rt.result), false)}}
	}
	responses := map[string]any{
		strconv.Itoa(rt.status): success,
		"400":                   errorResponse(append([]string{codeInvalidRequest}, rt.badRequest...), failure),
		"401":                   map[string]any{"$ref": "#/components/responses/Unauthenticated"},
		"403":                   map[string]any{"$ref": "#/components/responses/WriteForbidden"},
		"413":                   map[string]any{"$ref": "#/components/responses/BodyTooLarge"},
		"415":                   map[string]any{"$ref": "#/components/responses/UnsupportedMediaType"},
		"500":                   errorResponse([]string{codeInternal, codeAuditHookFailed}, failure),
		"504":                   errorResponse([]string{codeTimeout}, failure),
	}
	if len(rt.notFound) > 0 {
		responses["404"] = errorResponse(rt.notFound, "")
	}
	if len(rt.conflict) > 0 {
		responses["409"] = errorResponse(rt.conflict, failure)
	}
	return responses
}

// errorResponse is a response carrying codes, its body the Error schema, or
// the named failure schema, which adds the progress made before the error.
func errorResponse(codes []string, failure string) map[string]any {
	meanings := errorMeanings()
	lines := make([]string, len(codes))
	for i, code := range codes {
		lines[i] = code + ": " + meanings[code] + "."
	}
	schema := "Error"
	if failure != "" {
		schema = failure
	}
	return map[string]any{
		"description": strings.Join(lines, " "),
		"content": map[string]any{"application/json": map[string]any{
			"schema": map[string]any{"$ref": "#/components/schemas/" + schema},
		}},
	}
}

// sharedResponses are the error responses many operations give.
func (g *docGen) sharedResponses() map[string]any {
	return map[string]any{
		"Unauthenticated":      errorResponse([]string{codeUnauthenticated}, ""),
		"Forbidden":            errorResponse([]string{codeForbidden}, ""),
		"WriteForbidden":       errorResponse([]string{codeForbidden, codeNotEnabled}, ""),
		"Internal":             errorResponse([]string{codeInternal}, ""),
		"Timeout":              errorResponse([]string{codeTimeout}, ""),
		"BodyTooLarge":         errorResponse([]string{codeBodyTooLarge}, ""),
		"UnsupportedMediaType": errorResponse([]string{codeUnsupportedMedia}, ""),
	}
}

// withErrorSchema returns the schemas with the error body's added.
func (g *docGen) withErrorSchema() map[string]any {
	g.schemas["Error"] = map[string]any{
		"type":        "object",
		"description": "The body of every error response.",
		"required":    []any{"error"},
		"properties": map[string]any{"error": map[string]any{
			"type":     "object",
			"required": []any{"code", "message"},
			"properties": map[string]any{
				"code": map[string]any{
					"type": "string", "enum": errorCodes(),
					"description": "What went wrong, stably: a client branches on it.",
				},
				"message": map[string]any{
					"type":        "string",
					"description": "What went wrong, for a person. A 5xx message never carries the error behind it.",
				},
				"field": map[string]any{
					"type":        "string",
					"description": "The input a 400 refused, when one is at fault: usually the parameter's name, or a body field's path, such as query.kinds.",
				},
			},
		}},
	}
	for name, desc := range map[string]string{
		"BulkFailure":  "An error, and the progress the bulk run made before it, when it made any: the batches it committed stay, and result.resume_after, passed as after, continues the run.",
		"ScopeFailure": "An error, and the progress the control made before it, when it made any: the batches it committed stay.",
	} {
		result := "#/components/schemas/" + g.component(reflect.TypeFor[flywheel.BulkResult]())
		if name == "ScopeFailure" {
			result = "#/components/schemas/" + g.component(reflect.TypeFor[flywheel.ScopeResult]())
		}
		g.schemas[name] = map[string]any{
			"description": desc,
			"allOf": []any{
				map[string]any{"$ref": "#/components/schemas/Error"},
				map[string]any{"type": "object", "properties": map[string]any{"result": map[string]any{"$ref": result}}},
			},
		}
	}
	return g.schemas
}

// parameters builds rt's parameters: its path's wildcards, then its query's.
func (g *docGen) parameters(rt *route) []any {
	var out []any
	for _, m := range regexp.MustCompile(`\{([a-z_]+)\}`).FindAllStringSubmatch(rt.path, -1) {
		out = append(out, map[string]any{
			"name": m[1], "in": "path", "required": true,
			"schema":      map[string]any{"type": "string"},
			"description": pathDoc(rt.path, m[1]),
		})
	}
	for _, p := range rt.params {
		owner, field, found := findField(rt.in, p.name)
		desc := p.doc
		var fieldType reflect.Type
		if found {
			fieldType = field.Type
			require.Equal(g.t, kindOf(field.Type), p.kind, "%s: %s is declared as its field's type reads", rt.path, p.name)
			if desc == "" {
				desc = g.docs.fields[owner][field.Name]
			}
		}
		require.NotEmpty(g.t, desc, "%s: %s is described, by its field's godoc or its own", rt.path, p.name)
		param := map[string]any{
			"name": p.name, "in": "query",
			"schema":      g.paramSchema(p.kind, fieldType),
			"description": strings.TrimSpace(desc + " " + kindHint(p.kind)),
		}
		if p.required {
			param["required"] = true
		}
		if p.kind == kindStrings || p.kind == kindLimitKeys {
			param["style"], param["explode"] = "form", true
		}
		out = append(out, param)
	}
	return out
}

// pathDoc describes a path wildcard.
func pathDoc(path, name string) string {
	switch {
	case name == "slug":
		return "The schedule's slug."
	case name == "queue":
		return "The queue's name."
	case name == "node":
		return "The node's id."
	case name == "name":
		return "The limit's name, percent-encoded. A name has no = in it, begins and ends with no space, and is at most 256 " +
			"bytes of UTF-8 without a NUL. Don't call a limit /, . or ..: the first can't be reached, and " +
			"the dots have to come as %2E or %2E%2E, which a browser can't send. Left as they are, they are cut from the path."
	case name == "key":
		return "The key whose rule it is, percent-encoded, its slashes too: at most 256 bytes of UTF-8 without a NUL, and not empty. A " +
			"key that is . or .. has to come as %2E or %2E%2E, which a browser can't send. Left as it is, it is an error, and no " +
			"rule changes."
	case strings.HasPrefix(path, "/v1/runs/"):
		return "The run's id."
	case strings.Contains(path, "/children"):
		return "The parent job's id."
	default:
		return "The job's id."
	}
}

// findField finds the field of one of in's structs that the parameter name
// fills: the field whose name is name without its underscores, in any case.
func findField(in []any, name string) (string, reflect.StructField, bool) {
	want := strings.ReplaceAll(name, "_", "")
	for _, v := range in {
		t := reflect.TypeOf(v)
		for f := range t.Fields() {
			if strings.EqualFold(f.Name, want) {
				return t.Name(), f, true
			}
		}
	}
	return "", reflect.StructField{}, false
}

// kindOf is how a field of type t is written as a parameter.
func kindOf(t reflect.Type) paramKind {
	switch {
	case t == timeType:
		return kindTime
	case t == durationType:
		return kindDuration
	case t == rawType:
		return kindJSON
	case t == locationType:
		return kindLocation
	case t == levelType:
		return kindLevel
	case t == cursorType:
		return kindFinishedCursor
	case t == reflect.TypeFor[[]flywheel.LimitKey]():
		return kindLimitKeys
	case t.Kind() == reflect.Slice && t.Elem().Kind() == reflect.String:
		return kindStrings
	case t.Kind() == reflect.Pointer && t.Elem().Kind() == reflect.Int:
		return kindIntPtr
	case t.Kind() == reflect.Int64:
		return kindInt64
	case t.Kind() == reflect.Int:
		return kindInt
	case t.Kind() == reflect.Bool:
		return kindBool
	case t.Kind() == reflect.String:
		return kindString
	}
	return 0
}

// kindHint says how a parameter of kind k is written.
func kindHint(k paramKind) string {
	switch k {
	case kindStrings:
		return "Repeat the parameter, one value each."
	case kindLimitKeys:
		return "Repeat the parameter, one limit each, written <name>=<key>, or <name> alone for the jobs without a key."
	case kindTime:
		return "An RFC 3339 time."
	case kindDuration:
		return "A Go duration, such as 90s or 1h30m."
	case kindLocation:
		return "An IANA time zone name, such as Europe/Berlin."
	case kindLevel:
		return "A log level: DEBUG, INFO, WARN, ERROR, or an offset such as INFO+2."
	case kindJSON:
		return "A JSON object, URL-encoded."
	case kindFinishedCursor:
		return "Written <finalized_at>,<id>: the job's finalized_at exactly as the response carried it, a comma, and its id."
	}
	return ""
}

// paramSchema is the schema of a parameter of kind k filling a field of type t
// (nil for one no field declares).
func (g *docGen) paramSchema(k paramKind, t reflect.Type) map[string]any {
	str := map[string]any{"type": "string"}
	if t != nil {
		elem := t
		if elem.Kind() == reflect.Slice {
			elem = elem.Elem()
		}
		if values := g.enum(elem); values != nil {
			str["enum"] = values
		}
	}
	switch k {
	case kindStrings, kindLimitKeys:
		return map[string]any{"type": "array", "items": str}
	case kindString:
		return str
	case kindInt, kindIntPtr:
		return map[string]any{"type": "integer"}
	case kindInt64:
		return map[string]any{"type": "integer", "format": "int64"}
	case kindBool:
		return map[string]any{"type": "boolean"}
	case kindTime:
		return map[string]any{"type": "string", "format": "date-time"}
	}
	return map[string]any{"type": "string"}
}

// enum returns a closed string type's values, or nil for any other type.
func (g *docGen) enum(t reflect.Type) []any {
	if t.Kind() != reflect.String || !slices.Contains(closedEnums(), t.Name()) {
		return nil
	}
	values := g.docs.values[t.Name()]
	require.NotEmpty(g.t, values, "%s has constants", t.Name())
	out := make([]any, len(values))
	for i, v := range values {
		out[i] = v
	}
	return out
}

// nullable returns typ, or typ or null.
func nullable(typ string, null bool) any {
	if null {
		return []any{typ, "null"}
	}
	return typ
}

// schema is t's schema; null says a nil value is written as null.
func (g *docGen) schema(t reflect.Type, null bool) map[string]any {
	switch t {
	case timeType:
		return map[string]any{"type": nullable("string", null), "format": "date-time"}
	case durationType:
		return map[string]any{"type": nullable("integer", null), "format": "int64"}
	case rawType:
		return map[string]any{}
	}
	switch t.Kind() {
	case reflect.Pointer:
		return g.schema(t.Elem(), null)
	case reflect.Slice:
		return map[string]any{"type": nullable("array", null), "items": g.schema(t.Elem(), false)}
	case reflect.Map:
		return map[string]any{"type": nullable("object", null), "additionalProperties": g.schema(t.Elem(), false)}
	case reflect.Struct:
		ref := map[string]any{"$ref": "#/components/schemas/" + g.component(t)}
		if null {
			return map[string]any{"anyOf": []any{ref, map[string]any{"type": "null"}}}
		}
		return ref
	case reflect.String:
		s := map[string]any{"type": nullable("string", null)}
		if values := g.enum(t); values != nil {
			s["enum"] = values
		}
		return s
	case reflect.Bool:
		return map[string]any{"type": nullable("boolean", null)}
	case reflect.Int64, reflect.Uint64:
		return map[string]any{"type": nullable("integer", null), "format": "int64"}
	case reflect.Int, reflect.Int32, reflect.Int16, reflect.Int8, reflect.Uint, reflect.Uint32, reflect.Uint16, reflect.Uint8:
		return map[string]any{"type": nullable("integer", null)}
	case reflect.Float64, reflect.Float32:
		return map[string]any{"type": nullable("number", null), "format": "double"}
	}
	g.t.Fatalf("no schema for %s", t)
	return nil
}

// component registers struct t's schema and returns its name.
func (g *docGen) component(t reflect.Type) string {
	require.NotEmpty(g.t, t.Name(), "%s is a named struct", t)
	name := componentName(t)
	if _, done := g.schemas[name]; done {
		return name
	}
	g.schemas[name] = nil // a placeholder, for a type that contains itself
	props := map[string]any{}
	var required []any
	g.properties(t, props, &required)
	s := map[string]any{"type": "object", "properties": props}
	if len(required) > 0 {
		s["required"] = required
	}
	if doc := firstParagraph(g.docsFor(t).types[t.Name()]); doc != "" {
		s["description"] = unnamed(t.Name(), doc)
	}
	g.schemas[name] = s
	return name
}

// request registers request type t's schema, and the schemas of the structs
// its fields hold, and returns its name. A field is required unless its tag
// says omitempty or omitzero, and a pointer may be null. A field is described
// by its own godoc, or else by the godoc of the field of the same name of one
// of the type's twins (requestTwins), the core option it fills.
func (g *docGen) request(t reflect.Type) string {
	name := componentName(t)
	if _, done := g.schemas[name]; done {
		return name
	}
	g.schemas[name] = nil
	props := map[string]any{}
	var required []any
	g.requestProperties(t, props, &required)
	s := map[string]any{"type": "object", "properties": props, "additionalProperties": false}
	if len(required) > 0 {
		s["required"] = required
	}
	doc := firstParagraph(g.own.types[t.Name()])
	require.NotEmpty(g.t, doc, "%s has godoc", t.Name())
	s["description"] = unnamed(t.Name(), doc)
	g.schemas[name] = s
	return name
}

// requestProperties adds request type t's properties, an embedded struct's
// among them.
func (g *docGen) requestProperties(t reflect.Type, props map[string]any, required *[]any) {
	for f := range t.Fields() {
		if f.Anonymous {
			g.requestProperties(f.Type, props, required)
			continue
		}
		tag, opts, _ := strings.Cut(f.Tag.Get("json"), ",")
		optional := slices.Contains(strings.Split(opts, ","), "omitempty") || slices.Contains(strings.Split(opts, ","), "omitzero")
		var s map[string]any
		base := f.Type
		if base.Kind() == reflect.Pointer {
			base = base.Elem()
		}
		if v, ok := reflect.Zero(base).Interface().(interface{ of() reflect.Type }); ok {
			base = v.of()
		}
		switch {
		case base == reflect.TypeFor[duration]():
			s = map[string]any{"type": "string"}
		case base.Kind() == reflect.Struct && base.PkgPath() == t.PkgPath():
			s = map[string]any{"$ref": "#/components/schemas/" + g.request(base)}
		default:
			s = g.schema(base, false)
		}
		if f.Type.Kind() == reflect.Pointer {
			s["type"] = nullable(s["type"].(string), true)
		}
		desc := g.own.fields[t.Name()][f.Name]
		if desc == "" {
			for _, twin := range requestTwins()[t.Name()] {
				tt := reflect.TypeOf(twin)
				if _, ok := tt.FieldByName(f.Name); ok {
					desc = g.docsFor(tt).fields[tt.Name()][f.Name]
					break
				}
			}
		}
		require.NotEmpty(g.t, desc, "%s.%s is described, by its godoc or its twin's", t.Name(), f.Name)
		if base == reflect.TypeFor[duration]() {
			desc += " A Go duration, such as 90s or 1h30m."
		}
		if _, ref := s["$ref"]; ref {
			s = map[string]any{"allOf": []any{s}}
		}
		props[tag] = withDescription(s, desc)
		if !optional {
			*required = append(*required, tag)
		}
	}
}

// properties adds struct t's JSON properties, an untagged embedded struct's
// among them, as encoding/json writes them.
func (g *docGen) properties(t reflect.Type, props map[string]any, required *[]any) {
	for f := range t.Fields() {
		if !f.IsExported() {
			continue
		}
		tag := f.Tag.Get("json")
		if tag == "-" {
			continue
		}
		name, opts, _ := strings.Cut(tag, ",")
		if f.Anonymous && name == "" && f.Type.Kind() == reflect.Struct {
			g.properties(f.Type, props, required)
			continue
		}
		if name == "" {
			name = f.Name
		}
		options := strings.Split(opts, ",")
		omit := slices.Contains(options, "omitempty") || slices.Contains(options, "omitzero")
		kind := f.Type.Kind()
		null := !omit && f.Type != rawType && (kind == reflect.Pointer || kind == reflect.Slice || kind == reflect.Map)
		s := g.schema(f.Type, null)
		if !omit && f.Type.Kind() == reflect.String && s["enum"] != nil && !slices.Contains(s["enum"].([]any), any("")) {
			s["enum"] = append(s["enum"].([]any), "")
		}
		desc := g.docsFor(t).fields[t.Name()][f.Name]
		if base := f.Type; base == durationType || (base.Kind() == reflect.Pointer && base.Elem() == durationType) {
			if !strings.HasSuffix(name, "_ms") { // whose type writes its own JSON, and says so
				desc = strings.TrimSpace(desc + " In nanoseconds.")
			}
		}
		if desc != "" {
			s = withDescription(s, desc)
		}
		props[name] = s
		if !omit {
			*required = append(*required, name)
		}
	}
}

// withDescription returns s with desc, copying s so a shared schema is not
// changed.
func withDescription(s map[string]any, desc string) map[string]any {
	out := make(map[string]any, len(s)+1)
	maps.Copy(out, s)
	out["description"] = desc
	return out
}

// componentName is the schema name of type t: its name, its first letter upper
// case, so a request type of this package reads as a public name.
func componentName(t reflect.Type) string {
	name := t.Name()
	return strings.ToUpper(name[:1]) + name[1:]
}
