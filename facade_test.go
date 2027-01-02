package flywheel_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// facadeExempt names the exported implementation symbols the facade
// deliberately does not forward, each with the reason. Anything else exported
// from internal/core or internal/node must be reachable through the facade.
//
//nolint:gochecknoglobals // shared expectation fixture
var facadeExempt = map[string]string{
	"WithSQLiteTimes": "makes an executor bind times as text on SQLite, for go-flywheel's own packages that " +
		"run statements outside the core, such as the node registry; every public entry point already applies it",
	"ProcessNow": "reads the process's clock as the core does, for go-flywheel's own packages outside the core, " +
		"such as the node registry",
	"NowSQL": "writes now into a statement as the core does, the database's on PostgreSQL, for go-flywheel's own " +
		"packages outside the core, such as the node registry",
	"DatabaseNow": "reads now as the core does, the database's on PostgreSQL, for go-flywheel's own packages " +
		"outside the core, such as the node registry",
	"SetLeaderHolder": "makes a Scheduler campaign under a registering Node's id, so the node registry can mark " +
		"the leading node; a Node calls it before Run",
	"TrustRunnerSchema": "has a Runner's startup check pass over a database that its Node has just read the " +
		"catalog of; a Node calls it before Run",
	"TrustSchedulerSchema": "is TrustRunnerSchema for the Node's Scheduler",
	"LeaderScope": "runs a pass only on the Scheduler that leads, under its fence, for go-flywheel's own " +
		"packages outside the core, such as the node registry's prune",
	"StepRunner": "runs the next due job once on the caller's goroutine, for go-flywheel's own packages outside " +
		"the core that run jobs one at a time, such as flywheeltest",
	"StepRunnerJob":  "is StepRunner for one job, for the same packages",
	"WhyNotClaimed":  "says why StepRunnerJob would refuse a job, without running one, for the same packages",
	"JobNotDueError": "is StepRunnerJob's refusal of a job whose time has not come, for the same packages",
	"JobHeldError":   "is StepRunnerJob's refusal of a job whose limit has no room for it, for the same packages",
	"WithEnded":      "makes a job that follows another without enqueueing one, for flywheeltest, which has it for a host's tests",
	"NextDue":        "reads when the next job or schedule is due, for the same packages",
	"NextExpiry":     "reads which job expires next, for the same packages",
	"StepExpire":     "ends the expired jobs as a Runner that drains a database does, for the same packages",
	"StoredArgs": "encodes a continuation's args as an insert stores them, for flywheeltest, which compares them " +
		"with a job's",
	"SchemaOutdatedError": "renders what keeps the runtime from starting on a schema, for go-flywheel's own packages " +
		"outside the core, such as the node registry and the command",
	"ListenerState": "reports a listening hub's state for a Node's readiness detail; a public accessor waits " +
		"until the states have settled in use",
}

// exportedDecls returns the exported top-level names declared in dir's non-test
// Go files: functions (not methods), types, constants, and variables.
func exportedDecls(t *testing.T, dir string) map[string]bool {
	t.Helper()
	fset := token.NewFileSet()
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	out := map[string]bool{}
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, filepath.Join(dir, name), nil, parser.SkipObjectResolution)
		require.NoError(t, err)
		for _, decl := range file.Decls {
			switch d := decl.(type) {
			case *ast.FuncDecl:
				if d.Recv == nil && d.Name.IsExported() {
					out[d.Name.Name] = true
				}
			case *ast.GenDecl:
				for _, spec := range d.Specs {
					switch sp := spec.(type) {
					case *ast.TypeSpec:
						if sp.Name.IsExported() {
							out[sp.Name.Name] = true
						}
					case *ast.ValueSpec:
						for _, n := range sp.Names {
							if n.IsExported() {
								out[n.Name] = true
							}
						}
					}
				}
			}
		}
	}
	return out
}

// TestFacadeForwardsEveryExportedSymbol is the completeness guard for the
// facade: every exported function, type, constant, and variable in the
// implementation packages has a same-named counterpart in package flywheel. A
// new API added to internal/core without a forwarder is unreachable to a
// consumer — internal/ forbids the import — and this is where that shows up,
// rather than in the consumer's build.
func TestFacadeForwardsEveryExportedSymbol(t *testing.T) {
	t.Parallel()

	facade := exportedDecls(t, ".")
	var missing []string
	for _, dir := range []string{"internal/core", "internal/node"} {
		for name := range exportedDecls(t, dir) {
			if _, exempt := facadeExempt[name]; exempt {
				continue
			}
			if !facade[name] {
				missing = append(missing, dir+"."+name)
			}
		}
	}
	sort.Strings(missing)
	require.Empty(t, missing, "exported implementation symbols with no facade forwarder")
}
