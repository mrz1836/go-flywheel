package docstest

import (
	"fmt"
	"go/ast"
	"go/build/constraint"
	"go/parser"
	"go/token"
	"go/types"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// postgresURLVariable names the server the PostgreSQL tests use. It is in two
// parts so that this file, which has no integration tag, passes its own check.
const postgresURLVariable = "FLYWHEEL_TEST_" + "DATABASE_URL"

var (
	// testFunction matches the names go test runs without -bench: one of the
	// three words, then no lower-case letter.
	testFunction = regexp.MustCompile(`^(Test|Fuzz|Example)([^a-z]|$)`)
	// postgresTest matches the names CI's PostgreSQL job selects.
	postgresTest = regexp.MustCompile(`Postgres|PG`)
)

// TestIntegrationTestsAreNamedForPostgres holds every test that needs PostgreSQL
// to a name CI's PostgreSQL job selects. A test, fuzz test or example in a file
// with the integration tag fails here without Postgres or PG in its name: the job
// would leave it out and stay green. So does a file without the tag that reads
// the server's address, since its tests are not held to the name.
func TestIntegrationTestsAreNamedForPostgres(t *testing.T) {
	t.Parallel()
	integrationFiles := 0
	var problems []string
	require.NoError(t, filepath.WalkDir(".", func(file string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if file != "." && (strings.HasPrefix(d.Name(), ".") || d.Name() == "testdata") {
				return fs.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(file, "_test.go") {
			return nil
		}
		source, err := os.ReadFile(file) //nolint:gosec // a file found under the repository
		if err != nil {
			return err
		}
		integration, found, err := checkTestNames(filepath.ToSlash(file), source)
		if err != nil {
			return err
		}
		if integration {
			integrationFiles++
		}
		problems = append(problems, found...)
		return nil
	}))
	require.NotZero(t, integrationFiles, "the search finds the test files with the integration tag")
	assert.Empty(t, strings.Join(problems, "\n"), "tests that need PostgreSQL and that CI's PostgreSQL job would not run")
}

// checkTestNames reports whether the test file is built only with the
// integration tag, and what in it would keep a PostgreSQL test from running. The
// load harness has a tag and a CI step of its own, so its files have no problems.
func checkTestNames(file string, source []byte) (integration bool, problems []string, err error) {
	fset := token.NewFileSet()
	parsed, err := parser.ParseFile(fset, file, source, parser.ParseComments|parser.SkipObjectResolution)
	if err != nil {
		return false, nil, err
	}
	built, err := buildConstraint(parsed)
	if err != nil {
		return false, nil, fmt.Errorf("%s: %w", file, err)
	}
	if needsTag(built, "loadtest") {
		return false, nil, nil
	}
	integration = needsTag(built, "integration")
	ast.Inspect(parsed, func(n ast.Node) bool {
		switch n := n.(type) {
		case *ast.FuncDecl:
			if integration && isTest(n) && !postgresTest.MatchString(n.Name.Name) {
				problems = append(problems, fmt.Sprintf(
					"%s: %s has neither Postgres nor PG in its name, so CI's PostgreSQL job leaves it out: end its name in Postgres",
					fset.Position(n.Name.Pos()), n.Name.Name))
			}
		case *ast.BasicLit:
			if integration || n.Kind != token.STRING {
				break
			}
			if text, err := strconv.Unquote(n.Value); err == nil && strings.Contains(text, postgresURLVariable) {
				problems = append(problems, fmt.Sprintf(
					"%s: %s is read in a file without the integration tag: move the test to a *_pg_test.go file that has it, under a name that ends in Postgres",
					fset.Position(n.Pos()), postgresURLVariable))
			}
		}
		return true
	})
	return integration, problems, nil
}

// buildConstraint returns the file's //go:build expression, or nil without one.
func buildConstraint(file *ast.File) (constraint.Expr, error) {
	for _, group := range file.Comments {
		for _, comment := range group.List {
			if comment.Pos() < file.Package && constraint.IsGoBuild(comment.Text) {
				return constraint.Parse(comment.Text)
			}
		}
	}
	return nil, nil //nolint:nilnil // most files have no constraint
}

// needsTag reports whether a file with this constraint is built only when tag is
// set. It reads the expression instead of asking what this system would build,
// so `integration && unix` needs integration on every system.
func needsTag(expr constraint.Expr, tag string) bool {
	switch e := expr.(type) {
	case *constraint.TagExpr:
		return e.Tag == tag
	case *constraint.AndExpr:
		return needsTag(e.X, tag) || needsTag(e.Y, tag)
	case *constraint.OrExpr:
		return needsTag(e.X, tag) && needsTag(e.Y, tag)
	}
	return false
}

// isTest reports whether go test runs fn, and selects it by name: a test, a fuzz
// test, whose seeds it runs, or an example. TestMain takes a *testing.M, so it is
// none of them, and a benchmark runs only when asked for.
func isTest(fn *ast.FuncDecl) bool {
	name, params := testFunction.FindStringSubmatch(fn.Name.Name), fn.Type.Params
	if fn.Recv != nil || name == nil {
		return false
	}
	if name[1] == "Example" {
		return params.NumFields() == 0
	}
	want := map[string]string{"Test": "*testing.T", "Fuzz": "*testing.F"}[name[1]]
	return params.NumFields() == 1 && types.ExprString(params.List[0].Type) == want
}

// TestCheckTestNames proves the check on short files, one for each decision.
func TestCheckTestNames(t *testing.T) {
	t.Parallel()
	const (
		tagged   = "//go:build integration\n\n"
		badName  = "package p\n\nfunc TestClaim(t *testing.T) {}\n"
		whatToDo = "end its name in Postgres"
		readsURL = "package p\n\nvar dsn = os.Getenv(\"" + postgresURLVariable + "\")\n"
	)
	for _, tc := range []struct {
		name        string
		source      string
		integration bool
		problem     string // what the one problem says; empty for none
	}{
		{"Postgres in the name", tagged + "package p\n\nfunc TestClaimPostgres(t *testing.T) {}\n", true, ""},
		{"PG in the name", tagged + "package p\n\nfunc TestClaimPGRace(t *testing.T) {}\n", true, ""},
		{"neither in the name", tagged + badName, true, "p_test.go:5:6: TestClaim has neither"},
		{"the message says what to do", tagged + badName, true, whatToDo},
		{"a fuzz test", tagged + "package p\n\nfunc FuzzClaim(f *testing.F) {}\n", true, "FuzzClaim has neither"},
		{"an example", tagged + "package p\n\nfunc ExampleClient_claim() {}\n", true, "ExampleClient_claim has neither"},
		{"a fuzz test and an example with the name", tagged + "package p\n\nfunc FuzzClaimPostgres(f *testing.F) {}\n\nfunc ExampleClient_onPostgres() {}\n", true, ""},
		{"a benchmark", tagged + "package p\n\nfunc BenchmarkClaim(b *testing.B) {}\n", true, ""},
		{"not a fuzz test or an example", tagged + "package p\n\nfunc FuzzClaim(t *testing.T) {}\n\nfunc ExampleClaim(n int) {}\n\nfunc Examples() {}\n", true, ""},
		{"not a test", tagged + "package p\n\nfunc TestMain(m *testing.M) {}\n\nfunc (s suite) TestClaim(t *testing.T) {}\n\nfunc Testing(t *testing.T) {}\n\nfunc TestTwo(t *testing.T, n int) {}\n", true, ""},
		{"the tag and a platform", "//go:build integration && unix\n\n" + badName, true, whatToDo},
		{"the tag and not a platform", "//go:build !windows && integration\n\n" + badName, true, whatToDo},
		{"the tag or a platform", "//go:build integration || unix\n\n" + badName, false, ""},
		{"without the tag", "//go:build !integration\n\n" + badName, false, ""},
		{"no constraint", badName, false, ""},
		{"the tag reads the variable", tagged + readsURL, true, ""},
		{"no constraint reads the variable", readsURL, false, "p_test.go:3:21: " + postgresURLVariable + " is read"},
		{"a platform reads the variable", "//go:build unix\n\n" + readsURL, false, "without the integration tag"},
		{"the variable inside a longer string", "package p\n\nvar env = `" + postgresURLVariable + "=x`\n", false, "without the integration tag"},
		{"the variable in a comment", "package p\n\n// Skipped without " + postgresURLVariable + ".\nvar x int\n", false, ""},
		{"the load harness", "//go:build loadtest && unix\n\n" + readsURL, false, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			integration, problems, err := checkTestNames("p_test.go", []byte(tc.source))
			require.NoError(t, err)
			assert.Equal(t, tc.integration, integration, "a file built only with the integration tag")
			if tc.problem == "" {
				assert.Empty(t, problems)
				return
			}
			require.Len(t, problems, 1)
			assert.Contains(t, problems[0], tc.problem)
		})
	}
}
