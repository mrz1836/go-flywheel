package flywheel_test

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// otelPackage is the one package of this module that may import OpenTelemetry.
const otelPackage = "github.com/mrz1836/go-flywheel/flywheelotel"

// TestCoreImportsNoOpenTelemetry proves OpenTelemetry stays in the flywheelotel
// package: no other package of this module, and none of their tests, under any
// build tag the repository uses, depends on it. A host that does not import
// flywheelotel compiles none of OpenTelemetry.
func TestCoreImportsNoOpenTelemetry(t *testing.T) {
	t.Parallel()
	out, err := exec.CommandContext(t.Context(), "go", "list",
		"-tags=integration,loadtest", "-f", "{{.ImportPath}}", "./...").Output()
	require.NoError(t, err)
	var pkgs []string
	for pkg := range strings.Lines(string(out)) {
		if pkg = strings.TrimSpace(pkg); pkg != otelPackage {
			pkgs = append(pkgs, pkg)
		}
	}
	require.NotEmpty(t, pkgs)

	args := append([]string{"list", "-deps", "-test", "-tags=integration,loadtest", "-f", "{{.ImportPath}}"}, pkgs...)
	out, err = exec.CommandContext(t.Context(), "go", args...).Output()
	require.NoError(t, err)
	var otel []string
	for pkg := range strings.Lines(string(out)) {
		pkg = strings.TrimSpace(pkg)
		if strings.HasPrefix(pkg, "go.opentelemetry.io/") || pkg == otelPackage {
			otel = append(otel, pkg)
		}
	}
	require.Empty(t, otel, "packages other than flywheelotel that build OpenTelemetry")
}

// modulePath is this module's import path.
const modulePath = "github.com/mrz1836/go-flywheel"

// sqliteDrivers are the SQLite drivers a host may open a database with, each with
// its subpackages (modernc.org/sqlite/lib).
//
//nolint:gochecknoglobals // shared expectation fixture
var sqliteDrivers = []string{
	"github.com/glebarez/go-sqlite",
	"modernc.org/sqlite",
	"github.com/mattn/go-sqlite3",
	"github.com/ncruces/go-sqlite3",
}

// opensSQLite are the packages of this module that open a SQLite database
// themselves, and so import a driver, as patterns go list takes: the test kit,
// the CLI and the examples.
//
//nolint:gochecknoglobals // shared expectation fixture
var opensSQLite = []string{"./flywheeltest", "./cmd/flywheel", "./examples/..."}

// TestCoreImportsNoSQLiteDriver proves a program that uses go-flywheel only with
// PostgreSQL links no SQLite driver: no library package of this module, apart
// from those that open SQLite themselves, depends on one. A host that uses
// SQLite imports the driver it opens the database with.
func TestCoreImportsNoSQLiteDriver(t *testing.T) {
	t.Parallel()
	assertOnlyTheseLink(t, sqliteDrivers, opensSQLite)
}

// TestCoreImportsNoPostgresDriver proves the same of a program that uses only
// SQLite, and the PostgreSQL drivers. flywheeltest links one in the default
// build: a host calls its PostgreSQL helpers without a build tag of ours.
func TestCoreImportsNoPostgresDriver(t *testing.T) {
	t.Parallel()
	assertOnlyTheseLink(t, []string{"github.com/jackc/pgx/v5", "github.com/lib/pq"},
		[]string{"./pgxexec", "./flywheeltest", "./cmd/flywheel", "./examples/dashboard-api", "./examples/fair-customers", "./internal/testkit"})
}

// TestDriverCheckHoldsSubpackages proves a package that may link a driver does
// not excuse the packages under it: flywheeltest/executortest, which a host's
// adapter tests import, is caught with a driver in it. The driver is in a file
// only this test's go list sees.
func TestDriverCheckHoldsSubpackages(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	source, overlay := filepath.Join(dir, "driver.go"), filepath.Join(dir, "overlay.json")
	require.NoError(t, os.WriteFile(source, []byte("package executortest\n\nimport _ \""+sqliteDrivers[0]+"\"\n"), 0o600))
	target, err := filepath.Abs("flywheeltest/executortest/driver.go")
	require.NoError(t, err)
	replace, err := json.Marshal(map[string]map[string]string{"Replace": {target: source}})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(overlay, replace, 0o600))

	assert.Equal(t, []string{modulePath + "/flywheeltest/executortest imports " + sqliteDrivers[0]},
		unexpectedDriverImports(t, sqliteDrivers, opensSQLite, "-overlay="+overlay))
}

// assertOnlyTheseLink fails the test when a package of this module depends on one
// of drivers and no pattern in allowed names it, or when nothing a pattern names
// depends on one.
func assertOnlyTheseLink(t *testing.T, drivers, allowed []string) {
	t.Helper()
	assert.Empty(t, unexpectedDriverImports(t, drivers, allowed), "library packages that link a driver")
	for _, pattern := range allowed {
		assert.NotEmpty(t, driverImports(t, drivers, pattern), "%s links no driver: take it off the list", pattern)
	}
}

// unexpectedDriverImports lists the imports of drivers in this module's packages
// and their dependencies, leaving out the packages the patterns in allowed name.
//
// It reads the default build's non-test imports, which are what a program
// importing these packages compiles, and names every edge into a driver, so a
// failure says which import to remove. Flags go to go list.
func unexpectedDriverImports(t *testing.T, drivers, allowed []string, flags ...string) []string {
	t.Helper()
	opens := goList(t, allowed...)
	pkgs := slices.DeleteFunc(goList(t, "./..."), func(pkg string) bool { return slices.Contains(opens, pkg) })
	require.Contains(t, pkgs, modulePath, "the root package is checked")
	require.Contains(t, pkgs, modulePath+"/internal/core", "the core is checked")
	return driverImports(t, drivers, slices.Concat(flags, pkgs)...)
}

// driverImports lists the imports of drivers, from outside them, that a build of
// the packages in args compiles. Args may start with flags for go list.
func driverImports(t *testing.T, drivers []string, args ...string) []string {
	t.Helper()
	var edges []string
	for _, line := range goList(t, append([]string{"-deps", "-f", "{{.ImportPath}}{{range .Imports}} {{.}}{{end}}"}, args...)...) {
		fields := strings.Fields(line)
		if isInside(fields[0], drivers) {
			continue
		}
		for _, imp := range fields[1:] {
			if isInside(imp, drivers) {
				edges = append(edges, fields[0]+" imports "+imp)
			}
		}
	}
	slices.Sort(edges)
	return edges
}

// goList runs go list with args and returns the lines it prints.
func goList(t *testing.T, args ...string) []string {
	t.Helper()
	out, err := exec.CommandContext(t.Context(), "go", append([]string{"list"}, args...)...).Output() //nolint:gosec // the tests' own arguments
	require.NoError(t, err)
	return strings.Split(strings.TrimSpace(string(out)), "\n")
}

// isInside reports whether pkg is one of roots or inside one.
func isInside(pkg string, roots []string) bool {
	return slices.ContainsFunc(roots, func(root string) bool {
		return pkg == root || strings.HasPrefix(pkg, root+"/")
	})
}

// directDependencies are the modules this one may require directly, for its
// library, commands, examples and tests alike, each with what needs it. A host
// that imports go-flywheel takes on this list, so a module joins it by decision
// rather than by an import: the runtime writes its own SQL through an Executor
// and needs no database library beyond the drivers here.
//
//nolint:gochecknoglobals // shared expectation fixture
var directDependencies = map[string]string{
	"github.com/glebarez/go-sqlite":       "the SQLite driver the CLI, flywheeltest, the examples and the tests open",
	"github.com/jackc/pgx/v5":             "the PostgreSQL driver: pgxexec, the CLI, flywheeltest, the tests and the load harness",
	"github.com/mrz1836/go-foundation":    "the context's clock, ids and request ids",
	"github.com/mrz1836/go-selfupdate":    "the CLI's upgrade command",
	"github.com/robfig/cron/v3":           "parses a schedule's cron expression",
	"github.com/spf13/cobra":              "the CLI's commands and flags",
	"github.com/stretchr/testify":         "assertions, in the tests and in flywheeltest",
	"go.opentelemetry.io/otel":            "flywheelotel, the one package that imports OpenTelemetry",
	"go.opentelemetry.io/otel/metric":     "flywheelotel's metrics",
	"go.opentelemetry.io/otel/sdk":        "flywheelotel's tests read back the spans it records",
	"go.opentelemetry.io/otel/sdk/metric": "flywheelotel's tests read back the metrics it records",
	"go.opentelemetry.io/otel/trace":      "flywheelotel's spans",
	"go.yaml.in/yaml/v3":                  "the CLI's config file",
	"modernc.org/sqlite":                  "internal/modernctest, which runs the runtime's writes on a second SQLite driver",
}

// TestDirectDependenciesAreAllowlisted holds go.mod's direct requirements to
// directDependencies: a module nobody listed fails, and so does an entry go.mod
// no longer requires. The pre-commit tidy check keeps go.mod's direct
// requirements the modules some package or test imports, under any build tag.
func TestDirectDependenciesAreAllowlisted(t *testing.T) {
	t.Parallel()
	out, err := exec.CommandContext(t.Context(), "go", "mod", "edit", "-json").Output()
	require.NoError(t, err)
	var mod struct {
		Require []struct {
			Path     string
			Indirect bool
		}
	}
	require.NoError(t, json.Unmarshal(out, &mod))
	required := map[string]bool{}
	for _, req := range mod.Require {
		if req.Indirect {
			continue
		}
		required[req.Path] = true
		assert.NotEmpty(t, directDependencies[req.Path],
			"go.mod requires %s, which directDependencies does not list with a reason", req.Path)
	}
	for path := range directDependencies {
		assert.True(t, required[path], "directDependencies lists %s, which go.mod does not require directly", path)
	}
}
