package flywheel_test

import (
	"encoding/json"
	"os/exec"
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

// sqliteDrivers are the import paths of the SQLite drivers a host may open a
// database with. Each matches its subpackages too (modernc.org/sqlite/lib).
//
//nolint:gochecknoglobals // shared expectation fixture
var sqliteDrivers = []string{
	"github.com/glebarez/go-sqlite",
	"modernc.org/sqlite",
	"github.com/mattn/go-sqlite3",
	"github.com/ncruces/go-sqlite3",
}

// isSQLiteDriver reports whether pkg is one of sqliteDrivers or inside one.
func isSQLiteDriver(pkg string) bool {
	for _, driver := range sqliteDrivers {
		if pkg == driver || strings.HasPrefix(pkg, driver+"/") {
			return true
		}
	}
	return false
}

// opensSQLite reports whether pkg is one of this module's packages that open a
// SQLite database themselves, and so import a driver: the test kit, the CLI and
// the examples.
func opensSQLite(pkg string) bool {
	return pkg == modulePath+"/flywheeltest" ||
		pkg == modulePath+"/cmd/flywheel" ||
		strings.HasPrefix(pkg, modulePath+"/examples/")
}

// TestCoreImportsNoSQLiteDriver proves a program that uses go-flywheel only with
// PostgreSQL links no SQLite driver: no library package of this module, apart
// from those that open SQLite themselves, depends on one. A host that uses
// SQLite imports the driver it opens the database with.
//
// It reads the default build's non-test imports, which are what a program
// importing these packages compiles, and names every edge into a driver, so a
// failure says which import to remove.
func TestCoreImportsNoSQLiteDriver(t *testing.T) {
	t.Parallel()
	out, err := exec.CommandContext(t.Context(), "go", "list", "-f", "{{.ImportPath}}", "./...").Output()
	require.NoError(t, err)
	var pkgs []string
	for pkg := range strings.Lines(string(out)) {
		if pkg = strings.TrimSpace(pkg); !opensSQLite(pkg) {
			pkgs = append(pkgs, pkg)
		}
	}
	require.Contains(t, pkgs, modulePath, "the root package is checked")
	require.Contains(t, pkgs, modulePath+"/internal/core", "the core is checked")

	args := append([]string{"list", "-deps", "-f", "{{.ImportPath}}{{range .Imports}} {{.}}{{end}}"}, pkgs...)
	out, err = exec.CommandContext(t.Context(), "go", args...).Output()
	require.NoError(t, err)
	var edges []string
	for line := range strings.Lines(string(out)) {
		fields := strings.Fields(line)
		if len(fields) == 0 || isSQLiteDriver(fields[0]) {
			continue
		}
		for _, imp := range fields[1:] {
			if isSQLiteDriver(imp) {
				edges = append(edges, fields[0]+" imports "+imp)
			}
		}
	}
	slices.Sort(edges)
	require.Empty(t, edges, "library packages that link a SQLite driver")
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
	"github.com/jackc/pgx/v5":             "the PostgreSQL driver: pgxexec, the CLI, flywheeltest and the load harness",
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
	"gopkg.in/yaml.v3":                    "the CLI's config file",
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
