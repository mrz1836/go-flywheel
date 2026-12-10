package flywheel_test

import (
	"os/exec"
	"slices"
	"strings"
	"testing"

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
	"github.com/glebarez/sqlite",
	"github.com/glebarez/go-sqlite",
	"modernc.org/sqlite",
	"gorm.io/driver/sqlite",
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
