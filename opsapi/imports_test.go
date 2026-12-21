package opsapi

import (
	"os/exec"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestPackageImportsOnlyTheStandardLibrary proves the package is built only on
// the standard library and the root package's public API: never internal/, so
// every route is a public read, and never a driver or another module, so
// mounting it adds no dependency.
func TestPackageImportsOnlyTheStandardLibrary(t *testing.T) {
	t.Parallel()
	out, err := exec.CommandContext(t.Context(), "go", "list", "-f", `{{join .Imports "\n"}}`, ".").Output()
	require.NoError(t, err)
	var imports, beyond []string
	for pkg := range strings.Lines(string(out)) {
		pkg = strings.TrimSpace(pkg)
		if pkg == "" {
			continue
		}
		imports = append(imports, pkg)
		first, _, _ := strings.Cut(pkg, "/")
		if pkg != "github.com/mrz1836/go-flywheel" && strings.Contains(first, ".") {
			beyond = append(beyond, pkg)
		}
	}
	require.Contains(t, imports, "github.com/mrz1836/go-flywheel", "the package reads through the root package")
	assert.Empty(t, beyond, "imports beyond the standard library and the root package")
}
