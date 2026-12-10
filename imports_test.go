package flywheel_test

import (
	"os/exec"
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
