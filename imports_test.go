package flywheel_test

import (
	"os/exec"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestCoreImportsNoOpenTelemetry proves this module builds no OpenTelemetry
// package: not in any package, not in any test, under every build tag the
// repository uses. OpenTelemetry support lives in the separate flywheelotel
// module, so a host that does not use it compiles none of it.
func TestCoreImportsNoOpenTelemetry(t *testing.T) {
	t.Parallel()
	out, err := exec.CommandContext(t.Context(), "go", "list", "-deps", "-test",
		"-tags=integration,loadtest", "-f", "{{.ImportPath}}", "./...").Output()
	require.NoError(t, err)
	var otel []string
	for pkg := range strings.Lines(string(out)) {
		if strings.HasPrefix(pkg, "go.opentelemetry.io/") {
			otel = append(otel, strings.TrimSpace(pkg))
		}
	}
	require.Empty(t, otel, "packages this module builds")
}
