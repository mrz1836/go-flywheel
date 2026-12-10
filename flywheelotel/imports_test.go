package flywheelotel

import (
	"os/exec"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestPackageImportsOnlyTheOpenTelemetryAPI proves the package builds against
// OpenTelemetry's API alone: no SDK and no exporter is among its dependencies,
// so the host chooses both, and their versions.
func TestPackageImportsOnlyTheOpenTelemetryAPI(t *testing.T) {
	t.Parallel()
	out, err := exec.CommandContext(t.Context(), "go", "list", "-deps", "-f", "{{.ImportPath}}", ".").Output()
	require.NoError(t, err)
	var api, beyond []string
	for pkg := range strings.Lines(string(out)) {
		pkg = strings.TrimSpace(pkg)
		switch {
		case strings.HasPrefix(pkg, "go.opentelemetry.io/otel/sdk"),
			strings.HasPrefix(pkg, "go.opentelemetry.io/otel/exporters"):
			beyond = append(beyond, pkg)
		case strings.HasPrefix(pkg, "go.opentelemetry.io/"):
			api = append(api, pkg)
		}
	}
	require.NotEmpty(t, api, "the package uses the OpenTelemetry API")
	require.Empty(t, beyond, "the package depends on no SDK or exporter")
}
