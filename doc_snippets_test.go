package flywheel_test

import (
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// requireSnippetsCompiled checks that the marked Go blocks of the page at
// pagePath and the snippet regions of the test file at sourcePath are the same
// snippets, block for region, in both directions.
func requireSnippetsCompiled(t *testing.T, pagePath, sourcePath string) {
	t.Helper()
	page, err := os.ReadFile(pagePath) //nolint:gosec // a path a test in this package names
	require.NoError(t, err)
	source, err := os.ReadFile(sourcePath) //nolint:gosec // a path a test in this package names
	require.NoError(t, err)

	documented := guideSnippets(t, string(page))
	compiled := sourceSnippets(t, string(source))
	require.NotEmpty(t, compiled)
	require.Equal(t, sortedKeys(compiled), sortedKeys(documented),
		"%s's marked blocks and %s's regions name the same snippets", pagePath, sourcePath)
	for name, code := range compiled {
		assert.Equal(t, code, documented[name], "snippet %s: the block in %s differs from the code compiled in %s", name, pagePath, sourcePath)
	}
}

// guideSnippets returns the Go block after each `<!-- snippet:NAME -->` marker
// in a page, by name.
func guideSnippets(t *testing.T, page string) map[string]string {
	t.Helper()
	const open, fence = "<!-- snippet:", "```go\n"
	snippets := map[string]string{}
	for rest := page; ; {
		at := strings.Index(rest, open)
		if at < 0 {
			return snippets
		}
		rest = rest[at+len(open):]
		name, after, ok := strings.Cut(rest, " -->\n")
		require.True(t, ok, "a snippet marker closes with ` -->` on its own line")
		require.True(t, strings.HasPrefix(after, fence), "snippet %s: the marker is followed by a Go block", name)
		body, _, ok := strings.Cut(after[len(fence):], "```")
		require.True(t, ok, "snippet %s: the Go block is closed", name)
		require.NotContains(t, snippets, name, "snippet %s is marked twice", name)
		snippets[name] = body
		rest = after
	}
}

// sourceSnippets returns each `// snippet:NAME` … `// end snippet` region of
// a test file, by name, with one level of indentation removed and tabs read as
// four spaces.
func sourceSnippets(t *testing.T, source string) map[string]string {
	t.Helper()
	snippets := map[string]string{}
	var (
		name string
		body strings.Builder
	)
	for line := range strings.Lines(source) {
		trimmed := strings.TrimSpace(line)
		switch {
		case name == "":
			if n, ok := strings.CutPrefix(trimmed, "// snippet:"); ok {
				name = n
			}
		case trimmed == "// end snippet":
			require.NotContains(t, snippets, name, "snippet %s is defined twice", name)
			snippets[name] = body.String()
			name = ""
			body.Reset()
		default:
			line = strings.TrimPrefix(line, "\t")
			body.WriteString(strings.ReplaceAll(line, "\t", "    "))
		}
	}
	require.Empty(t, name, "snippet %s has no `// end snippet`", name)
	return snippets
}

// sortedKeys returns m's keys in order.
func sortedKeys(m map[string]string) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}
