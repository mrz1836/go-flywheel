package docstest

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// testDir is where this package's test files are, from the repository's root.
const testDir = "internal/docstest/"

// TestGuideSnippetsCompile holds each guide's marked Go blocks to the test file
// named after it: docs/guides/some-page.md is compiled by guide_some_page_test.go,
// as the runbook is by runbook_test.go. A guide that marks a block without that
// file fails, and so does a file whose guide, or whose guide's markers, are gone.
//
// A block that shows the imports of a file goes in guide_some_page_imports_test.go,
// with the only import declaration there. Beside another one, the formatter would
// merge the two and drop the block's marker.
func TestGuideSnippetsCompile(t *testing.T) {
	t.Parallel()
	pages, err := filepath.Glob("docs/guides/*.md")
	require.NoError(t, err)
	require.NotEmpty(t, pages, "docs/guides holds the guides")
	sources, err := filepath.Glob(testDir + "guide_*_test.go")
	require.NoError(t, err)
	for i, source := range sources {
		sources[i] = filepath.Base(source)
	}

	compiled := map[string]bool{}
	for _, page := range pages {
		slug := strings.TrimSuffix(filepath.Base(page), ".md")
		name := "guide_" + strings.ReplaceAll(slug, "-", "_")
		source, imports := name+"_test.go", name+"_imports_test.go"
		raw, err := os.ReadFile(page) //nolint:gosec // a page the glob above found
		require.NoError(t, err)
		marked := strings.Contains(string(raw), "<!-- snippet:")
		if !marked && !slices.Contains(sources, source) {
			continue
		}
		compiled[source] = true
		files := []string{source}
		if slices.Contains(sources, imports) {
			compiled[imports] = true
			files = append(files, imports)
		}
		t.Run(slug, func(t *testing.T) {
			t.Parallel()
			requireSnippetsCompiled(t, page, files...)
		})
	}
	for _, source := range sources {
		assert.True(t, compiled[source], "%s names no page in docs/guides", source)
	}
}

// requireSnippetsCompiled checks that the marked Go blocks of the page at
// pagePath and the snippet regions of this package's test files are the same
// snippets, block for region, in both directions.
func requireSnippetsCompiled(t *testing.T, pagePath string, files ...string) {
	t.Helper()
	page, err := os.ReadFile(pagePath) //nolint:gosec // a path a test in this package names
	require.NoError(t, err)
	var source strings.Builder
	for _, file := range files {
		text, err := os.ReadFile(testDir + file) //nolint:gosec // a path a test in this package names
		require.NoError(t, err)
		source.Write(text)
	}

	documented := guideSnippets(t, string(page))
	compiled := sourceSnippets(t, source.String())
	require.NotEmpty(t, compiled)
	require.Equal(t, sortedKeys(compiled), sortedKeys(documented),
		"the marked blocks of %s and the regions of %s name the same snippets", pagePath, files)
	for name, code := range compiled {
		assert.Equal(t, code, documented[name], "snippet %s: the block in %s differs from the code compiled in %s", name, pagePath, files)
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
// a test file, by name, with tabs read as four spaces. A region inside a function
// loses one level of indentation. One whose marker is not indented holds whole
// declarations: it keeps its indentation, and loses the blank line gofmt puts
// after the last of them.
func sourceSnippets(t *testing.T, source string) map[string]string {
	t.Helper()
	snippets := map[string]string{}
	var (
		name, indent string
		body         strings.Builder
	)
	for line := range strings.Lines(source) {
		trimmed := strings.TrimSpace(line)
		switch {
		case name == "":
			if n, ok := strings.CutPrefix(trimmed, "// snippet:"); ok {
				name, indent = n, ""
				if strings.HasPrefix(line, "\t") {
					indent = "\t"
				}
			}
		case trimmed == "// end snippet":
			require.NotContains(t, snippets, name, "snippet %s is defined twice", name)
			snippets[name] = strings.TrimRight(body.String(), "\n") + "\n"
			name = ""
			body.Reset()
		default:
			line = strings.TrimPrefix(line, indent)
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
