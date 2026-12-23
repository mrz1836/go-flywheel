package flywheel_test

import (
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// docsIndex is the page that lists all of the documentation.
const docsIndex = "docs/README.md"

// markdownLink matches the target of an inline Markdown link.
var markdownLink = regexp.MustCompile(`\]\(([^)\s]+)\)`)

// linkedPaths returns the repository paths the page at pagePath links to, with
// their anchors dropped. Links to other sites, and within the page, are left out.
func linkedPaths(t *testing.T, pagePath string) map[string]bool {
	t.Helper()
	page, err := os.ReadFile(pagePath) //nolint:gosec // a path a test in this package names
	require.NoError(t, err)
	paths := map[string]bool{}
	for _, m := range markdownLink.FindAllStringSubmatch(string(page), -1) {
		target, _, _ := strings.Cut(m[1], "#")
		if target == "" || strings.Contains(target, "://") || strings.HasPrefix(target, "mailto:") {
			continue
		}
		paths[path.Join(path.Dir(pagePath), target)] = true
	}
	require.NotEmpty(t, paths, "%s links to pages", pagePath)
	return paths
}

// documentationPages returns every page under docs/ but the index, and the
// README of every package and command that has one.
func documentationPages(t *testing.T) []string {
	t.Helper()
	var pages []string
	require.NoError(t, filepath.WalkDir("docs", func(file string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if file = filepath.ToSlash(file); !d.IsDir() && path.Ext(file) == ".md" && file != docsIndex {
			pages = append(pages, file)
		}
		return nil
	}))
	for _, pattern := range []string{"[a-z]*/README.md", "[a-z]*/[a-z]*/README.md"} {
		readmes, err := filepath.Glob(pattern)
		require.NoError(t, err)
		for _, readme := range readmes {
			// plans/ is a local directory that is never committed.
			if readme = filepath.ToSlash(readme); !strings.HasPrefix(readme, "docs/") && !strings.HasPrefix(readme, "plans/") {
				pages = append(pages, readme)
			}
		}
	}
	return pages
}

// TestDocsIndexLinksEveryPage holds docs/README.md to the pages that exist, in
// both directions: a page nobody can find from the index fails, and so does a
// link to a page that was moved or deleted.
func TestDocsIndexLinksEveryPage(t *testing.T) {
	t.Parallel()
	linked := linkedPaths(t, docsIndex)

	pages := documentationPages(t)
	for _, known := range []string{"docs/RUNBOOK.md", "docs/guides/schema-setup.md", "cmd/flywheel/README.md", "flywheelotel/README.md"} {
		require.Contains(t, pages, known, "the search for pages finds the ones known to exist")
	}
	for _, page := range pages {
		assert.True(t, linked[page], "%s has no link to %s: add it under the task it helps with", docsIndex, page)
	}
	for target := range linked {
		_, err := os.Stat(target)
		assert.NoError(t, err, "%s links to %s, which does not exist", docsIndex, target)
	}
}

// TestReadmeLinksEveryGuide holds the README's guide table to docs/guides.
func TestReadmeLinksEveryGuide(t *testing.T) {
	t.Parallel()
	linked := linkedPaths(t, "README.md")
	guides, err := filepath.Glob("docs/guides/*.md")
	require.NoError(t, err)
	require.NotEmpty(t, guides)
	for _, guide := range guides {
		assert.True(t, linked[filepath.ToSlash(guide)], "the README's guide table has no link to %s", guide)
	}
}
