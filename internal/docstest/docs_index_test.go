package docstest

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

// guideLink matches the first link in a guide's footer that names the next page.
var guideLink = regexp.MustCompile(`\n\*\*Next: \[[^\]]+\]\(([^)]+)\)\*\* · \[All documentation\]\(\.\./README\.md\)`)

// TestGuidesLeadToTheNext walks the "Next" links from the first guide the README
// lists, and expects every guide in the README's order, then the runbook.
func TestGuidesLeadToTheNext(t *testing.T) {
	t.Parallel()
	readme, err := os.ReadFile("README.md")
	require.NoError(t, err)
	_, list, ok := strings.Cut(string(readme), "\n## Guides\n")
	require.True(t, ok, "the README has a Guides section")
	var order []string
	for _, m := range markdownLink.FindAllStringSubmatch(list, -1) {
		if strings.HasPrefix(m[1], "docs/guides/") {
			order = append(order, m[1])
		}
	}
	require.NotEmpty(t, order)
	for i, guide := range order {
		want := "docs/RUNBOOK.md"
		if i+1 < len(order) {
			want = order[i+1]
		}
		page, err := os.ReadFile(guide) //nolint:gosec // a page the README links to
		require.NoError(t, err)
		next := guideLink.FindSubmatch(page)
		if assert.NotNil(t, next, "%s has no link to the next guide", guide) {
			assert.Equal(t, want, path.Join("docs/guides", string(next[1])), "%s leads out of the README's order", guide)
		}
	}
}

// generatedPages are written by a tool, which would drop a header added by hand.
var generatedPages = map[string]bool{"docs/benchmarks/soak-1h-local.md": true, "docs/benchmarks/limits-soak-30m.md": true}

// TestPagesOpenWithTheLogo expects every page to start with the logo, linked to
// the README, with an image for each theme that exists.
func TestPagesOpenWithTheLogo(t *testing.T) {
	t.Parallel()
	attribute := regexp.MustCompile(`(?:href|src|srcset)="([^"]+)"`)
	want := []string{"README.md", ".github/IMAGES/logo-dark.svg", ".github/IMAGES/logo-light.svg"}
	for _, target := range want {
		require.FileExists(t, target)
	}
	for _, page := range append(documentationPages(t), docsIndex) {
		if generatedPages[page] {
			continue
		}
		raw, err := os.ReadFile(page) //nolint:gosec // a page found under the repository
		require.NoError(t, err)
		header, _, ok := strings.Cut(string(raw), "\n\n# ")
		if !assert.True(t, ok, "%s has nothing above its title", page) {
			continue
		}
		var got []string
		for _, m := range attribute.FindAllStringSubmatch(header, -1) {
			got = append(got, path.Join(path.Dir(page), m[1]))
		}
		assert.Equal(t, want, got, "%s: the logo above the title", page)
	}
}
