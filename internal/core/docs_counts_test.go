package core

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// schemaSetupDoc is the schema-setup guide these tests hold to the code.
const schemaSetupDoc = "../../docs/guides/schema-setup.md"

// numberWords spells the counts the guide writes out in words.
//
//nolint:gochecknoglobals // a fixed lookup table
var numberWords = []string{
	"zero", "one", "two", "three", "four", "five", "six", "seven", "eight", "nine", "ten",
	"eleven", "twelve", "thirteen", "fourteen", "fifteen", "sixteen", "seventeen", "eighteen", "nineteen", "twenty",
	"twenty-one", "twenty-two", "twenty-three", "twenty-four", "twenty-five",
}

// schemaSetupGuide returns the whole schema-setup guide, with its line breaks
// folded into single spaces so a phrase reads the same wherever the text wraps.
// It fails when the page, or a section the counts are stated in, is gone.
func schemaSetupGuide(t *testing.T) string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Clean(schemaSetupDoc))
	require.NoError(t, err)
	doc := string(raw)
	for _, heading := range []string{"# Schema setup", "## Pick exactly one install path", "## Host-owned"} {
		require.True(t, strings.Contains("\n"+doc, "\n"+heading+"\n"), "%s carries the section %q", schemaSetupDoc, heading)
	}
	return strings.Join(strings.Fields(doc), " ")
}

// spelled returns n as the guide writes it.
func spelled(t *testing.T, n int) string {
	t.Helper()
	require.Less(t, n, len(numberWords), "extend numberWords to spell %d", n)
	return numberWords[n]
}

// TestSchemaGuideNamesEveryRuntimeTable pins the schema-setup guide to the tables
// the schema files create: it counts them and names each one, so a host that
// excludes the runtime's tables from its migration tool by name excludes all of
// them.
func TestSchemaGuideNamesEveryRuntimeTable(t *testing.T) {
	t.Parallel()
	guide := schemaSetupGuide(t)

	tables := runtimeTables()
	count := spelled(t, len(tables))
	assert.True(t, strings.Contains(guide, "owns "+count+" tables"),
		"the guide says it owns %s tables, the count the schema files create", count)
	for _, table := range tables {
		assert.True(t, strings.Contains(guide, "`"+table+"`"), "the guide names %s", table)
	}
	for _, word := range numberWords {
		if word == count {
			continue
		}
		for _, pattern := range []string{`\b` + word + ` tables\b`, `\ball ` + word + `\b`} {
			assert.False(t, regexp.MustCompile(pattern).MatchString(guide),
				"the guide gives no other table count (%q)", pattern)
		}
	}
}

// TestSchemaGuideCountsTheRuntimeIndexes pins the guide's index sentence to IndexSet:
// the total, the number that are correctness-bearing, and each of their names.
func TestSchemaGuideCountsTheRuntimeIndexes(t *testing.T) {
	t.Parallel()
	guide := schemaSetupGuide(t)

	set, err := IndexSet("postgres")
	require.NoError(t, err)
	var correctness []string
	for _, idx := range set {
		if idx.Kind == IndexCorrectness {
			correctness = append(correctness, idx.Name)
		}
	}
	sentence := spelled(t, len(set)) + " indexes, and " + spelled(t, len(correctness)) + " of them are correctness-bearing"
	assert.True(t, strings.Contains(guide, sentence),
		"the guide says %q, IndexSet's count and how many of them carry a guarantee", sentence)
	for _, name := range correctness {
		assert.True(t, strings.Contains(guide, "`"+name+"`"), "the guide names the correctness-bearing %s", name)
	}
}
