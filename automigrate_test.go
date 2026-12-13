package flywheel_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestOnlyTestsCallAutoMigrate holds the schema to its SQL files: no Go file of
// the module outside a test, under any build tag, calls GORM's AutoMigrate, so
// every table the runtime, the CLI, the examples or the load harness creates
// comes from the schema files and their expected catalogs. A test may still call
// it, to hold the row structs GORM writes through to those files.
func TestOnlyTestsCallAutoMigrate(t *testing.T) {
	t.Parallel()
	fset := token.NewFileSet()
	var calls, files []string
	err := filepath.WalkDir(".", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			// Hidden directories (.git, editor and tool state) and testdata hold
			// no code of the module.
			if path != "." && (strings.HasPrefix(d.Name(), ".") || d.Name() == "testdata" || d.Name() == "vendor") {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		// ParseFile reads build constraints as comments, so a file behind any
		// tag is checked too.
		f, err := parser.ParseFile(fset, path, nil, parser.SkipObjectResolution)
		if err != nil {
			return err
		}
		files = append(files, path)
		ast.Inspect(f, func(n ast.Node) bool {
			if call, ok := n.(*ast.CallExpr); ok {
				if sel, ok := call.Fun.(*ast.SelectorExpr); ok && sel.Sel.Name == "AutoMigrate" {
					calls = append(calls, fset.Position(call.Pos()).String())
				}
			}
			return true
		})
		return nil
	})
	require.NoError(t, err)
	require.Contains(t, files, filepath.Join("loadtest", "schema.go"), "the walk reaches files behind a build tag")
	assert.Empty(t, calls, "AutoMigrate outside a test; build the tables from the schema files instead")
}
