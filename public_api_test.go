package flywheel_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"go/importer"
	"go/token"
	"go/types"
	"io"
	"os"
	"os/exec"
	"sort"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// gormExempt names the library packages whose exported API may still mention
// GORM, each with the reason. Every other library package in the module must
// not.
//
//nolint:gochecknoglobals // shared expectation fixture
var gormExempt = map[string]string{
	"github.com/mrz1836/go-flywheel/flywheeltest": "its fixtures still hand GORM handles to tests",
	"github.com/mrz1836/go-flywheel/internal/stmthook": "it still installs its statement hook on a GORM handle, " +
		"for tests",
}

// TestNoPublicSymbolMentionsGORM walks the exported API of every library
// package in the module, as the compiler sees it, and fails on any type from a
// package under gorm.io/: in a function's signature, a variable's type, a
// struct's exported fields (promoted ones included), an interface's methods, a
// named type's method set, or the members of the type an alias names. The
// public API takes an Executor; a GORM handle reaches it only once its caller
// wraps it.
func TestNoPublicSymbolMentionsGORM(t *testing.T) {
	t.Parallel()
	pkgs, imp := loadModuleExports(t)
	require.NotEmpty(t, pkgs)

	var found []string
	for _, path := range pkgs {
		if _, exempt := gormExempt[path]; exempt {
			continue
		}
		pkg, err := imp.Import(path)
		require.NoError(t, err, "load %s", path)
		found = append(found, gormMentions(pkg)...)
	}
	sort.Strings(found)
	require.Empty(t, found, "exported identifiers whose types name a GORM package")
}

// listedPackage is the part of `go list -json` output loadModuleExports reads.
type listedPackage struct {
	ImportPath string
	Export     string
	Name       string
	DepOnly    bool
	Module     *struct{ Path string }
}

// loadModuleExports compiles the module's packages and their dependencies for
// their export data, and returns the import paths of the module's library
// packages (every non-main package the module itself provides) with an
// importer that reads that export data.
func loadModuleExports(t *testing.T) ([]string, types.Importer) {
	t.Helper()
	cmd := exec.Command("go", "list", "-deps", "-export",
		"-json=ImportPath,Export,Name,DepOnly,Module", "./...")
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	require.NoError(t, err, "go list: %s", stderr.String())

	exports := map[string]string{}
	var library []string
	dec := json.NewDecoder(bytes.NewReader(out))
	for {
		var p listedPackage
		if err := dec.Decode(&p); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			require.NoError(t, err, "decode go list output")
		}
		exports[p.ImportPath] = p.Export
		if !p.DepOnly && p.Module != nil && p.Name != "main" {
			library = append(library, p.ImportPath)
		}
	}
	imp := importer.ForCompiler(token.NewFileSet(), "gc", func(path string) (io.ReadCloser, error) {
		file := exports[path]
		if file == "" {
			return nil, fmt.Errorf("no export data for %s", path)
		}
		return os.Open(file) //nolint:gosec // a path go list reported, under the build cache
	})
	return library, imp
}

// gormMentions lists each exported identifier of pkg whose type names a GORM
// package, one line per identifier, field or method.
func gormMentions(pkg *types.Package) []string {
	qual := func(other *types.Package) string { return other.Name() }
	var out []string
	report := func(name string, typ types.Type) {
		out = append(out, pkg.Path()+"."+name+": "+types.TypeString(typ, qual))
	}
	scope := pkg.Scope()
	for _, name := range scope.Names() {
		obj := scope.Lookup(name)
		if !obj.Exported() {
			continue
		}
		switch o := obj.(type) {
		case *types.Func, *types.Var, *types.Const:
			if namesGORM(o.Type()) {
				report(name, o.Type())
			}
		case *types.TypeName:
			typ := types.Unalias(o.Type())
			named, ok := typ.(*types.Named)
			if !ok {
				if namesGORM(typ) {
					report(name, typ)
				}
				continue
			}
			out = append(out, namedTypeMentions(pkg.Path()+"."+name, named, qual)...)
		}
	}
	return out
}

// namedTypeMentions lists the members of a named type that name a GORM
// package: the type itself when it is one, its exported struct fields (through
// embedded structs too), and its exported methods, including those an
// interface declares and those a pointer to it has.
func namedTypeMentions(name string, named *types.Named, qual types.Qualifier) []string {
	var out []string
	if namesGORM(named) {
		return []string{name + ": " + types.TypeString(named, qual)}
	}
	switch u := named.Underlying().(type) {
	case *types.Struct:
		out = append(out, structMentions(name, u, qual, map[*types.Struct]bool{})...)
	case *types.Interface:
		// Its methods are reported with the method set below.
	default:
		if namesGORM(u) {
			out = append(out, name+": "+types.TypeString(u, qual))
		}
	}
	// An interface's methods are its own method set; any other type's
	// exported methods are those a pointer to it has, promoted ones included.
	var recv types.Type = types.NewPointer(named)
	if types.IsInterface(named) {
		recv = named
	}
	mset := types.NewMethodSet(recv)
	for i := range mset.Len() {
		m := mset.At(i).Obj()
		if m.Exported() && namesGORM(m.Type()) {
			out = append(out, name+"."+m.Name()+": "+types.TypeString(m.Type(), qual))
		}
	}
	return out
}

// structMentions lists the exported fields of s that name a GORM package,
// following embedded fields whose own fields are promoted.
func structMentions(name string, s *types.Struct, qual types.Qualifier, seen map[*types.Struct]bool) []string {
	if seen[s] {
		return nil
	}
	seen[s] = true
	var out []string
	for i := range s.NumFields() {
		f := s.Field(i)
		if f.Embedded() {
			typ := f.Type()
			if p, ok := typ.(*types.Pointer); ok {
				typ = p.Elem()
			}
			if inner, ok := types.Unalias(typ).Underlying().(*types.Struct); ok {
				out = append(out, structMentions(name, inner, qual, seen)...)
			}
		}
		if f.Exported() && namesGORM(f.Type()) {
			out = append(out, name+"."+f.Name()+": "+types.TypeString(f.Type(), qual))
		}
	}
	return out
}

// namesGORM reports whether typ is, or is built from, a type declared in a
// package under gorm.io/. It does not look inside the underlying type of a
// named type from elsewhere: that type's own members are reported where it is
// declared.
func namesGORM(typ types.Type) bool {
	switch t := typ.(type) {
	case *types.Named:
		if fromGORM(t.Obj()) {
			return true
		}
		args := t.TypeArgs()
		for i := range args.Len() {
			if namesGORM(args.At(i)) {
				return true
			}
		}
		return false
	case *types.Alias:
		return fromGORM(t.Obj()) || namesGORM(types.Unalias(t))
	case *types.Pointer:
		return namesGORM(t.Elem())
	case *types.Slice:
		return namesGORM(t.Elem())
	case *types.Array:
		return namesGORM(t.Elem())
	case *types.Map:
		return namesGORM(t.Key()) || namesGORM(t.Elem())
	case *types.Chan:
		return namesGORM(t.Elem())
	case *types.Signature:
		return namesGORM(t.Params()) || namesGORM(t.Results())
	case *types.Tuple:
		for i := range t.Len() {
			if namesGORM(t.At(i).Type()) {
				return true
			}
		}
		return false
	case *types.Struct:
		for i := range t.NumFields() {
			if namesGORM(t.Field(i).Type()) {
				return true
			}
		}
		return false
	case *types.Interface:
		for i := range t.NumMethods() {
			if namesGORM(t.Method(i).Type()) {
				return true
			}
		}
		return false
	}
	return false
}

// fromGORM reports whether obj is declared in a package under gorm.io/.
func fromGORM(obj types.Object) bool {
	return obj.Pkg() != nil && strings.HasPrefix(obj.Pkg().Path(), "gorm.io/")
}
