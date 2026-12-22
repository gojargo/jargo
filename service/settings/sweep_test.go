package settings_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

// TestEverySettingIsTaggedAcrossTheModule checks every settings field declared
// in the module carries a settings name. A setting is merged, listed and sent
// by that name, so a field declared without one would be skipped by all of
// them without a word.
func TestEverySettingIsTaggedAcrossTheModule(t *testing.T) {
	t.Parallel()

	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(root, "go.mod")); err != nil {
		t.Fatalf("module root not found at %s: %v", root, err)
	}
	fset := token.NewFileSet()
	checked := 0
	err = filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if name := d.Name(); name != "." && (strings.HasPrefix(name, ".") || name == "testdata") {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		file, err := parser.ParseFile(fset, path, nil, parser.SkipObjectResolution)
		if err != nil {
			return err
		}
		ast.Inspect(file, func(n ast.Node) bool {
			st, ok := n.(*ast.StructType)
			if !ok {
				return true
			}
			for _, field := range st.Fields.List {
				if !isOpt(field.Type) {
					continue
				}
				checked++
				name := ""
				if field.Tag != nil {
					name = reflect.StructTag(strings.Trim(field.Tag.Value, "`")).Get("settings")
				}
				if name == "" || name == "-" {
					t.Errorf("%s: a settings field has no settings name", fset.Position(field.Pos()))
				}
			}
			return true
		})
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if checked == 0 {
		t.Fatal("no settings field found: the walk did not reach the module")
	}
}

// isOpt reports whether expr names a settings Opt type: Opt[T] inside this
// package, settings.Opt[T] outside it.
func isOpt(expr ast.Expr) bool {
	idx, ok := expr.(*ast.IndexExpr)
	if !ok {
		return false
	}
	switch x := idx.X.(type) {
	case *ast.Ident:
		return x.Name == "Opt"
	case *ast.SelectorExpr:
		pkg, ok := x.X.(*ast.Ident)
		return ok && pkg.Name == "settings" && x.Sel.Name == "Opt"
	default:
		return false
	}
}
