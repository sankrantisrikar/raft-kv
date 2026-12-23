package raft

import (
	"go/ast"
	"go/importer"
	"go/parser"
	"go/token"
	"go/types"
	"path/filepath"
	"strings"
	"testing"
)

// The simulation is only as deterministic as the core. This test reads the source and
// refuses anything that could make two runs differ.
func TestCoreIsPure(t *testing.T) {
	allowed := map[string]bool{`"fmt"`: true, `"slices"`: true}
	fset := token.NewFileSet()
	names, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	var files []*ast.File
	for _, name := range names {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, name, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		files = append(files, file)
	}
	if len(files) < 4 {
		t.Fatalf("only %d source files found", len(files))
	}
	info := &types.Info{Types: map[ast.Expr]types.TypeAndValue{}}
	conf := types.Config{Importer: importer.ForCompiler(fset, "source", nil)}
	if _, err := conf.Check("raft", fset, files, info); err != nil {
		t.Fatal(err)
	}
	for _, file := range files {
		for _, imp := range file.Imports {
			if !allowed[imp.Path.Value] {
				t.Errorf("%s: import of %s", fset.Position(imp.Pos()), imp.Path.Value)
			}
		}
		for _, d := range file.Decls {
			if g, ok := d.(*ast.GenDecl); ok && g.Tok == token.VAR {
				t.Errorf("%s: package-level variable", fset.Position(g.Pos()))
			}
		}
		ast.Inspect(file, func(n ast.Node) bool {
			switch n := n.(type) {
			case *ast.GoStmt, *ast.SelectStmt, *ast.SendStmt, *ast.ChanType:
				t.Errorf("%s: goroutines and channels are not allowed", fset.Position(n.Pos()))
			case *ast.RangeStmt:
				if _, isMap := info.Types[n.X].Type.Underlying().(*types.Map); isMap {
					t.Errorf("%s: loop over a map", fset.Position(n.Pos()))
				}
			}
			return true
		})
	}
}
