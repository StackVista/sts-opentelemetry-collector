package internal

import (
	"strings"

	"github.com/google/cel-go/common/ast"
	"github.com/google/cel-go/common/operators"
)

const (
	indexFuncName = "_[_]"
	inFuncName    = "@in"
	// varsReferenceRoot root identifier used for user-defined variables (e.g. `vars.serverName`).
	varsReferenceRoot = "vars"
)

type Reference struct {
	Root string   // e.g., "resource"
	Path []string // e.g., ["attributes", "service.name"]
}

type ExpressionAstWalker struct {
	References map[string]Reference
	Literals   []interface{}
	// macro variables in scope, which are not references
	bound map[string]int
}

func NewExpressionAstWalker() *ExpressionAstWalker {
	return &ExpressionAstWalker{
		References: make(map[string]Reference),
		Literals:   make([]interface{}, 0),
		bound:      make(map[string]int),
	}
}

// Key Helper to create a unique Key for a reference
func (r Reference) Key() string {
	return r.Root + "." + strings.Join(r.Path, ".")
}

// Update addReference to use the map
func (w *ExpressionAstWalker) addReference(ref Reference) {
	w.References[ref.Key()] = ref
}

// GetReferences returns deduplicated references as a slice
func (w *ExpressionAstWalker) GetReferences() []Reference {
	refs := make([]Reference, 0, len(w.References))
	for _, ref := range w.References {
		refs = append(refs, ref)
	}
	return refs
}

// GetVarReferences returns the set of variable names referenced as `vars.<name>` in the walked AST.
// Only the first path segment is used (e.g. `vars.serverName.field` contributes "serverName").
func (w *ExpressionAstWalker) GetVarReferences() map[string]struct{} {
	names := make(map[string]struct{})
	for _, ref := range w.References {
		if ref.Root == varsReferenceRoot && len(ref.Path) > 0 {
			names[ref.Path[0]] = struct{}{}
		}
	}
	return names
}

func (w *ExpressionAstWalker) Walk(expr ast.Expr) {
	w.walk(expr, false)
}

// walk recursively traverses the CEL AST and collects attribute references.
func (w *ExpressionAstWalker) walk(expr ast.Expr, insideIndex bool) {
	if expr == nil {
		return
	}

	switch expr.Kind() {
	case ast.IdentKind:
		// Identifiers at the root of a select or index are handled there; this one is read whole.
		if name := expr.AsIdent(); w.bound[name] == 0 {
			w.addReference(Reference{Root: name})
		}

	case ast.SelectKind:
		if !insideIndex {
			// Record simple select references like vars.namespace.
			// Do not record bare map objects like *.attributes (handled by index '@in' cases).
			if root, path, _ := extractRootAndPath(expr); root != "" && len(path) > 0 {
				w.addReference(Reference{Root: root, Path: path})
			}
		}
		if sel := expr.AsSelect(); sel.Operand().Kind() != ast.IdentKind {
			w.walk(sel.Operand(), insideIndex)
		}

	case ast.CallKind:
		call := expr.AsCall()

		// Handle nested index or 'in' operations within the path
		if isKeyedAccess(call.FunctionName()) {
			w.walkBinaryOpCall(call)
			return
		}

		if call.Target() != nil {
			w.walk(call.Target(), false)
		}
		for _, arg := range call.Args() {
			w.walk(arg, false)
		}

	case ast.ListKind:
		list := expr.AsList()
		for _, elem := range list.Elements() {
			w.walk(elem, false)
		}

	case ast.MapKind:
		mapExpr := expr.AsMap()
		for _, entry := range mapExpr.Entries() {
			w.walkEntry(entry, false)
		}

	case ast.StructKind:
		structExpr := expr.AsStruct()
		for _, field := range structExpr.Fields() {
			w.walkEntry(field, false)
		}

	case ast.ComprehensionKind:
		comp := expr.AsComprehension()
		w.walk(comp.IterRange(), false)
		w.walk(comp.AccuInit(), false)
		names := []string{comp.IterVar(), comp.IterVar2(), comp.AccuVar()}
		for _, name := range names {
			w.bound[name]++
		}
		w.walk(comp.LoopCondition(), false)
		w.walk(comp.LoopStep(), false)
		w.walk(comp.Result(), false)
		for _, name := range names {
			w.bound[name]--
		}

	case ast.LiteralKind:
		lit := expr.AsLiteral()
		w.Literals = append(w.Literals, lit.Value())

	case ast.UnspecifiedExprKind:
		// Ignore
	}
}

func (w *ExpressionAstWalker) walkEntry(entry ast.EntryExpr, insideIndex bool) {
	switch entry.Kind() {
	case ast.MapEntryKind:
		mapEntry := entry.AsMapEntry()
		w.walk(mapEntry.Key(), insideIndex)
		w.walk(mapEntry.Value(), insideIndex)

	case ast.StructFieldKind:
		structField := entry.AsStructField()
		// Only traverse the field value; the field name is not part of attribute paths we collect here.
		w.walk(structField.Value(), insideIndex)
	case ast.UnspecifiedEntryExprKind:
		// Ignore
	}
}

// extractRootAndPath walks backwards through a select / index chain to determine the
// root identifier (e.g., "resource", "span", "datapoint") and the field path from that root.
// For example:
//
//	datapoint.attributes               -> ("datapoint", ["attributes"])
//	resource.attributes["service.name"] -> ("resource", ["attributes", "service.name"])
//	a.b.c                              -> ("a", ["b", "c"])
//
// computed is true when the chain contains an index with a non-literal key; the path then ends at the
// container that key indexes into.
func extractRootAndPath(expr ast.Expr) (string, []string, bool) {
	path := make([]string, 0, 4)

	for expr != nil {
		switch expr.Kind() {
		case ast.SelectKind:
			sel := expr.AsSelect()
			// Prepend the field name to preserve order from root to leaf
			// We'll build by appending and reverse once at the end to avoid O(n^2) copies
			path = append(path, sel.FieldName())
			expr = sel.Operand()

		case ast.IdentKind:
			// Reverse the path to get root->leaf order because we collected from leaf to root
			for i, j := 0, len(path)-1; i < j; i, j = i+1, j-1 {
				path[i], path[j] = path[j], path[i]
			}
			return expr.AsIdent(), path, false

		case ast.CallKind:
			call := expr.AsCall()

			// Handle nested index or 'in' operations within the path
			if isKeyedAccess(call.FunctionName()) {
				return extractPathFromBinaryOp(call)
			}

			// Fallback: attempt to continue on target if present
			if call.Target() != nil {
				expr = call.Target()
				continue
			}
			return "", nil, false

		default:
			return "", nil, false
		}
	}
	return "", nil, false
}

func (w *ExpressionAstWalker) walkBinaryOpCall(call ast.CallExpr) {
	target, keyExpr := getTargetAndKeyExprForBinaryOp(call)

	if target == nil || keyExpr == nil {
		return
	}

	// Traverse children for completeness
	if target.Kind() != ast.IdentKind {
		w.walk(target, true)
	}
	w.walk(keyExpr, false)

	// Compute the concrete root and path from the target select chain
	tRoot, tPath, computed := extractRootAndPath(target)
	if tRoot == "" {
		return
	}
	if lit, ok := stringLiteral(keyExpr); ok && !computed {
		w.addReference(Reference{Root: tRoot, Path: append(tPath, lit)})
		return
	}
	// A computed key can select any entry, so the whole container has to be hashed.
	w.addReference(Reference{Root: tRoot, Path: tPath})
}

func extractPathFromBinaryOp(call ast.CallExpr) (string, []string, bool) {
	target, keyExpr := getTargetAndKeyExprForBinaryOp(call)

	if target == nil || keyExpr == nil {
		return "", nil, false
	}

	// Compute the concrete root and path from the target select chain
	tRoot, tPath, computed := extractRootAndPath(target)
	if computed {
		return tRoot, tPath, true
	}
	if s, ok := stringLiteral(keyExpr); ok {
		return tRoot, append(tPath, s), false
	}
	return tRoot, tPath, true
}

func stringLiteral(expr ast.Expr) (string, bool) {
	if expr.Kind() != ast.LiteralKind {
		return "", false
	}
	s, ok := expr.AsLiteral().Value().(string)
	return s, ok
}

func isKeyedAccess(function string) bool {
	switch function {
	case indexFuncName, inFuncName, operators.OptIndex, operators.OptSelect:
		return true
	}
	return false
}

func getTargetAndKeyExprForBinaryOp(call ast.CallExpr) (ast.Expr, ast.Expr) {
	var target, keyExpr ast.Expr

	switch call.FunctionName() {
	case indexFuncName, operators.OptIndex, operators.OptSelect:
		// target[Key], target[?Key] or target.?Key
		if len(call.Args()) == 2 {
			target = call.Args()[0]
			keyExpr = call.Args()[1]
		}
	case inFuncName:
		// Key in target
		if len(call.Args()) == 2 {
			keyExpr = call.Args()[0]
			target = call.Args()[1]
		}
	default:
		return nil, nil
	}

	return target, keyExpr
}
