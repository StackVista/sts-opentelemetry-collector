package internal

import (
	"github.com/google/cel-go/cel"
	"github.com/google/cel-go/common/ast"
	"github.com/google/cel-go/common/operators"
	"github.com/google/cel-go/common/types"
)

func celValidators() cel.EnvOption {
	return cel.ASTValidators(
		unsupportedFunctionValidator{}, varsAccessValidator{}, macroVariableValidator{}, tagFunctionReceiverValidator{},
	)
}

// Rejects functions that the platform's cel-java does not offer or that behave differently there.
type unsupportedFunctionValidator struct{}

func (unsupportedFunctionValidator) Name() string {
	return "sts.unsupportedFunction"
}

func (unsupportedFunctionValidator) Validate(_ *cel.Env, _ cel.ValidatorConfig, a *ast.AST, iss *cel.Issues) {
	unsupportedFunctions := []struct{ function, message string }{
		{"format", "format() is not supported, use string concatenation with string()"},
		{
			"optional.ofNonZeroValue",
			"optional.ofNonZeroValue is not supported, use a condition with optional.of() and optional.none()",
		},
	}
	root := ast.NavigateAST(a)
	for _, unsupported := range unsupportedFunctions {
		for _, call := range ast.MatchDescendants(root, ast.FunctionMatcher(unsupported.function)) {
			iss.ReportErrorAtID(call.ID(), "%s", unsupported.message)
		}
	}
}

// tags.contains and tags.singleValue take a map<string, list<string>> as on the platform. They are declared on
// map<string, dyn> because cel-go checks a declared map type at evaluation against one arbitrary entry, which made
// maps with mixed values fail at random; this check rejects what the platform's declaration rejects instead.
type tagFunctionReceiverValidator struct{}

func (tagFunctionReceiverValidator) Name() string {
	return "sts.tagFunctionReceiver"
}

func (tagFunctionReceiverValidator) Validate(_ *cel.Env, _ cel.ValidatorConfig, a *ast.AST, iss *cel.Issues) {
	root := ast.NavigateAST(a)
	for _, function := range []string{"contains", "singleValue"} {
		for _, call := range ast.MatchDescendants(root, ast.FunctionMatcher(function)) {
			if !call.AsCall().IsMemberFunction() {
				continue
			}
			receiver := a.GetType(call.AsCall().Target().ID())
			if receiver.Kind() == types.MapKind && !isTagValuesType(receiver.Parameters()[1]) {
				iss.ReportErrorAtID(call.ID(), "%s needs a map<string, list<string>>, got %s", function, receiver)
			}
		}
	}
}

func isTagValuesType(t *types.Type) bool {
	if t.Kind() == types.DynKind {
		return true
	}
	if t.Kind() != types.ListKind {
		return false
	}
	element := t.Parameters()[0].Kind()
	return element == types.DynKind || element == types.StringKind
}

// Rejects reading vars other than by a literal name. DELETE and span lookup only evaluate the variables an
// expression names, so a computed name, or vars passed as a whole, would see different values than CREATE.
type varsAccessValidator struct{}

func (varsAccessValidator) Name() string {
	return "sts.varsAccess"
}

func (varsAccessValidator) Validate(_ *cel.Env, _ cel.ValidatorConfig, a *ast.AST, iss *cel.Issues) {
	isVars := func(e ast.NavigableExpr) bool {
		return e.Kind() == ast.IdentKind && e.AsIdent() == varsReferenceRoot
	}
	for _, ident := range ast.MatchDescendants(ast.NavigateAST(a), isVars) {
		if !isLiteralVarsAccess(ident) {
			iss.ReportErrorAtID(ident.ID(), "vars can only be read by a literal name, such as vars.name or vars['name']")
		}
	}
}

func isLiteralVarsAccess(ident ast.NavigableExpr) bool {
	parent, ok := ident.Parent()
	if !ok {
		return false
	}
	if parent.Kind() == ast.SelectKind {
		return true
	}
	if parent.Kind() != ast.CallKind || len(parent.AsCall().Args()) != 2 {
		return false
	}
	call := parent.AsCall()
	args := call.Args()
	switch call.FunctionName() {
	case operators.Index, operators.OptIndex, operators.OptSelect:
		_, literal := stringLiteral(args[1])
		return args[0].ID() == ident.ID() && literal
	case operators.In:
		_, literal := stringLiteral(args[0])
		return args[1].ID() == ident.ID() && literal
	}
	return false
}

// Rejects macro variables named like a variable of the context. Inside such a macro, `.name` reads the context
// variable as an identifier with a leading dot, which the reference walkers miss, so DELETE could evaluate other
// variables than CREATE.
type macroVariableValidator struct{}

func (macroVariableValidator) Name() string {
	return "sts.macroVariable"
}

func (macroVariableValidator) Validate(env *cel.Env, _ cel.ValidatorConfig, a *ast.AST, iss *cel.Issues) {
	declared := make(map[string]bool)
	for _, variable := range env.Variables() {
		declared[variable.Name()] = true
	}
	for _, comprehension := range ast.MatchDescendants(ast.NavigateAST(a), ast.KindMatcher(ast.ComprehensionKind)) {
		c := comprehension.AsComprehension()
		for _, name := range []string{c.IterVar(), c.IterVar2(), c.AccuVar()} {
			if declared[name] {
				iss.ReportErrorAtID(comprehension.ID(), "%s is a variable of this context and cannot name a macro variable", name)
			}
		}
	}
}
