package internal

import (
	"github.com/google/cel-go/cel"
	"github.com/google/cel-go/common/ast"
)

func celValidators() cel.EnvOption {
	return cel.ASTValidators(unsupportedFunctionValidator{})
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
