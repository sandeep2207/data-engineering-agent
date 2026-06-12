"""
Validator — AST-based syntax validation for generated Python code.
"""

import ast


def validate_syntax(code: str) -> dict:
    """Validate Python code using AST parsing."""
    try:
        tree = ast.parse(code)
        functions = [n.name for n in ast.walk(tree) if isinstance(n, ast.FunctionDef)]
        classes = [n.name for n in ast.walk(tree) if isinstance(n, ast.ClassDef)]
        imports = [
            ast.unparse(n) for n in ast.walk(tree)
            if isinstance(n, (ast.Import, ast.ImportFrom))
        ]
        return {
            "valid": True,
            "functions": functions,
            "classes": classes,
            "imports": imports,
            "lines": len(code.splitlines()),
        }
    except SyntaxError as e:
        return {
            "valid": False,
            "error": str(e),
            "line": e.lineno,
            "text": e.text,
        }
