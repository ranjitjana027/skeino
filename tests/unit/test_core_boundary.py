"""Core packages must not import a web framework (#187).

skeino's core (ops, persistence, streaming, schemas, serialization) is meant
to run under any HTTP framework; only ``api/`` and ``app.py`` may import
fastapi or starlette. This guard parses each core module's source and fails
on any such import.
"""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

SRC = Path(__file__).resolve().parents[2] / "src" / "skeino"

CORE = ["ops", "persistence", "streaming", "schemas", "serialization"]


FRAMEWORKS = {"fastapi", "starlette"}


def framework_imports(path: Path) -> list[str]:
    """Return ``"<file>:<line> <module>"`` for each fastapi/starlette import under *path*.

    Parses source with ``ast`` so comments and strings never match; compares the
    top-level module name exactly so lookalikes (``fastapi_utils``) don't either.
    Relative imports (``from .x import y``) are local and skipped.
    """
    found: list[str] = []
    for file in sorted(path.rglob("*.py")):
        tree = ast.parse(file.read_text(), filename=str(file))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                names = [alias.name for alias in node.names]
            elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
                names = [node.module]
            else:
                continue
            found.extend(
                f"{file}:{node.lineno} {name}"
                for name in names
                if name.split(".")[0] in FRAMEWORKS
            )
    return found


def test_helper_detects_planted_import(tmp_path: Path) -> None:
    (tmp_path / "x.py").write_text(
        "from starlette.responses import JSONResponse\nimport fastapi\n"
    )
    assert len(framework_imports(tmp_path)) == 2


def test_helper_ignores_lookalikes(tmp_path: Path) -> None:
    (tmp_path / "x.py").write_text(
        "import fastapi_utils_like\n# import fastapi\ns = 'from fastapi import X'\n"
    )
    assert framework_imports(tmp_path) == []


# ops/persistence still import fastapi today: strict xfail, removed by Tasks 3 and 4.
DIRTY = {"persistence": "Task 3", "ops": "Task 4"}


@pytest.mark.parametrize(
    "pkg",
    [
        pytest.param(
            p,
            marks=pytest.mark.xfail(
                strict=True, reason=f"#187: {DIRTY[p]} removes fastapi imports"
            ),
        )
        if p in DIRTY
        else p
        for p in CORE
    ],
)
def test_core_package_has_no_framework_import(pkg: str) -> None:
    assert framework_imports(SRC / pkg) == []
