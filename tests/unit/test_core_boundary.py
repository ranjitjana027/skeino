"""Core packages must not import a web framework (#187).

skeino's core (the targets in ``CORE``: ops, persistence, streaming, schemas,
serialization, and the framework-free top-level modules ``errors``,
``concurrency``, ``tracing``, ``usage`` and ``config``) is meant to run under
any HTTP framework, so none of it may import fastapi or starlette.
Everything else (``api/``, ``app.py``, ``langgraph_json.py``, ``registry.py``,
``__init__.py``) is the adapter/wiring layer and is not scanned. This guard parses each core module's source and fails
on any such import.
"""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

SRC = Path(__file__).resolve().parents[2] / "src" / "skeino"

# Packages (directories) plus top-level core modules (single files).
CORE = [
    "ops",
    "persistence",
    "streaming",
    "schemas",
    "serialization",
    "errors.py",
    "concurrency.py",
    "tracing.py",
    "usage.py",
    "config.py",
]


FRAMEWORKS = {"fastapi", "starlette"}


def framework_imports(path: Path) -> list[str]:
    """Return ``"<file>:<line> <module>"`` for each fastapi/starlette import in *path*.

    *path* is a package directory (scanned recursively) or a single ``.py`` file.
    Parses source with ``ast`` so comments and strings never match; compares the
    top-level module name exactly so lookalikes (``fastapi_utils``) don't either.
    Relative imports (``from .x import y``) are local and skipped.
    """
    found: list[str] = []
    files = [path] if path.is_file() else sorted(path.rglob("*.py"))
    for file in files:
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


def test_helper_scans_a_single_file(tmp_path: Path) -> None:
    # A file target must be scanned itself, not treated as an empty directory.
    planted = tmp_path / "x.py"
    planted.write_text("import fastapi\n")
    assert len(framework_imports(planted)) == 1


@pytest.mark.parametrize("target", CORE)
def test_core_package_has_no_framework_import(target: str) -> None:
    path = SRC / target
    # A renamed or mistyped target would scan nothing and pass vacuously.
    assert path.exists(), f"core target {path} does not exist"
    assert framework_imports(path) == []
