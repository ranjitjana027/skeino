#!/bin/sh
# Bootstrap only this worktree; never reinstall into another agent's environment.
set -eu
cd "$(dirname "$0")/.."
unset VIRTUAL_ENV CONDA_PREFIX PYTHONHOME PYTHONPATH POETRY_ACTIVE
export POETRY_VIRTUALENVS_IN_PROJECT=true
export POETRY_VIRTUALENVS_CREATE=true

setup_python="${1:-python3.13}"
if [ "$#" -gt 0 ]; then
    shift
fi
if [ -L .venv ]; then
    echo "Refusing a symlinked .venv; each worktree needs its own environment." >&2
    exit 1
fi
if [ ! -d .venv ]; then
    "$setup_python" -m venv .venv
fi
# Explicit activation also overrides Poetry's cached environment selection.
export VIRTUAL_ENV="$PWD/.venv"
poetry install --all-extras "$@"
poetry run python - <<'PY'
import pathlib
import sys

import skeino

root = pathlib.Path.cwd()
if pathlib.Path(sys.prefix).resolve() != root / ".venv":
    raise SystemExit(f"Wrong virtualenv: {sys.prefix}")
if pathlib.Path(skeino.__file__).resolve() != root / "src/skeino/__init__.py":
    raise SystemExit(f"Wrong skeino checkout: {skeino.__file__}")
print(f"Ready: {sys.prefix}\nImports: {skeino.__file__}")
PY
