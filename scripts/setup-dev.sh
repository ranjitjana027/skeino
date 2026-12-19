#!/bin/sh
# Bootstrap only this worktree; never reinstall into another agent's environment.
set -eu
cd "$(dirname "$0")/.."
unset VIRTUAL_ENV CONDA_PREFIX PYTHONHOME PYTHONPATH POETRY_ACTIVE
export POETRY_VIRTUALENVS_IN_PROJECT=true
export POETRY_VIRTUALENVS_CREATE=true

setup_python=python3.13
case "${1-}" in
    ""|-*) ;;
    *) setup_python="$1"; shift ;;
esac
if [ -L .venv ]; then
    echo "Refusing a symlinked .venv; each worktree needs its own environment." >&2
    exit 1
fi
if [ ! -d .venv ]; then
    "$setup_python" -m venv .venv
fi
if [ ! -f .venv/pyvenv.cfg ] || [ ! -x .venv/bin/python ]; then
    echo "Incomplete .venv; repair this worktree's environment before setup." >&2
    exit 1
fi
# Point Poetry at the local environment without activating the caller's shell.
export VIRTUAL_ENV="$PWD/.venv"
poetry install --all-extras "$@"
poetry run python scripts/check_dev_env.py
