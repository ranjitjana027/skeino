"""Verify setup's install boundary and final environment checks offline."""

import os
import shlex
import subprocess
import sys
from pathlib import Path

import pytest

from tests import dev_env


@pytest.fixture
def setup_project(tmp_path: Path) -> tuple[Path, dict[str, str]]:
    setup = dev_env.copy_dev_scripts(tmp_path)
    tools = tmp_path / "tools"
    tools.mkdir()
    poetry = tools / "poetry"
    poetry.write_text(
        "#!/bin/sh\n"
        'case "$1" in\n'
        'install) printf "%s\\n" "$VIRTUAL_ENV" "${PYTHONPATH-unset}" '
        '"${PYTHONHOME-unset}" "${CONDA_PREFIX-unset}" "$@"; '
        'exit "${SETUP_INSTALL_EXIT:-0}" ;;\n'
        'run) shift 2; exec "${SETUP_RUN_PYTHON:-$VIRTUAL_ENV/bin/python}" "$@" ;;\n'
        "*) exit 99 ;;\n"
        "esac\n"
    )
    poetry.chmod(0o755)
    # Keep creation fast and offline while exercising setup's creation branch.
    python = tools / "setup-python"
    python.write_text(
        f'#!/bin/sh\nexec {shlex.quote(sys.executable)} -m venv --without-pip "$3"\n'
    )
    python.chmod(0o755)
    env = os.environ.copy()
    env.update(
        PATH=f"{tools}{os.pathsep}{env['PATH']}",
        VIRTUAL_ENV="/foreign/.venv",
        CONDA_PREFIX="/foreign/conda",
        PYTHONPATH="/foreign/src",
        PYTHONHOME="/foreign/python",
    )
    return setup, env


def test_setup_refuses_symlinked_environment(
    tmp_path: Path, setup_project: tuple[Path, dict[str, str]]
) -> None:
    setup, env = setup_project
    foreign = tmp_path / "foreign"
    foreign.mkdir()
    sentinel = foreign / "untouched"
    sentinel.write_text("other agent")
    (tmp_path / ".venv").symlink_to(foreign, target_is_directory=True)
    result = subprocess.run(
        ["sh", str(setup)], env=env, capture_output=True, text=True, check=False
    )
    assert result.returncode == 1
    assert "Refusing a symlinked .venv" in result.stderr
    assert not result.stdout
    assert sentinel.read_text() == "other agent"


def test_setup_installs_only_into_local_environment(
    tmp_path: Path, setup_project: tuple[Path, dict[str, str]]
) -> None:
    setup, env = setup_project
    env["SETUP_INSTALL_EXIT"] = "12"
    result = subprocess.run(
        ["sh", str(setup), "setup-python", "--with", "redis"],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 12, result.stderr
    assert (tmp_path / ".venv/pyvenv.cfg").is_file()
    assert result.stdout.splitlines() == [
        str(tmp_path / ".venv"),
        "unset",
        "unset",
        "unset",
        "install",
        "--all-extras",
        "--with",
        "redis",
    ]


@pytest.mark.parametrize("foreign_import", [False, True])
def test_setup_checks_final_import_path(
    tmp_path: Path, setup_project: tuple[Path, dict[str, str]], foreign_import: bool
) -> None:
    setup, env = setup_project
    dev_env.make_dev_environment(
        tmp_path, tmp_path / "foreign" if foreign_import else None
    )
    result = subprocess.run(
        ["sh", str(setup), "--with", "redis"],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert "--with\nredis" in result.stdout
    if foreign_import:
        assert result.returncode != 0
        assert "Wrong skeino checkout" in result.stderr
        assert "Ready:" not in result.stdout
    else:
        assert result.returncode == 0, result.stderr
        assert f"Ready: {tmp_path / '.venv'}" in result.stdout
        assert f"Imports: {tmp_path / 'src/skeino/__init__.py'}" in result.stdout


def test_setup_checks_final_interpreter_path(
    tmp_path: Path, setup_project: tuple[Path, dict[str, str]]
) -> None:
    setup, env = setup_project
    dev_env.make_dev_environment(tmp_path)
    env["SETUP_RUN_PYTHON"] = sys.executable
    result = subprocess.run(
        ["sh", str(setup)], env=env, capture_output=True, text=True, check=False
    )
    assert result.returncode != 0
    assert "Wrong virtualenv" in result.stderr
    assert "Ready:" not in result.stdout


def test_setup_rejects_incomplete_environment(
    tmp_path: Path, setup_project: tuple[Path, dict[str, str]]
) -> None:
    setup, env = setup_project
    (tmp_path / ".venv").mkdir()
    result = subprocess.run(
        ["sh", str(setup)], env=env, capture_output=True, text=True, check=False
    )
    assert result.returncode != 0
    assert "Incomplete .venv" in result.stderr
    assert not result.stdout
