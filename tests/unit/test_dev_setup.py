"""Verify that worktree setup cannot install into a foreign environment."""

import os
import shutil
import subprocess
import sys
from pathlib import Path


def _copy_setup(tmp_path: Path) -> Path:
    scripts = tmp_path / "scripts"
    scripts.mkdir()
    source = Path(__file__).resolve().parents[2] / "scripts/setup-dev.sh"
    return Path(shutil.copy(source, scripts))


def test_setup_refuses_symlinked_environment(tmp_path: Path) -> None:
    setup = _copy_setup(tmp_path)
    foreign = tmp_path / "foreign"
    foreign.mkdir()
    sentinel = foreign / "untouched"
    sentinel.write_text("other agent")
    (tmp_path / ".venv").symlink_to(foreign, target_is_directory=True)
    result = subprocess.run(
        ["sh", str(setup)], capture_output=True, text=True, check=False
    )
    assert result.returncode == 1
    assert "Refusing a symlinked .venv" in result.stderr
    assert sentinel.read_text() == "other agent"


def test_setup_installs_only_into_local_environment(tmp_path: Path) -> None:
    setup = _copy_setup(tmp_path)
    tools = tmp_path / "tools"
    tools.mkdir()
    poetry = tools / "poetry"
    # Stop at the install boundary: no network or dependency installation.
    poetry.write_text(
        "#!/bin/sh\n"
        'printf "%s\\n" "$VIRTUAL_ENV" "${PYTHONPATH-unset}" '
        '"${PYTHONHOME-unset}" "${CONDA_PREFIX-unset}" "$@"\n'
        "exit 12\n"
    )
    poetry.chmod(0o755)
    env = os.environ.copy()
    env.update(
        PATH=f"{tools}{os.pathsep}{env['PATH']}",
        VIRTUAL_ENV="/foreign/.venv",
        CONDA_PREFIX="/foreign/conda",
        PYTHONPATH="/foreign/src",
        PYTHONHOME="/foreign/python",
    )
    result = subprocess.run(
        ["sh", str(setup), sys.executable, "--with", "redis"],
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
