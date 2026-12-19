"""Build small, offline environments for contributor tooling tests."""

import pathlib
import shutil
import sys
import venv


def copy_dev_scripts(root: pathlib.Path) -> pathlib.Path:
    """Copy setup and validation scripts into a temporary project."""
    scripts = root / "scripts"
    scripts.mkdir(parents=True)
    source = pathlib.Path(__file__).resolve().parents[1] / "scripts"
    for name in ("setup-dev.sh", "check_dev_env.py"):
        shutil.copy(source / name, scripts)
    return scripts / "setup-dev.sh"


def make_dev_environment(
    root: pathlib.Path, import_root: pathlib.Path | None = None
) -> pathlib.Path:
    """Create a pip-free venv with an editable stub package and fake test runner."""
    venv.EnvBuilder(with_pip=False).create(root / ".venv")
    site = (
        root
        / ".venv/lib"
        / f"python{sys.version_info.major}.{sys.version_info.minor}"
        / "site-packages"
    )
    package = (import_root if import_root is not None else root) / "src/skeino"
    # A linked worktree already has the committed package; reuse it.
    package.mkdir(parents=True, exist_ok=True)
    (package / "__init__.py").write_text("")
    (site / "skeino.pth").write_text(str(package.parent) + "\n")
    pytest = site / "pytest"
    pytest.mkdir()
    (pytest / "__init__.py").write_text("")
    # Records the directory pytest ran in, so tests can pin the tree.
    (pytest / "__main__.py").write_text(
        "import os, pathlib\n"
        f"pathlib.Path({str(root / 'pytest-ran')!r}).write_text(os.getcwd())\n"
    )
    return root / ".venv/bin/python"
