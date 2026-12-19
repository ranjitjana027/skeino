"""Run the literal hook commands from ``.claude/settings.json`` in a shell.

The hook scripts are unit-tested elsewhere; these tests pin how the settings
commands *find* them. Claude Code runs a hook in the session's current
directory, which can sit outside the repository or inside another one, so the
command must anchor on the project and fail with a clear message when the
script is missing rather than letting ``python3`` exit 2 (which Claude Code
treats as "block").
"""

import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest

SETTINGS = Path(__file__).resolve().parents[2] / ".claude" / "settings.json"

# (event, script, exit status when the script cannot be found)
HOOKS = [
    # The edit gate fails closed: no gate, no edit.
    ("PreToolUse", "protect-files.py", 2),
    # The stop guard fails loudly but does not block forever.
    ("Stop", "run-tests-on-stop.py", 1),
]


def _command(event: str) -> str:
    settings = json.loads(SETTINGS.read_text())
    (entry,) = settings["hooks"][event]
    (hook,) = entry["hooks"]
    return str(hook["command"])


def _project(root: Path, script: str, label: str) -> Path:
    """A git repository whose hook script records that it ran, and its stdin."""
    hooks = root / ".claude" / "hooks"
    hooks.mkdir(parents=True)
    (hooks / script).write_text(
        "import pathlib, sys\n"
        f"pathlib.Path({str(root / 'ran')!r}).write_text("
        f"{label!r} + ':' + sys.stdin.read())\n"
    )
    subprocess.run(["git", "init", "-q", str(root)], check=True)
    return root


def _run(
    event: str,
    cwd: Path,
    project_dir: Path | None,
    ceiling: Path,
    path_prefix: Path | None = None,
    cdpath: Path | None = None,
) -> subprocess.CompletedProcess[str]:
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
    env.pop("CLAUDE_PROJECT_DIR", None)
    env.pop("CDPATH", None)
    if cdpath is not None:
        env["CDPATH"] = str(cdpath)
    # Keep ``git rev-parse`` from walking up into a repository above tmp_path.
    env["GIT_CEILING_DIRECTORIES"] = str(ceiling)
    if project_dir is not None:
        env["CLAUDE_PROJECT_DIR"] = str(project_dir)
    if path_prefix is not None:
        env["PATH"] = f"{path_prefix}{os.pathsep}{env['PATH']}"
    return subprocess.run(
        ["sh", "-c", _command(event)],
        cwd=cwd,
        env=env,
        input='{"payload": 1}',
        capture_output=True,
        text=True,
        check=False,
    )


@pytest.mark.parametrize(("event", "script", "missing_exit"), HOOKS)
def test_hook_uses_project_dir_from_outside_any_repo(
    tmp_path: Path, event: str, script: str, missing_exit: int
) -> None:
    project = _project(tmp_path / "project", script, "project")
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    result = _run(event, elsewhere, project, tmp_path)
    assert result.returncode == 0, result.stderr
    assert (project / "ran").read_text() == 'project:{"payload": 1}'


@pytest.mark.parametrize(("event", "script", "missing_exit"), HOOKS)
def test_hook_ignores_other_repository_in_cwd(
    tmp_path: Path, event: str, script: str, missing_exit: int
) -> None:
    project = _project(tmp_path / "project", script, "project")
    other = _project(tmp_path / "other", script, "other")
    result = _run(event, other, project, tmp_path)
    assert result.returncode == 0, result.stderr
    assert (project / "ran").read_text().startswith("project:")
    assert not (other / "ran").exists()


@pytest.mark.parametrize(
    ("event", "script", "expected"),
    [
        # The edit gate is a security control: always the project copy, never
        # the copy in the worktree being edited.
        ("PreToolUse", "protect-files.py", "project"),
        # The stop guard must validate the worktree being edited.
        ("Stop", "run-tests-on-stop.py", "worktree"),
    ],
)
def test_hook_choice_in_linked_worktree_of_the_project(
    tmp_path: Path, event: str, script: str, expected: str
) -> None:
    # A session that started in the main checkout and moved into a linked
    # worktree (Claude Code keeps CLAUDE_PROJECT_DIR at the main checkout).
    project = _project(tmp_path / "project", script, "project")
    git = ["git", "-C", str(project), "-c", "user.name=t", "-c", "user.email=t@t"]
    subprocess.run([*git, "add", "-A"], check=True)
    subprocess.run([*git, "commit", "-qm", "init"], check=True)
    worktree = tmp_path / "worktree"
    subprocess.run([*git, "worktree", "add", "-q", str(worktree)], check=True)
    (worktree / ".claude" / "hooks" / script).write_text(
        "import pathlib, sys\n"
        f"pathlib.Path({str(worktree / 'ran')!r}).write_text("
        "'worktree:' + sys.stdin.read())\n"
    )
    result = _run(event, worktree / ".claude", project, tmp_path)
    assert result.returncode == 0, result.stderr
    other = "project" if expected == "worktree" else "worktree"
    ran = {"project": project / "ran", "worktree": worktree / "ran"}
    assert ran[expected].read_text().startswith(f"{expected}:")
    assert not ran[other].exists()


def test_stop_hook_never_runs_another_repository_on_old_git(tmp_path: Path) -> None:
    # git < 2.31 has no --path-format: it echoes the unknown option and prints a
    # relative common dir, so two unrelated repositories looked identical.
    script = "run-tests-on-stop.py"
    project = _project(tmp_path / "project", script, "project")
    other = _project(tmp_path / "other", script, "other")
    tools = tmp_path / "tools"
    tools.mkdir()
    real_git = shutil.which("git")
    assert real_git
    shim = tools / "git"
    shim.write_text(
        "#!/bin/sh\n"
        'for a in "$@"; do case $a in --path-format=*)\n'
        '  printf "%s\\n" "$a"; exec ' + real_git + " rev-parse --git-common-dir;;\n"
        "esac; done\n"
        f'exec {real_git} "$@"\n'
    )
    shim.chmod(0o755)
    result = _run("Stop", other, project, tmp_path, path_prefix=tools)
    assert result.returncode == 0, result.stderr
    assert (project / "ran").read_text().startswith("project:")
    assert not (other / "ran").exists()


def test_stop_hook_ignores_exported_cdpath(tmp_path: Path) -> None:
    # `cd .git` consults CDPATH first; a decoy repository on it made two
    # unrelated repositories resolve to the same common dir.
    script = "run-tests-on-stop.py"
    project = _project(tmp_path / "project", script, "project")
    other = _project(tmp_path / "other", script, "other")
    decoy = tmp_path / "decoy"
    subprocess.run(["git", "init", "-q", str(decoy)], check=True)
    result = _run("Stop", other, project, tmp_path, cdpath=decoy)
    assert result.returncode == 0, result.stderr
    assert (project / "ran").read_text().startswith("project:")
    assert not (other / "ran").exists()


@pytest.mark.parametrize(("event", "script", "missing_exit"), HOOKS)
def test_hook_uses_non_git_project_dir_from_outside_any_repo(
    tmp_path: Path, event: str, script: str, missing_exit: int
) -> None:
    # An exported tree (no .git) still supplies its own hooks.
    project = _project(tmp_path / "project", script, "project")
    shutil.rmtree(project / ".git")
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    result = _run(event, elsewhere, project, tmp_path)
    assert result.returncode == 0, result.stderr
    assert (project / "ran").read_text().startswith("project:")


@pytest.mark.parametrize(("event", "script", "missing_exit"), HOOKS)
def test_hook_falls_back_to_git_toplevel(
    tmp_path: Path, event: str, script: str, missing_exit: int
) -> None:
    project = _project(tmp_path / "project", script, "project")
    subdir = project / "src"
    subdir.mkdir()
    result = _run(event, subdir, None, tmp_path)
    assert result.returncode == 0, result.stderr
    assert (project / "ran").read_text().startswith("project:")


@pytest.mark.parametrize(("event", "script", "missing_exit"), HOOKS)
def test_hook_reports_missing_script_clearly(
    tmp_path: Path, event: str, script: str, missing_exit: int
) -> None:
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    result = _run(event, elsewhere, None, tmp_path)
    assert result.returncode == missing_exit
    assert script in result.stderr
    assert "not found" in result.stderr
    assert "can't open file" not in result.stderr
