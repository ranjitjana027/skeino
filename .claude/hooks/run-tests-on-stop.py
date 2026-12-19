#!/usr/bin/env python3
"""Stop hook: don't let a turn end with a broken test suite.

When the working tree has uncommitted code or environment tooling changes,
run the full pytest suite with coverage before either agent is allowed to
stop. On failure, exit 2 so the failure output is fed back and the turn
continues until the suite is green.

Loop guard: each consecutive block bumps a marker-file counter; after
``MAX_BLOCKS`` consecutive red runs the hook lets the turn end (so an
unfixable failure can be reported to the user instead of looping forever).
A green run resets the counter. When the guard gives up, it still reports the
final failure (with the test output tail) as a non-blocking system message.

Which tree: the Stop payload's ``cwd`` when it lies in a worktree of this
repository (same common git dir), else the checkout this script lives in.
Desktop worktree sessions run the main checkout's copy of this hook with
``CLAUDE_PROJECT_DIR`` at the main checkout; only ``cwd`` names the worktree.
"""

import json
import os
import subprocess
import sys
from pathlib import Path

PROJECT_DIR = Path(__file__).resolve().parents[2]
# Codex passes ``--agent codex`` so each agent keeps its own retry counter.
MARKER_NAME = (
    ".codex-stop-test-blocks"
    if sys.argv[1:3] == ["--agent", "codex"]
    else ".stop-test-blocks"
)
RETRY_MARKER = Path(__file__).resolve().parent / MARKER_NAME
MAX_BLOCKS = 3


def _git_dirs(directory: Path) -> "tuple[Path, Path] | None":
    """Physical (toplevel, common git dir) of ``directory``'s repository.

    ``None`` when ``directory`` is not inside a git repository; any other git
    failure raises, so the caller fails closed.
    """
    env = os.environ.copy()
    env["LC_ALL"] = "C"  # match git's "not a git repository" untranslated
    result = subprocess.run(
        ["git", "rev-parse", "--show-toplevel", "--git-common-dir"],
        cwd=directory,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode:
        if "not a git repository" in result.stderr:
            return None
        raise RuntimeError(result.stderr.strip() or f"git exited {result.returncode}")
    lines = result.stdout.splitlines()
    if len(lines) != 2:
        raise RuntimeError(f"unexpected git rev-parse output: {result.stdout!r}")
    # The common dir may be relative to ``directory``. Resolving both is the
    # physical-path comparison the settings command makes with
    # ``cd "$d" && pwd -P``, without --path-format (git >= 2.31) or CDPATH.
    return (
        Path(lines[0]).resolve(strict=True),
        (directory / lines[1]).resolve(strict=True),
    )


def _tree_to_validate(payload: object) -> Path:
    """The payload ``cwd``'s worktree if it shares this repository, else ours."""
    cwd = payload.get("cwd") if isinstance(payload, dict) else None
    if not isinstance(cwd, str) or not cwd:
        return PROJECT_DIR
    directory = Path(cwd)
    if not directory.is_absolute() or not directory.is_dir():
        return PROJECT_DIR
    edited = _git_dirs(directory)
    if edited is None:
        return PROJECT_DIR  # not a repository: nothing of ours to validate
    project = _git_dirs(PROJECT_DIR)
    if project is None or project[1] != edited[1]:
        return PROJECT_DIR  # another repository: never run its code
    return edited[0]


def _touched_code_paths(tree: Path) -> bool:
    """Detect staged, unstaged, and untracked code or environment tooling."""
    result = subprocess.run(
        # --untracked-files=all lists files inside brand-new directories too.
        ["git", "status", "--porcelain", "--untracked-files=all"],
        cwd=tree,
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode:
        raise RuntimeError(result.stderr.strip() or f"git exited {result.returncode}")
    for line in result.stdout.splitlines():
        # Porcelain format: ``XY path`` (or ``XY old -> new`` for renames).
        # Check both sides so moving a file out of src/ or tests/ still counts.
        for part in line[3:].split(" -> "):
            path = part.strip().strip('"')
            if (
                path.endswith(".py")
                and path.startswith(("src/", "tests/"))
                or path.startswith(("scripts/", ".claude/hooks/"))
                or path
                in {
                    "pyproject.toml",
                    "poetry.lock",
                    "poetry.toml",
                    ".claude/settings.json",
                    ".codex/hooks.json",
                }
            ):
                return True
    return False


def _consecutive_blocks() -> int:
    try:
        return int(RETRY_MARKER.read_text())
    except (OSError, ValueError):
        return 0


def main() -> None:
    payload: object = None
    try:
        payload = json.load(sys.stdin)
    except (json.JSONDecodeError, ValueError):
        pass  # An unusable payload falls back to this checkout.

    tree = PROJECT_DIR
    try:
        tree = _tree_to_validate(payload)
        touched = _touched_code_paths(tree)
    except (OSError, RuntimeError) as exc:
        # Fail closed, but through the retry budget below: a persistent git
        # failure must not block every stop forever.
        _block_or_give_up(
            subprocess.CompletedProcess(
                args=["git", "status"],
                returncode=1,
                stdout="",
                stderr=(
                    f"Cannot inspect worktree changes: {exc}\n"
                    f"Check that `git status` works in {tree}.\n"
                ),
            )
        )
        return
    if not touched:
        RETRY_MARKER.unlink(missing_ok=True)
        return

    # Clear inherited Python/Poetry overrides and use local tools for subprocesses.
    env = os.environ.copy()
    for key in ("PYTHONPATH", "PYTHONHOME", "CONDA_PREFIX", "POETRY_ACTIVE"):
        env.pop(key, None)
    env["VIRTUAL_ENV"] = str(tree / ".venv")
    env["PATH"] = str(tree / ".venv/bin") + os.pathsep + env.get("PATH", "")
    python = tree / ".venv" / "bin" / "python"
    try:
        if (tree / ".venv").is_symlink():
            raise OSError("Refusing a symlinked .venv")
        result = subprocess.run(
            [str(python), str(tree / "scripts/check_dev_env.py")],
            cwd=tree,
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )
        if result.returncode:
            result.stderr += (
                f"\nRun sh scripts/setup-dev.sh python3.13 in {tree}.\n"
            )
        else:
            result = subprocess.run(
                [str(python), "-m", "pytest", "--cov", "-q", "-x"],
                cwd=tree,
                env=env,
                capture_output=True,
                text=True,
                check=False,
            )
    except OSError as exc:
        result = subprocess.CompletedProcess(
            args=[str(python)],
            returncode=1,
            stdout="",
            stderr=(
                f"Cannot run this worktree's tests: {exc}\n"
                f"Run sh scripts/setup-dev.sh python3.13 in {tree}.\n"
            ),
        )
    if result.returncode == 0:
        RETRY_MARKER.unlink(missing_ok=True)
        return
    _block_or_give_up(result)


def _block_or_give_up(result: "subprocess.CompletedProcess[str]") -> None:
    """Block the stop (exit 2), or let it through after ``MAX_BLOCKS``."""
    blocks = _consecutive_blocks() + 1
    tail = "\n".join((result.stdout + result.stderr).splitlines()[-40:])
    if blocks >= MAX_BLOCKS:
        # Give up blocking: let the turn end so the failure gets reported to
        # the user rather than burning attempts forever, but say so.
        RETRY_MARKER.unlink(missing_ok=True)
        print(
            json.dumps(
                {
                    "systemMessage": (
                        "Worktree validation is still failing after "
                        f"{MAX_BLOCKS - 1} blocked attempts; the stop guard "
                        "gave up. Report this failure.\n\n" + tail
                    )
                }
            )
        )
        return
    RETRY_MARKER.write_text(str(blocks))

    print(
        "Stop blocked: worktree validation failed after your changes "
        f"(attempt {blocks}/{MAX_BLOCKS}). Fix the regression before "
        "finishing the turn, or revert the offending change.\n\n" + tail,
        file=sys.stderr,
    )
    sys.exit(2)


if __name__ == "__main__":
    main()
