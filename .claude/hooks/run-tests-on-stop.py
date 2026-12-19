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

Which tree: the registered worktree of this repository (``git worktree
list``) that holds the Stop payload's ``cwd``, else the checkout this script
lives in. Each worktree keeps its own counter in its git dir.
Desktop worktree sessions run the main checkout's copy of this hook with
``CLAUDE_PROJECT_DIR`` at the main checkout; only ``cwd`` names the worktree.
"""

import json
import os
import subprocess
import sys
from pathlib import Path
from typing import NamedTuple

PROJECT_DIR = Path(__file__).resolve().parents[2]
# Codex passes ``--agent codex`` so each agent keeps its own retry counter.
MARKER_NAME = (
    ".codex-stop-test-blocks"
    if sys.argv[1:3] == ["--agent", "codex"]
    else ".stop-test-blocks"
)
RETRY_MARKER = Path(__file__).resolve().parent / MARKER_NAME
MAX_BLOCKS = 3


class _Target(NamedTuple):
    """The tree to validate and the file holding its consecutive-block count."""

    tree: Path
    marker: Path


def _git(args: "list[str]", cwd: Path) -> str:
    result = subprocess.run(
        ["git", *args], cwd=cwd, capture_output=True, text=True, check=False
    )
    if result.returncode:
        raise RuntimeError(result.stderr.strip() or f"git exited {result.returncode}")
    return result.stdout


def _registered_worktrees() -> "list[Path]":
    """Physical paths of this repository's worktrees, as git registers them."""
    out = _git(["worktree", "list", "--porcelain"], PROJECT_DIR)
    return [
        Path(line[len("worktree ") :]).resolve()
        for line in out.splitlines()
        if line.startswith("worktree ")
    ]


def _target(payload: object, inspecting: "list[Path]") -> _Target:
    """The registered worktree holding the payload ``cwd``, else this checkout.

    Git never runs in the payload ``cwd`` itself: it is matched against the
    worktrees this repository registers, so a directory in another repository,
    or one whose ``.git`` file merely points at ours, is never validated (its
    ``.venv`` never runs). Paths compare physically (``resolve``), as the
    settings command does with ``cd "$d" && pwd -P``; no --path-format.
    ``inspecting`` records the directory git last ran in, for error messages.
    """
    ours = _Target(PROJECT_DIR, RETRY_MARKER)
    cwd = payload.get("cwd") if isinstance(payload, dict) else None
    if not isinstance(cwd, str) or not cwd or not Path(cwd).is_absolute():
        return ours
    try:
        directory = Path(cwd).resolve(strict=True)
    except OSError:
        return ours  # gone: nothing to validate there
    inspecting.append(PROJECT_DIR)
    worktrees = _registered_worktrees()
    project = PROJECT_DIR.resolve(strict=True)
    holders = [w for w in worktrees if w == directory or w in directory.parents]
    if not holders:
        return ours  # outside this repository: never run its code
    tree = max(holders, key=lambda w: len(w.parts))  # innermost (nested ones)
    if tree == project:
        return ours
    inspecting.append(tree)
    # The retry count belongs to the tree: every desktop worktree session
    # runs the main checkout's copy of this script.
    gitdir = _git(["rev-parse", "--absolute-git-dir"], tree).strip()
    return _Target(tree, Path(gitdir).resolve(strict=True) / MARKER_NAME)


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


def _consecutive_blocks(marker: Path) -> int:
    try:
        return int(marker.read_text())
    except (OSError, ValueError):
        return 0


def main() -> None:
    payload: object = None
    try:
        payload = json.load(sys.stdin)
    except (json.JSONDecodeError, ValueError):
        pass  # An unusable payload falls back to this checkout.

    inspecting = [PROJECT_DIR]
    target = _Target(PROJECT_DIR, RETRY_MARKER)
    try:
        target = _target(payload, inspecting)
        inspecting.append(target.tree)
        touched = _touched_code_paths(target.tree)
    except (OSError, RuntimeError, ValueError) as exc:
        # Fail closed, but through the retry budget below: a persistent git
        # failure must not block every stop forever.
        _block_or_give_up(
            subprocess.CompletedProcess(
                args=["git", "status"],
                returncode=1,
                stdout="",
                stderr=(
                    f"Cannot inspect worktree changes: {exc}\n"
                    f"Check that `git status` works in {inspecting[-1]}.\n"
                ),
            ),
            target,
        )
        return
    tree = target.tree
    if not touched:
        target.marker.unlink(missing_ok=True)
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
        target.marker.unlink(missing_ok=True)
        return
    _block_or_give_up(result, target)


def _block_or_give_up(
    result: "subprocess.CompletedProcess[str]", target: _Target
) -> None:
    """Block the stop (exit 2), or let it through after ``MAX_BLOCKS``."""
    blocks = _consecutive_blocks(target.marker) + 1
    tail = "\n".join((result.stdout + result.stderr).splitlines()[-40:])
    if blocks >= MAX_BLOCKS:
        # Give up blocking: let the turn end so the failure gets reported to
        # the user rather than burning attempts forever, but say so.
        target.marker.unlink(missing_ok=True)
        print(
            json.dumps(
                {
                    "systemMessage": (
                        f"Validation of {target.tree} is still failing after "
                        f"{MAX_BLOCKS - 1} blocked attempts; the stop guard "
                        "gave up. Report this failure.\n\n" + tail
                    )
                }
            )
        )
        return
    target.marker.write_text(str(blocks))

    print(
        f"Stop blocked: validating {target.tree} failed after your changes "
        f"(attempt {blocks}/{MAX_BLOCKS}). Fix the regression before "
        "finishing the turn, or revert the offending change.\n\n" + tail,
        file=sys.stderr,
    )
    sys.exit(2)


if __name__ == "__main__":
    main()
