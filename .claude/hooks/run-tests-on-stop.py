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


def _touched_code_paths() -> bool:
    """Detect staged, unstaged, and untracked code or environment tooling."""
    result = subprocess.run(
        # --untracked-files=all lists files inside brand-new directories too.
        ["git", "status", "--porcelain", "--untracked-files=all"],
        cwd=PROJECT_DIR,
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
    try:
        json.load(sys.stdin)
    except (json.JSONDecodeError, ValueError):
        pass  # Payload is informational here; never break stopping over it.

    try:
        touched = _touched_code_paths()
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
                    f"Check that `git status` works in {PROJECT_DIR}.\n"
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
    env["VIRTUAL_ENV"] = str(PROJECT_DIR / ".venv")
    env["PATH"] = str(PROJECT_DIR / ".venv/bin") + os.pathsep + env.get("PATH", "")
    python = PROJECT_DIR / ".venv" / "bin" / "python"
    try:
        if (PROJECT_DIR / ".venv").is_symlink():
            raise OSError("Refusing a symlinked .venv")
        result = subprocess.run(
            [str(python), str(PROJECT_DIR / "scripts/check_dev_env.py")],
            cwd=PROJECT_DIR,
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )
        if result.returncode:
            result.stderr += (
                "\nRun sh scripts/setup-dev.sh python3.13 in this worktree.\n"
            )
        else:
            result = subprocess.run(
                [str(python), "-m", "pytest", "--cov", "-q", "-x"],
                cwd=PROJECT_DIR,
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
                "Run sh scripts/setup-dev.sh python3.13 in this worktree.\n"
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
