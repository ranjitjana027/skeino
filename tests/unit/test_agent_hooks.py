"""Tests for the shared Codex / Claude Code hook scripts in ``.claude/hooks/``."""

import importlib.util
import io
import json
import subprocess
from pathlib import Path
from types import ModuleType, SimpleNamespace

import pytest

from tests import dev_env

HOOKS_DIR = Path(__file__).resolve().parents[2] / ".claude" / "hooks"


def _load(name: str) -> ModuleType:
    spec = importlib.util.spec_from_file_location(
        name.replace("-", "_"), HOOKS_DIR / f"{name}.py"
    )
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


protect_files = _load("protect-files")
stop_hook = _load("run-tests-on-stop")


def _patch(*lines: str, eol: str = "\n") -> str:
    return eol.join(["*** Begin Patch", *lines, "*** End Patch"]) + eol


def _run_guard(monkeypatch: pytest.MonkeyPatch, payload: object) -> int:
    """Run protect-files.main() on ``payload``; return its exit status."""
    raw = payload if isinstance(payload, str) else json.dumps(payload)
    monkeypatch.setattr("sys.stdin", io.StringIO(raw))
    try:
        protect_files.main()
    except SystemExit as exc:
        return int(exc.code or 0)
    return 0


@pytest.mark.parametrize(
    "tool_input",
    [
        {"file_path": "poetry.lock"},
        {"file_path": "/repo/.env.production"},
        {"command": _patch("*** Update File: poetry.lock", "@@")},
        {"command": _patch("*** Update File: src/a.py", "*** Move to: poetry.lock")},
        {"command": _patch("*** Add File: .env")},
        # CRLF line endings must not hide the target behind a trailing "\r".
        {"command": _patch("*** Update File: poetry.lock", eol="\r\n")},
        {"command": _patch("*** Delete File: sub/.env", eol="\r\n")},
    ],
)
def test_guard_blocks_protected_targets(
    monkeypatch: pytest.MonkeyPatch, tool_input: dict[str, str]
) -> None:
    assert _run_guard(monkeypatch, {"tool_input": tool_input}) == 2


@pytest.mark.parametrize(
    "tool_input",
    [
        {"file_path": "src/skeino/app.py"},
        {"command": _patch("*** Update File: src/skeino/app.py", "@@")},
        {"command": _patch("*** Update File: docs/poetry.lock.md", eol="\r\n")},
        {"command": "ls -la"},
    ],
)
def test_guard_allows_ordinary_edits(
    monkeypatch: pytest.MonkeyPatch, tool_input: dict[str, str]
) -> None:
    assert _run_guard(monkeypatch, {"tool_input": tool_input}) == 0


def test_guard_ignores_unparseable_payload(monkeypatch: pytest.MonkeyPatch) -> None:
    assert _run_guard(monkeypatch, "not json") == 0


def _fake_git(monkeypatch: pytest.MonkeyPatch, status: str) -> list[list[str]]:
    """Make the stop hook's ``git status`` return ``status``; record argv."""
    calls: list[list[str]] = []

    def run(cmd: list[str], **_: object) -> SimpleNamespace:
        calls.append(cmd)
        return SimpleNamespace(returncode=0, stdout=status, stderr="")

    monkeypatch.setattr(stop_hook, "subprocess", SimpleNamespace(run=run))
    return calls


@pytest.mark.parametrize(
    ("status", "expected"),
    [
        ("?? src/skeino/new_pkg/mod.py\n", True),
        (" M tests/unit/test_x.py\n", True),
        (" M scripts/setup-dev.sh\n", True),
        ("?? scripts/check_dev_env.py\n", True),
        (" M .claude/hooks/run-tests-on-stop.py\n", True),
        (" M .claude/settings.json\n", True),
        (" M poetry.toml\n", True),
        # Moving a module out of src/ is still a code change.
        ("R  src/skeino/a.py -> docs/a.py\n", True),
        (" M README.md\n?? docs/new.py\n", False),
        ("", False),
    ],
)
def test_touched_code_paths(
    monkeypatch: pytest.MonkeyPatch, status: str, expected: bool
) -> None:
    calls = _fake_git(monkeypatch, status)
    assert stop_hook._touched_code_paths() is expected
    # Without this flag git collapses a new directory into "?? dir/".
    assert "--untracked-files=all" in calls[0]


def _failing_suite(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Path:
    marker = tmp_path / ".marker"
    monkeypatch.setattr(stop_hook, "RETRY_MARKER", marker)
    monkeypatch.setattr(stop_hook, "_touched_code_paths", lambda: True)
    monkeypatch.setattr("sys.stdin", io.StringIO("{}"))

    def run(cmd: list[str], **_: object) -> SimpleNamespace:
        if "-m" in cmd:
            return SimpleNamespace(returncode=1, stdout="FAILED test_x\n", stderr="")
        return SimpleNamespace(returncode=0, stdout="", stderr="")

    monkeypatch.setattr(stop_hook, "subprocess", SimpleNamespace(run=run))
    return marker


def test_stop_hook_blocks_early_failures(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    marker = _failing_suite(monkeypatch, tmp_path)
    with pytest.raises(SystemExit) as exc:
        stop_hook.main()
    assert exc.value.code == 2
    assert marker.read_text() == "1"
    assert "FAILED test_x" in capsys.readouterr().err


def test_stop_hook_reports_final_failure_when_it_gives_up(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    marker = _failing_suite(monkeypatch, tmp_path)
    marker.write_text(str(stop_hook.MAX_BLOCKS - 1))
    stop_hook.main()  # does not block, so no SystemExit
    out = json.loads(capsys.readouterr().out)
    assert "FAILED test_x" in out["systemMessage"]
    assert not marker.exists()


def test_stop_hook_uses_own_environment_and_coverage(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    marker = _failing_suite(monkeypatch, tmp_path)
    monkeypatch.setattr(stop_hook, "PROJECT_DIR", tmp_path)
    monkeypatch.setenv("VIRTUAL_ENV", "/other-worktree/.venv")
    monkeypatch.setenv("PYTHONPATH", "/other-worktree/src")
    monkeypatch.setenv("PYTHONHOME", "/other-python")
    monkeypatch.setenv("CONDA_PREFIX", "/other-conda")
    monkeypatch.setenv("POETRY_ACTIVE", "1")
    calls: list[tuple[list[str], dict[str, object]]] = []

    def run(cmd: list[str], **kwargs: object) -> SimpleNamespace:
        calls.append((cmd, kwargs))
        return SimpleNamespace(returncode=0, stdout="", stderr="")

    monkeypatch.setattr(stop_hook, "subprocess", SimpleNamespace(run=run))
    stop_hook.main()
    assert calls[0][0] == [
        str(tmp_path / ".venv/bin/python"),
        str(tmp_path / "scripts/check_dev_env.py"),
    ]
    cmd, kwargs = calls[1]
    assert cmd == [
        str(tmp_path / ".venv/bin/python"),
        "-m",
        "pytest",
        "--cov",
        "-q",
        "-x",
    ]
    assert kwargs["cwd"] == tmp_path
    env = kwargs["env"]
    assert isinstance(env, dict)
    assert env["VIRTUAL_ENV"] == str(tmp_path / ".venv")
    assert str(env["PATH"]).split(stop_hook.os.pathsep)[0] == str(
        tmp_path / ".venv/bin"
    )
    assert not {
        "PYTHONPATH",
        "PYTHONHOME",
        "CONDA_PREFIX",
        "POETRY_ACTIVE",
    }.intersection(env)
    assert not marker.exists()


def test_stop_hook_blocks_when_local_interpreter_is_missing(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    marker = _failing_suite(monkeypatch, tmp_path)

    def run(cmd: list[str], **_: object) -> SimpleNamespace:
        raise FileNotFoundError(cmd[0])

    monkeypatch.setattr(
        stop_hook,
        "subprocess",
        SimpleNamespace(
            run=run,
            CompletedProcess=subprocess.CompletedProcess,
        ),
    )
    with pytest.raises(SystemExit) as exc:
        stop_hook.main()
    assert exc.value.code == 2
    assert "setup-dev.sh" in capsys.readouterr().err
    assert marker.read_text() == "1"
    marker.write_text(str(stop_hook.MAX_BLOCKS - 1))
    monkeypatch.setattr("sys.stdin", io.StringIO("{}"))
    stop_hook.main()
    assert "setup-dev.sh" in json.loads(capsys.readouterr().out)["systemMessage"]
    assert not marker.exists()


@pytest.mark.parametrize("contamination", ["symlink", "foreign-import", "none"])
def test_stop_hook_validates_actual_environment_before_running_tests(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    contamination: str,
) -> None:
    dev_env.copy_dev_scripts(tmp_path)
    if contamination == "symlink":
        foreign = tmp_path / "foreign"
        dev_env.make_dev_environment(foreign)
        (tmp_path / ".venv").symlink_to(foreign / ".venv", target_is_directory=True)
    else:
        dev_env.make_dev_environment(
            tmp_path,
            tmp_path / "foreign" if contamination == "foreign-import" else None,
        )
    marker = tmp_path / ".marker"
    marker.write_text("1")
    monkeypatch.setattr(stop_hook, "PROJECT_DIR", tmp_path)
    monkeypatch.setattr(stop_hook, "RETRY_MARKER", marker)
    monkeypatch.setattr(stop_hook, "_touched_code_paths", lambda: True)
    monkeypatch.setattr("sys.stdin", io.StringIO("{}"))
    if contamination == "none":
        stop_hook.main()
        assert (tmp_path / "pytest-ran").is_file()
        assert not marker.exists()
    else:
        with pytest.raises(SystemExit) as exc:
            stop_hook.main()
        assert exc.value.code == 2
        output = capsys.readouterr().err
        assert (
            "symlinked .venv" if contamination == "symlink" else "Wrong skeino checkout"
        ) in output
        assert "setup-dev.sh" in output
        assert marker.read_text() == "2"
        assert not list(tmp_path.rglob("pytest-ran"))


def _failing_git(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, failure: str
) -> tuple[Path, list[list[str]]]:
    """Make ``git status`` fail (non-zero exit or missing binary)."""
    marker = tmp_path / ".marker"
    monkeypatch.setattr(stop_hook, "RETRY_MARKER", marker)
    monkeypatch.setattr("sys.stdin", io.StringIO("{}"))
    calls: list[list[str]] = []

    def run(cmd: list[str], **_: object) -> SimpleNamespace:
        calls.append(cmd)
        if failure == "missing":
            raise FileNotFoundError("git not found")
        return SimpleNamespace(returncode=128, stdout="", stderr="git failed")

    monkeypatch.setattr(
        stop_hook,
        "subprocess",
        SimpleNamespace(run=run, CompletedProcess=subprocess.CompletedProcess),
    )
    return marker, calls


@pytest.mark.parametrize(
    ("failure", "message"), [("exit", "git failed"), ("missing", "git not found")]
)
def test_stop_hook_blocks_when_git_status_fails(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    failure: str,
    message: str,
) -> None:
    marker, calls = _failing_git(monkeypatch, tmp_path, failure)
    with pytest.raises(SystemExit) as exc:
        stop_hook.main()
    assert exc.value.code == 2
    err = capsys.readouterr().err
    assert message in err
    assert "git status" in err  # names the remedy, not just the symptom
    # The failure counts toward the retry budget like any other block.
    assert marker.read_text() == "1"
    # Nothing past the git inspection runs: no env check, no pytest.
    assert all(cmd[0] == "git" for cmd in calls)


@pytest.mark.parametrize("failure", ["exit", "missing"])
def test_stop_hook_gives_up_when_git_status_keeps_failing(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    failure: str,
) -> None:
    marker, _ = _failing_git(monkeypatch, tmp_path, failure)
    marker.write_text(str(stop_hook.MAX_BLOCKS - 1))
    stop_hook.main()  # does not block, so no SystemExit
    out = json.loads(capsys.readouterr().out)
    assert "Cannot inspect worktree changes" in out["systemMessage"]
    assert not marker.exists()
