"""Tests for the shared Codex / Claude Code hook scripts in ``.claude/hooks/``."""

import importlib.util
import io
import json
import shutil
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
    assert stop_hook._touched_code_paths(Path("/tree")) is expected
    # Without this flag git collapses a new directory into "?? dir/".
    assert "--untracked-files=all" in calls[0]


def _failing_suite(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Path:
    marker = tmp_path / ".marker"
    monkeypatch.setattr(stop_hook, "RETRY_MARKER", marker)
    monkeypatch.setattr(stop_hook, "_touched_code_paths", lambda _tree: True)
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
    monkeypatch.setattr(stop_hook, "_touched_code_paths", lambda _tree: True)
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


def _repo_with_dev_env(root: Path) -> list[str]:
    """A committed repository with the dev scripts and its own ``.venv``."""
    dev_env.copy_dev_scripts(root)
    dev_env.make_dev_environment(root)
    (root / ".gitignore").write_text(".venv/\npytest-ran\n")
    git = ["git", "-C", str(root)]
    subprocess.run(["git", "init", "-q", str(root)], check=True)
    subprocess.run([*git, "add", "-A"], check=True)
    subprocess.run(
        [*git, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "i"],
        check=True,
    )
    return git


def _real_stop(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, project: Path, payload: object
) -> Path:
    """Run the stop hook in-process with real git, as installed in ``project``."""
    for key in [k for k in stop_hook.os.environ if k.startswith("GIT_")]:
        monkeypatch.delenv(key)
    # Keep ``git rev-parse`` from walking up into a repository above tmp_path.
    monkeypatch.setenv("GIT_CEILING_DIRECTORIES", str(tmp_path))
    marker = tmp_path / ".marker"
    monkeypatch.setattr(stop_hook, "PROJECT_DIR", project)
    monkeypatch.setattr(stop_hook, "RETRY_MARKER", marker)
    raw = payload if isinstance(payload, str) else json.dumps(payload)
    monkeypatch.setattr("sys.stdin", io.StringIO(raw))
    stop_hook.main()
    return marker


def _project_with_worktree(tmp_path: Path, nested: bool = False) -> tuple[Path, Path]:
    """A project and a dirty linked worktree, each with its own ``.venv``.

    ``nested`` puts the worktree inside the project, where the desktop app
    creates it (``.claude/worktrees/<name>``).
    """
    project = tmp_path / "project"
    git = _repo_with_dev_env(project)
    parent = project / ".claude" / "worktrees" if nested else tmp_path / "worktrees"
    worktree = parent / "feature"
    subprocess.run([*git, "worktree", "add", "-q", str(worktree)], check=True)
    dev_env.make_dev_environment(worktree)
    (worktree / "src/skeino/edited.py").write_text("x = 1\n")
    return project, worktree


def _ran_in(root: Path) -> Path:
    """The directory the fake pytest of ``root``'s ``.venv`` ran in."""
    return Path((root / "pytest-ran").read_text()).resolve()


@pytest.mark.parametrize(
    ("subdir", "via_symlink", "nested"),
    [
        ("", False, True),
        ("src/skeino", False, True),
        ("", False, False),
        ("", True, False),
    ],
)
def test_stop_hook_validates_worktree_named_by_payload_cwd(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    subdir: str,
    via_symlink: bool,
    nested: bool,
) -> None:
    # Desktop worktree sessions run the main checkout's hook with
    # CLAUDE_PROJECT_DIR at the main checkout; only the payload's cwd names
    # the worktree being edited.
    project, worktree = _project_with_worktree(tmp_path, nested)
    hook_root, cwd = project, worktree / subdir
    if via_symlink:
        # Paths reached through symlinks compare by their physical location.
        (tmp_path / "project-link").symlink_to(project, target_is_directory=True)
        (tmp_path / "cwd-link").symlink_to(worktree, target_is_directory=True)
        hook_root, cwd = tmp_path / "project-link", tmp_path / "cwd-link"
    marker = _real_stop(monkeypatch, tmp_path, hook_root, {"cwd": str(cwd)})
    # The worktree's .venv ran its check_dev_env.py (which rejects any other
    # interpreter or checkout) and then its pytest, in the worktree.
    assert _ran_in(worktree) == worktree.resolve()
    assert not (project / "pytest-ran").exists()
    assert not marker.exists()


_FAIL = "raise SystemExit(1)\n"


def _fake_pytest(root: Path) -> Path:
    (main,) = (root / ".venv/lib").glob("python*/site-packages/pytest/__main__.py")
    return main


def _fail_tests(root: Path) -> None:
    """Make the fake pytest in ``root``'s ``.venv`` exit 1."""
    main = _fake_pytest(root)
    main.write_text(main.read_text() + _FAIL)


def _pass_tests(root: Path) -> None:
    """Undo :func:`_fail_tests`."""
    main = _fake_pytest(root)
    main.write_text(main.read_text().replace(_FAIL, ""))


def test_stop_hook_keeps_a_retry_count_per_worktree(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    # Every desktop worktree session runs the main checkout's hook, so the
    # retry count must belong to the tree being validated, not the script.
    project, worktree = _project_with_worktree(tmp_path, nested=True)
    _fail_tests(worktree)
    project_marker = tmp_path / ".marker"
    project_marker.write_text(str(stop_hook.MAX_BLOCKS - 1))
    with pytest.raises(SystemExit) as exc:
        _real_stop(monkeypatch, tmp_path, project, {"cwd": str(worktree)})
    # Another tree's near-exhausted budget does not make this one give up.
    assert exc.value.code == 2
    assert f"validating {worktree.resolve()}" in capsys.readouterr().err
    marker = stop_hook._tree_marker(worktree.resolve())
    assert marker != project_marker
    assert marker.read_text() == "1"
    assert project_marker.read_text() == str(stop_hook.MAX_BLOCKS - 1)
    # Giving up clears only this tree's count, and names this tree.
    marker.write_text(str(stop_hook.MAX_BLOCKS - 1))
    _real_stop(monkeypatch, tmp_path, project, {"cwd": str(worktree)})
    message = json.loads(capsys.readouterr().out)["systemMessage"]
    assert f"Validation of {worktree.resolve()}" in message
    assert not marker.exists()
    assert project_marker.read_text() == str(stop_hook.MAX_BLOCKS - 1)
    # A green run resets only this tree's count.
    marker.write_text("1")
    _pass_tests(worktree)
    _real_stop(monkeypatch, tmp_path, project, {"cwd": str(worktree)})
    assert not marker.exists()
    assert project_marker.read_text() == str(stop_hook.MAX_BLOCKS - 1)
    # So does a clean tree (the agent reverted its change).
    marker.write_text("2")
    (worktree / "src/skeino/edited.py").unlink()
    _real_stop(monkeypatch, tmp_path, project, {"cwd": str(worktree)})
    assert not marker.exists()
    assert project_marker.read_text() == str(stop_hook.MAX_BLOCKS - 1)


@pytest.mark.parametrize("subdir", ["", "src/skeino"])
def test_stop_hook_counts_the_project_itself_beside_the_script(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, subdir: str
) -> None:
    # A cwd in the hook's own checkout (the CLI case) uses RETRY_MARKER, the
    # same counter as a payload without cwd: one tree, one budget.
    project, _ = _project_with_worktree(tmp_path, nested=True)
    (project / "src/skeino/edited.py").write_text("x = 1\n")
    _fail_tests(project)
    (tmp_path / "link").symlink_to(project, target_is_directory=True)
    marker = tmp_path / ".marker"
    marker.write_text(str(stop_hook.MAX_BLOCKS - 1))
    _real_stop(monkeypatch, tmp_path, tmp_path / "link", {"cwd": str(project / subdir)})
    assert not marker.exists()  # gave up on the shared budget
    assert _ran_in(project) == project.resolve()


@pytest.mark.parametrize("reuse", ["other-repo", "plain-dir"])
def test_stop_hook_ignores_a_reused_worktree_path(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, reuse: str
) -> None:
    # A worktree deleted without ``git worktree prune`` stays registered; an
    # unrelated repository, or a bare directory inside the project (where
    # git would walk up to the project), later at its path must not run.
    project, worktree = _project_with_worktree(tmp_path, nested=reuse == "plain-dir")
    (project / "src/skeino/edited.py").write_text("x = 1\n")
    _fail_tests(project)
    shutil.rmtree(worktree)
    if reuse == "other-repo":
        _repo_with_dev_env(worktree)
        (worktree / "src/skeino/edited.py").write_text("x = 1\n")
    else:
        worktree.mkdir()
    with pytest.raises(SystemExit):
        _real_stop(monkeypatch, tmp_path, project, {"cwd": str(worktree)})
    assert _ran_in(project) == project.resolve()
    assert not (worktree / "pytest-ran").exists()
    # The project's failure counts against the project's own budget.
    assert (tmp_path / ".marker").read_text() == "1"
    assert not stop_hook._tree_marker(worktree.resolve()).exists()


def test_stop_hook_keeps_linked_worktrees_apart(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    project, first = _project_with_worktree(tmp_path, nested=True)
    second = project / ".claude" / "worktrees" / "second"
    subprocess.run(
        ["git", "-C", str(project), "worktree", "add", "-q", str(second)], check=True
    )
    dev_env.make_dev_environment(second)
    (second / "src/skeino/edited.py").write_text("x = 1\n")
    _fail_tests(first)
    # _real_stop points RETRY_MARKER here; worktree markers sit beside it.
    monkeypatch.setattr(stop_hook, "RETRY_MARKER", tmp_path / ".marker")
    second_marker = stop_hook._tree_marker(second.resolve())
    second_marker.write_text(str(stop_hook.MAX_BLOCKS - 1))
    # The other worktree's near-exhausted budget does not make this one give up.
    with pytest.raises(SystemExit) as exc:
        _real_stop(monkeypatch, tmp_path, project, {"cwd": str(first)})
    assert exc.value.code == 2
    assert second_marker.read_text() == str(stop_hook.MAX_BLOCKS - 1)
    assert stop_hook._tree_marker(first.resolve()).read_text() == "1"


@pytest.mark.parametrize(
    "kind", ["unrelated-repo", "not-a-repo", "missing", "forged-worktree"]
)
def test_stop_hook_ignores_payload_cwd_outside_the_repository(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, kind: str
) -> None:
    project = tmp_path / "project"
    _repo_with_dev_env(project)
    (project / "src/skeino/edited.py").write_text("x = 1\n")
    other = tmp_path / "other"
    if kind == "unrelated-repo":
        _repo_with_dev_env(other)
        (other / "src/skeino/edited.py").write_text("x = 1\n")
    elif kind == "not-a-repo":
        other.mkdir()
    elif kind == "forged-worktree":
        # Shares the project's common git dir but is not a registered
        # worktree: its .venv must never run.
        dev_env.copy_dev_scripts(other)
        dev_env.make_dev_environment(other)
        (other / ".git").write_text(f"gitdir: {project / '.git'}\n")
    marker = _real_stop(monkeypatch, tmp_path, project, {"cwd": str(other)})
    assert _ran_in(project) == project.resolve()
    assert not (other / "pytest-ran").exists()
    assert not marker.exists()


@pytest.mark.parametrize(
    "payload",
    ["not json", [], {"cwd": 3}, {"cwd": ""}, {"cwd": "src"}, {"cwd": "/x\x00y"}],
)
def test_stop_hook_falls_back_to_project_on_unusable_payload(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, payload: object
) -> None:
    project = tmp_path / "project"
    _repo_with_dev_env(project)
    (project / "src/skeino/edited.py").write_text("x = 1\n")
    _real_stop(monkeypatch, tmp_path, project, payload)
    assert _ran_in(project) == project.resolve()


@pytest.mark.parametrize("failing", ["rev-parse", "status"])
def test_stop_hook_blocks_when_payload_worktree_cannot_be_inspected(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    failing: str,
) -> None:
    # A git failure in the payload's worktree fails closed through that
    # worktree's retry budget, and every message names the worktree.
    project, worktree = tmp_path / "project", tmp_path / "wt"
    project.mkdir()
    worktree.mkdir()
    marker = tmp_path / ".marker"
    monkeypatch.setattr(stop_hook, "PROJECT_DIR", project)
    monkeypatch.setattr(stop_hook, "RETRY_MARKER", marker)
    monkeypatch.setattr("sys.stdin", io.StringIO(json.dumps({"cwd": str(worktree)})))
    calls: list[tuple[list[str], object]] = []

    def run(cmd: list[str], cwd: object = None, **_: object) -> SimpleNamespace:
        calls.append((cmd, cwd))
        if cmd[1:3] == ["worktree", "list"]:
            listing = f"worktree {project}\n\nworktree {worktree}\n"
            return SimpleNamespace(returncode=0, stdout=listing, stderr="")
        if cmd[1:3] == ["rev-parse", "--git-common-dir"] and (
            failing != "rev-parse" or cwd == project
        ):
            return SimpleNamespace(returncode=0, stdout=f"{project}/.git\n", stderr="")
        return SimpleNamespace(returncode=128, stdout="", stderr="git failed")

    (project / ".git").mkdir()
    (worktree / ".git").write_text(f"gitdir: {project}/.git/worktrees/wt\n")
    monkeypatch.setattr(
        stop_hook,
        "subprocess",
        SimpleNamespace(run=run, CompletedProcess=subprocess.CompletedProcess),
    )
    with pytest.raises(SystemExit) as exc:
        stop_hook.main()
    assert exc.value.code == 2
    err = capsys.readouterr().err
    assert "git failed" in err
    assert f"validating {worktree.resolve()}" in err
    assert f"works in {worktree.resolve()}" in err
    assert stop_hook._tree_marker(worktree.resolve()).read_text() == "1"
    assert not marker.exists()
    expected = (
        ["git", "rev-parse", "--git-common-dir"]
        if failing == "rev-parse"
        else ["git", "status", "--porcelain", "--untracked-files=all"]
    )
    assert calls[-1] == (expected, worktree.resolve())
