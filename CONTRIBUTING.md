# Contributing to skeino

Thanks for your interest in contributing! This document covers local setup and
the checks your change must pass.

## Development setup

skeino uses [Poetry](https://python-poetry.org/) and targets Python 3.11+.

```bash
git clone https://github.com/ranjitjana027/skeino.git
cd skeino
sh scripts/setup-dev.sh python3.13
```

## Working with Codex and Claude Code

Both agents share `AGENTS.md` and the workflows in `.agents/skills/`.
Current Claude Code versions load `AGENTS.md` directly when no `CLAUDE.md`
is present. Claude discovers the shared workflows through symlinks in
`.claude/skills/`. Edit the shared sources to keep them aligned.

Claude hooks are registered in `.claude/settings.json`; Codex hooks are in
`.codex/hooks.json`. Both use the scripts in `.claude/hooks/` to guard direct
lockfile/secrets edits and run pytest after Python changes. The file guard
covers edit/patch tools, not arbitrary shell writes. The stop hook stops
blocking after three consecutive failures so the agent can report the problem.

For Codex, start a new session in this repository and review/trust the project
and its hooks through `/hooks` when prompted. Hooks require a Codex version
that supports project hooks; inspect `/hooks` to confirm they loaded. See the
[official hooks documentation](https://learn.chatgpt.com/docs/hooks).
The hook commands assume a POSIX shell (`python3`, `$(git rev-parse ...)`) and have
not been tested on native Windows; use WSL there, or add a `commandWindows`
override in `.codex/hooks.json`.
Claude Code runs a hook in the session's current directory, which may be
outside the repository or inside another one. So `.claude/settings.json` finds
the scripts from `$CLAUDE_PROJECT_DIR` (the directory the session started in),
or from the Git toplevel when that variable is unset or empty. The edit gate
always runs that project copy, never the copy in a worktree being edited. The stop hook runs the copy in the shell's
worktree when it belongs to the same repository, so the tree being edited is
the one validated; a different repository's hooks never run while
`$CLAUDE_PROJECT_DIR` is set and non-empty. Desktop worktree sessions run hooks
from the main checkout; there the stop hook reads the `cwd` field of its JSON
input and validates the worktree holding it when `git worktree list` registers
that worktree (and its common Git directory is this repository's), with its
own retry count; a `cwd` anywhere else is ignored. Codex hooks resolve
from the Git worktree. If a script is missing, the command says where it
looked: the edit gate refuses the edit, and the stop hook reports that tests
did not run without blocking the stop. The stop hook invokes this
worktree's `.venv/bin/python` directly, removes foreign Python/Poetry overrides,
and validates the environment and `skeino` import path before `pytest --cov`.
A symlinked environment or foreign editable install is rejected. Code, setup
script, hook, and environment configuration edits trigger validation.
Missing environments, validation failures and `git status` failures are
reported with a remedy; the retry limit applies to all of them. It never falls
back to a cached environment.
Hooks are a convenience guard, not a substitute for running all five checks.

The shared skills are linked into `.claude/skills/` with symlinks, so the checkout
must support them (`git config core.symlinks true`, or WSL on Windows). If
`.claude/skills/cut-release` is a one-line file instead of a directory, Claude
will not find the skills.
Claude marketplace plugins remain configured in `.claude/settings.json`;
Codex Python/LangGraph skills must be installed separately in your user setup.

For simultaneous work, give each agent its own branch and git worktree.
For example, from a clean checkout:

```bash
git fetch origin
git worktree add ../skeino-codex -b feat/codex-task origin/main
git worktree add ../skeino-claude -b feat/claude-task origin/main
```

Open each agent in its assigned worktree and run this there:

```bash
sh scripts/setup-dev.sh python3.13
poetry env info --path
poetry run python -c 'import skeino; print(skeino.__file__)'
```

The environment must be `<worktree>/.venv` and the import must be
`<worktree>/src/skeino/__init__.py`. Python 3.11 or 3.12 can be supplied instead.
The setup script installs all database extras, as CI does, and verifies both
paths. It creates a local environment even when Poetry has an older cached one,
without deleting or modifying that cached environment. It also ignores a
foreign activated virtualenv during setup. In your interactive shell, deactivate
any other environment and unset `PYTHONPATH`/`PYTHONHOME` overrides before using
`poetry run`; Poetry otherwise honors an activated environment ahead of project
settings. See [Poetry environment selection](https://python-poetry.org/docs/managing-environments/).

`poetry.toml` defaults new environments to `.venv`. Do not symlink or share that
directory, and do not run `poetry env remove --all` to fix a worktree: another
agent may still use the cached environment. Run setup in every worktree. It can
be rerun after dependency changes and never clears an existing `.venv`.
The interpreter argument applies only when creating `.venv`; reruns keep the
existing interpreter. Incomplete environments are rejected before installation.
To change Python versions, recreate only your own worktree's environment when
no other process is using it.

Keep branch switches, commits, merges, and cleanup in your assigned worktree.
Do not switch the main checkout's branch while another agent uses it. Git
worktrees share refs, so coordinate changes to the same branch. Both agents must
run the required checks below. Docker API tests also need coordination: the
default Compose stack and named volumes are shared. Only tear them down when
the other agent is finished using them.

## Running the checks

All of these run in CI and must pass before a PR can be merged:

```bash
poetry run ruff format --check .   # formatting
poetry run ruff check .            # lint
poetry run mypy src                # static types (strict)
poetry run bandit -r src           # security scan
poetry run pytest --cov            # unit + integration, coverage gate
```

To auto-fix formatting and lint issues:

```bash
poetry run ruff format .
poetry run ruff check --fix .
```

### Infra-backed API tests (optional)

`tests/api/` exercises the HTTP API end to end against **real** Postgres,
MongoDB, and Redis (a real LangGraph graph behind the real checkpointer). It
is excluded from plain `pytest` and CI — run it locally when touching
persistence or streaming code:

```bash
docker compose up -d --wait
sh scripts/setup-dev.sh python3.13 --with redis
poetry run pytest tests/api
docker compose down -v
```

## Guidelines

- Keep the public surface small. The supported API is `create_app`,
  `SkeinoSettings`, `from_langgraph_json`, and `GraphRegistry`
  (see `src/skeino/__init__.py`). Submodules are importable for advanced use
  but are not part of the stability contract.
- Add tests for new behaviour. Tests are self-contained — see
  `tests/conftest.py` for the `FakeGraph` test double; no external services
  are required for the unit/integration suites.
- Add a [changelog fragment](changelog.d/README.md) for any user-facing change —
  a file `changelog.d/<id>.<type>.md` (e.g. `changelog.d/42.added.md`). **Do not**
  edit `CHANGELOG.md` directly; fragments are collated on release and avoid the
  merge conflicts a shared `[Unreleased]` section causes.
- New code must be fully typed (the mypy config is strict).

## Submitting changes

1. Fork and create a feature branch.
2. Make your change with tests and a changelog fragment (`changelog.d/`).
3. Ensure all checks pass locally.
4. Open a pull request describing the change and its motivation.

By contributing, you agree that your contributions are licensed under the
Apache License 2.0, consistent with the project's [LICENSE](LICENSE).
