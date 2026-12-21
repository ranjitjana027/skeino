---
name: add-api-endpoint
description: >-
  Scaffold a new HTTP endpoint or API feature in the skeino server across all
  its layers (schema → ops → route → persistence all affected backends → FakeGraph →
  tests → changelog → docs) and open a PR. Use when adding or extending an
  endpoint/feature — especially the LangGraph server-API parity work (threads,
  runs, assistants, store, crons) — so the change follows skeino's layered
  conventions and definition of done.
---

# Add an API endpoint / feature to skeino

A deterministic loop for shipping a server-API change. skeino layers a request
as `api/` (thin) → `ops/` (logic) → `persistence/` + `streaming/`, with pydantic
`schemas/`. Thread the change through in order. See `AGENTS.md` for architecture.

## 0. Branch & issue

- Follow `AGENTS.md` and `CONTRIBUTING.md` for worktree isolation. Fetch
  `origin`, then create a dedicated worktree from `origin/main` with
  `git worktree add ../skeino-<slug> -b feat/<slug> origin/main` (or `fix/<slug>`).
  Work there; never switch another agent's checkout or reuse its environment.
- Run `sh scripts/setup-dev.sh python3.13` in the task worktree. Verify
  `poetry env info --path` points to its `.venv` and `skeino.__file__` to its
  `src/skeino` before checks. Deactivate foreign environments/import overrides.
- For a feature, ensure a tracking issue exists (Problem/motivation → Proposed
  solution → Design questions → Relevant code). The PR will `Closes #N`.

## 1. Implement across the layers (in order)

1. **Schema** — add request/response models in `src/skeino/schemas/<area>.py`
   and export them in `src/skeino/schemas/__init__.py` (both the import and
   `__all__`). Reuse the shared `Literal` aliases in `schemas/common.py`
   (`RunStatus`, `ThreadIfExists`, …); don't widen to bare `str`.
2. **Ops** — add the method to `RunOps`/`ThreadOps`/`AssistantOps` in
   `src/skeino/ops/`. This is where validation, locking, and graph/store
   calls live. Ops raise `skeino.errors` exceptions (`NotFoundError`,
   `ConflictError`, `InvalidRequestError`, `InvalidInputError`,
   `OperationFailedError`), never `HTTPException`; they are mapped to HTTP
   status codes only in `src/skeino/api/_errors.py`. Ops must never import
   fastapi or starlette (enforced by `tests/unit/test_core_boundary.py`). A
   new direct `SkeinoError` subclass (a new failure kind) needs a
   `STATUS_BY_ERROR` entry there; a subclass of an existing kind inherits its
   status, and an unmapped error answers a generic 500. Read graph state via
   `graph.aget_state` / write via `graph.aupdate_state`; build configs with
   `serialization.build_thread_config`.
3. **Route** — add the endpoint in `src/skeino/api/<area>.py`. Keep it thin:
   take the narrow dependency alias as a parameter (`ThreadOpsDep`,
   `RunOpsDep`, `AssistantOpsDep`, `SettingsDep` from `skeino.api._request`),
   keep `request: Request` only to parse the body with
   `parse_request_model(...)`, call the op, return.
   Register literal subpaths before `{param}` paths.
4. **Persistence** — if you touch storage, update the
   `MetadataStoreProtocol` in `persistence/base.py` **and all affected implementations**
   `persistence/metadata_store.py` (Postgres; mirror the existing
   `async with await psycopg.AsyncConnection.connect(self._postgres_uri)`
   pattern, bind every value via `%s`) **and** `persistence/in_memory_store.py`.
   Also update `sqlite_store.py` and `mongo_store.py` when the contract changes.
   Stores raise `skeino.errors` exceptions too, never `HTTPException`.
   Keep all implementations behaviourally identical.
5. **Checkpointer** — graph state/history lives in `graph.checkpointer`
   (has `adelete_thread`, etc.); guard with `getattr` so it's optional.

## 2. Extend FakeGraph only as needed

`tests/conftest.py::FakeGraph` is the fake compiled graph + `_FakeCheckpointer`.
If the feature needs behaviour the fake can't yet exercise (failure injection,
cancellation, checkpoint selection, list-valued state, …), extend it — otherwise
the tests will pass vacuously. It already supports per-thread state, ordered
checkpoints by id, and a deletable checkpointer.

## 3. Tests (behavioural, non-vacuous)

- Integration tests via `build_test_app` / `TestClient` in
  `tests/integration/`; assert response shape/status, not internals.
- `asyncio_mode = "auto"` — no `@pytest.mark.asyncio` needed.
- Make tests **fail if the feature breaks**: e.g. for selection, write two
  distinct states and assert the selected one is returned; for fail-closed
  behaviour, assert the leak does NOT happen.
- Cover the unhappy paths: 404 (missing), 409 (conflict), 422 (validation).

## 4. Changelog & docs

- Add a **changelog fragment** `changelog.d/<id>.<type>.md` (type ∈
  added/changed/fixed/…) — one file per change, not a `CHANGELOG.md` edit. See
  `changelog.d/README.md`. The version is set at release time by `cut-release`,
  not per PR.
- `docs/api-reference/http.md` — add the route to the relevant table.
- `docs/concepts/*.md` — a sentence in the matching concept page.

## 5. Verify, commit, PR

Format edited Python files with `poetry run ruff format <paths>` before checking.

```bash
poetry run ruff format --check . && poetry run ruff check . \
  && poetry run mypy src && poetry run bandit -r src && poetry run pytest --cov
```

Commit only the files for this change (leave unrelated working-tree edits like
`.claude/settings.json` alone). Push with `git push -u origin HEAD` (so the task
branch tracks itself, rather than `origin/main`) and open the PR with
`.github/PULL_REQUEST_TEMPLATE.md`, `Closes #N`, and a behaviour-change note if
any. Then use the `respond-to-pr-review` skill for review feedback.
Create PRs as drafts unless the user requests otherwise.

## Scope notes

- v1 is single-graph; `after_seconds`/`webhook` are intentionally rejected;
  `store`/`auth`/`ui` from `langgraph.json` are not fully wired. Don't silently
  expand scope — check the open parity issues.
