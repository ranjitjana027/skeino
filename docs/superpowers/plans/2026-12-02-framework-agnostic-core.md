# Framework-agnostic core Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Test-first rule:** every task writes its tests before any production code, runs them to see them fail for the expected reason, then implements until they pass. Tests are the acceptance check; never edit a test to make an implementation pass.

**Goal:** Remove every FastAPI/Starlette dependency from skeino's core (`ops/`, `persistence/`, `streaming/`, `schemas/`, `serialization/`) and inject ops into route handlers via `Depends`, with no client-visible change.

**Architecture:** Core raises typed domain exceptions from a new `skeino/errors.py`; one FastAPI exception handler in `api/_errors.py` maps them to the same status + `{"detail": ...}` bodies as today. Route handlers receive narrow ops objects through `Annotated[..., Depends(...)]` aliases in `api/_request.py`. An AST test blocks framework imports in the core.

**Tech Stack:** Python 3.11–3.13, FastAPI, pydantic, pytest (`asyncio_mode = "auto"`), mypy strict, Poetry.

**Spec:** `docs/superpowers/specs/2026-12-02-framework-agnostic-core-design.md`

## Global Constraints

- HTTP status codes and `detail` strings seen by clients must not change; integration conformance suites and `tests/integration/snapshots/openapi.json` pass **unmodified**.
- Domain exceptions carry no HTTP status (no `status_code` attribute or similar) anywhere in the core.
- Status mapping: `NotFoundError`→404, `ConflictError`→409, `InvalidRequestError`→400, `InvalidInputError`→422, `OperationFailedError`→500.
- Unmapped `SkeinoError` → logged with `exc_info`, response 500.
- Missing app state → `RuntimeError("skeino state missing: app lifespan not started")`.
- Every task ends with the five checks green: `poetry run ruff format --check .`, `poetry run ruff check .`, `poetry run mypy src`, `poetry run bandit -r src`, `poetry run pytest --cov` (coverage gate never lowered).
- Branch `refactor/framework-agnostic-core` off latest `main`; never commit on `fix/subgraph-event-names`. Commits end with `Co-Authored-By: Claude Sonnet 5.5 <noreply@anthropic.com>`.
- Async tests need no `@pytest.mark.asyncio`.

## Review Focus

1. **`from exc` chaining lost in conversion** — a 500 that wrapped a cause must still chain it, or logs lose the root cause. Pinned in Task 4 (`test_stateless_run_failure_chains_cause`).
2. **Domain error raised mid-SSE-stream** — must behave as before (exception handlers never applied after headers are sent). No behaviour change to test; reviewer checks no `try/except SkeinoError` was added inside stream generators.
3. **Subclass of a mapped class** (e.g. a future `ThreadNotFoundError(NotFoundError)`) — must inherit 404, not fall to 500. Pinned in Task 2 (`test_subclass_inherits_parent_status`).
4. **Skeino mounted as a sub-app** (`docs/guides/embedding-fastapi.md` pattern) — handler is registered on skeino's own app, so mounting keeps the mapping. Pinned in Task 2 (`test_mapping_survives_mount`).
5. **Handler reached before lifespan ran** — loud `RuntimeError`, not `AttributeError`. Pinned in Task 5 (`test_get_state_without_lifespan_raises`).

---

### Task 0: Branch, issue, design doc

**Files:**
- Move (uncommitted, currently in working tree): `docs/superpowers/specs/2026-12-02-framework-agnostic-core-design.md`, `docs/superpowers/plans/2026-12-02-framework-agnostic-core.md`

- [ ] **Step 1:** `git fetch origin && git switch -c refactor/framework-agnostic-core origin/main` (the untracked docs carry over; no stash).
- [ ] **Step 2:** Run `git branch --show-current` → expect `refactor/framework-agnostic-core`.
- [ ] **Step 3:** `gh issue create --title "refactor: framework-agnostic core (domain errors + Depends)" --body "<summary of spec goals; link spec path>"`; record the number as `<N>`.
- [ ] **Step 4:** Commit:

```bash
git add docs/superpowers/specs/2026-12-02-framework-agnostic-core-design.md docs/superpowers/plans/2026-12-02-framework-agnostic-core.md
git commit -m "docs: framework-agnostic core design and plan (#187)"
```

---

### Task 1: Core boundary guard (written first, fails first)

**Files:**
- Test: `tests/unit/test_core_boundary.py`

**Interfaces:**
- Produces: `def framework_imports(path: Path) -> list[str]` (test-local helper) returning `"<file>:<line> <module>"` for each `import`/`from` whose top-level module is `fastapi` or `starlette`, via `ast.walk`.

- [ ] **Step 1: Write tests:**

```python
CORE = ["ops", "persistence", "streaming", "schemas", "serialization"]


def test_helper_detects_planted_import(tmp_path):
    (tmp_path / "x.py").write_text(
        "from starlette.responses import JSONResponse\nimport fastapi\n"
    )
    assert len(framework_imports(tmp_path)) == 2


def test_helper_ignores_lookalikes(tmp_path):
    (tmp_path / "x.py").write_text(
        "import fastapi_utils_like\n# import fastapi\ns = 'from fastapi import X'\n"
    )
    assert framework_imports(tmp_path) == []


# ops/persistence still import fastapi today: strict xfail, removed by Tasks 3 and 4.
DIRTY = {"persistence": "Task 3", "ops": "Task 4"}


@pytest.mark.parametrize(
    "pkg",
    [
        pytest.param(
            p,
            marks=pytest.mark.xfail(
                strict=True, reason=f"#187: {DIRTY[p]} removes fastapi imports"
            ),
        )
        if p in DIRTY
        else p
        for p in CORE
    ],
)
def test_core_package_has_no_framework_import(pkg):
    assert framework_imports(SRC / pkg) == []
```

Note `fastapi_utils_like` must not match: compare `name.split(".")[0] in {"fastapi", "starlette"}`.

- [ ] **Step 2:** Run `poetry run pytest tests/unit/test_core_boundary.py -v` → helper tests FAIL (helper not written).
- [ ] **Step 3:** Implement `framework_imports` in the test file.
- [ ] **Step 4:** Run → helper tests PASS; `streaming`, `schemas`, `serialization` PASS; `ops`, `persistence` XFAIL (they really fail today: the red state Tasks 3–4 turn green). Temporarily add `import fastapi` to `src/skeino/streaming/__init__.py`, confirm `[streaming]` FAILS, revert.
- [ ] **Step 5: Commit** `test: guard core packages against framework imports (#187)`.

---

### Task 2: Domain errors and the HTTP mapping

**Files:**
- Create: `src/skeino/errors.py`
- Create: `src/skeino/api/_errors.py`
- Modify: `src/skeino/app.py` (after `FastAPI(...)` construction, ~line 265)
- Test: `tests/unit/test_errors.py`

**Interfaces:**
- Produces:
  - `skeino.errors`: `class SkeinoError(Exception)`; subclasses `NotFoundError`, `ConflictError`, `InvalidRequestError`, `InvalidInputError`, `OperationFailedError`. Constructed with one positional message string; `str(exc)` is the message.
  - `skeino.api._errors`: `STATUS_BY_ERROR: Mapping[type[SkeinoError], int]`; `def status_for(exc: SkeinoError) -> int | None` (walks `type(exc).__mro__`, first hit wins); `def install_error_handlers(app: FastAPI) -> None`.

- [ ] **Step 1: Write the failing tests** in `tests/unit/test_errors.py`:

```python
@pytest.mark.parametrize(
    ("exc_cls", "status"),
    [
        (NotFoundError, 404),
        (ConflictError, 409),
        (InvalidRequestError, 400),
        (InvalidInputError, 422),
        (OperationFailedError, 500),
    ],
)
def test_error_maps_to_status_and_detail(exc_cls, status):
    # tiny FastAPI app, install_error_handlers, one route raising exc_cls("boom")
    assert resp.status_code == status
    assert resp.json() == {"detail": "boom"}


def test_every_error_subclass_is_mapped():
    # every SkeinoError subclass defined in skeino.errors (inspect module members)
    for cls in subclasses:
        assert status_for(cls("x")) is not None


def test_subclass_inherits_parent_status():
    class ThreadGone(NotFoundError): ...

    assert status_for(ThreadGone("x")) == 404


def test_unmapped_error_is_loud_500(caplog):
    class Odd(SkeinoError): ...

    # route raises Odd("odd")
    assert resp.status_code == 500
    assert any(r.exc_info for r in caplog.records)


def test_mapping_survives_mount():
    # root = FastAPI(); root.mount("/agent", skeino_like_app_with_handlers)
    assert client.get("/agent/boom").status_code == 404


def test_errors_module_has_no_status_attribute():
    for cls in subclasses:
        assert not hasattr(cls("x"), "status_code")
```

Use `TestClient(app, raise_server_exceptions=False)` for the unmapped case.

- [ ] **Step 2:** Run `poetry run pytest tests/unit/test_errors.py -v` → FAIL (`ModuleNotFoundError: skeino.errors`).
- [ ] **Step 3:** Implement `skeino/errors.py` (docstring per class naming the failure kind, not the status). Implement `api/_errors.py`: handler registered for `SkeinoError` returns `JSONResponse({"detail": str(exc)}, status_code=...)`; when `status_for` returns `None`, `logger.error("Unmapped skeino error: %s", exc, exc_info=exc)` and return 500 with `{"detail": "Internal Server Error"}`. Call `install_error_handlers(fastapi_app)` in `create_app` right after the `FastAPI(...)` constructor.
- [ ] **Step 4:** Run `poetry run pytest tests/unit/test_errors.py -v` → PASS; then full five checks.
- [ ] **Step 5: Commit** `feat(errors): add domain exceptions mapped to HTTP at the api edge (#187)`.

---

### Task 3: Persistence raises domain errors

**Files:**
- Modify: `src/skeino/persistence/_common.py` (`thread_exists_error`, `thread_reread_error`, lines 55–69; drop fastapi import)
- Modify: `src/skeino/persistence/metadata_store.py` (lines 394, 573; drop fastapi import)
- Modify: `tests/store_contract.py` (line 27 import, line ~248 assertion), `tests/unit/test_metadata_store_pool.py`

**Interfaces:**
- Consumes: `ConflictError`, `OperationFailedError` from Task 2.
- Produces: `thread_exists_error(thread_id: str) -> ConflictError`, `thread_reread_error(thread_id: str) -> ConflictError` (same messages). `MetadataStoreProtocol` implementations raise `ConflictError` / `OperationFailedError` instead of `HTTPException`.

- [ ] **Step 1: Update tests first:** in `tests/store_contract.py` replace `pytest.raises(HTTPException)` + `excinfo.value.status_code == 409` with `pytest.raises(ConflictError)` (keep any message `match=`). Same swap in `tests/unit/test_metadata_store_pool.py` (pick the class matching each asserted status: 409→`ConflictError`, 500→`OperationFailedError`).
- [ ] **Step 2:** Run `poetry run pytest tests/unit/test_store_contract.py tests/unit/test_metadata_store_pool.py -v` → FAIL (stores still raise `HTTPException`).
- [ ] **Step 3:** Convert the four sites (409→`ConflictError`, 500→`OperationFailedError`, identical message strings). Remove `from fastapi import ...` from both files.
- [ ] **Step 4:** Remove `persistence` from `DIRTY` in `tests/unit/test_core_boundary.py` (strict xfail would now XPASS and fail CI). Run the two test files and `tests/unit/test_core_boundary.py` → PASS; then five checks (integration suites prove the HTTP responses are unchanged via Task 2's handler).
- [ ] **Step 5: Commit** `refactor(persistence): raise domain errors instead of HTTPException (#187)`.

---

### Task 4: Ops raise domain errors

**Files:**
- Modify: `src/skeino/ops/assistants.py` (1 site), `src/skeino/ops/threads.py` (4), `src/skeino/ops/runs.py` (19 sites + the `except HTTPException: raise` at ~917), `src/skeino/ops/__init__.py` (module docstring line 3 mentions `HTTPException`)
- Modify: `tests/integration/test_background_runs.py`, `tests/integration/test_run_stream_join.py`
- Test: `tests/integration/test_stateless_runs.py` (one new test)

**Interfaces:**
- Consumes: all five error classes from Task 2.
- Produces: ops methods raise only `SkeinoError` subclasses for expected failures.

Conversion rule for every site: `HTTP_404`→`NotFoundError`, `409`→`ConflictError`, `400`→`InvalidRequestError`, `422`→`InvalidInputError`, `500`→`OperationFailedError`; message string identical; keep `from exc` where present. `except HTTPException: raise` → `except SkeinoError: raise`.

- [ ] **Step 1: Update tests first:** in both integration files, swap `pytest.raises(HTTPException)` + `.status_code == N` for `pytest.raises(<mapped class>)` using the rule above. In `test_run_stream_join.py:~1482`, change `side_effect=HTTPException(status_code=503, detail="store down")` to `side_effect=OperationFailedError("store down")` and the matching `pytest.raises` to `OperationFailedError`. Add to `test_stateless_runs.py`:

```python
async def test_stateless_run_failure_chains_cause():
    # graph.invoke_error = RuntimeError("kaboom")  (FakeGraph failure-injection hook)
    with pytest.raises(OperationFailedError) as exc:
        await app.state.skeino.run_ops.wait_stateless_run(request)
    assert isinstance(exc.value.__cause__, RuntimeError)
    assert str(exc.value) == "kaboom"
```

- [ ] **Step 2:** Run `poetry run pytest tests/integration/test_background_runs.py tests/integration/test_run_stream_join.py tests/integration/test_stateless_runs.py -v` → FAIL.
- [ ] **Step 3:** Convert all 24 ops sites and the catch; drop `from fastapi import HTTPException, status` from the three ops files; fix the `ops/__init__.py` docstring to say ops raise `skeino.errors` exceptions.
- [ ] **Step 4:** Remove `ops` from `DIRTY` (delete the now-empty xfail machinery). Run `poetry run pytest tests/unit/test_core_boundary.py -v` → all PASS, no xfail. Run the three test files → PASS; five checks green (conformance suites + OpenAPI snapshot unmodified).
- [ ] **Step 5: Commit** `refactor(ops): raise domain errors instead of HTTPException (#187)`.

---

### Task 5: Inject ops via Depends

**Files:**
- Modify: `src/skeino/api/_request.py` (`get_state`, new providers + aliases)
- Modify: `src/skeino/api/health.py` (3 call sites), `assistants.py` (5), `threads.py` (12), `runs.py` (13)
- Test: `tests/integration/test_dependencies.py`

**Interfaces:**
- Produces in `skeino.api._request`:
  - `def get_state(request: Request) -> SkeinoState` — `isinstance` check, else `RuntimeError("skeino state missing: app lifespan not started")`; no `cast`.
  - `def get_thread_ops(state: Annotated[SkeinoState, Depends(get_state)]) -> ThreadOps`, likewise `get_run_ops -> RunOps`, `get_assistant_ops -> AssistantOps`, `get_settings -> SkeinoSettings`.
  - Aliases: `ThreadOpsDep`, `RunOpsDep`, `AssistantOpsDep`, `SettingsDep` = `Annotated[<type>, Depends(<provider>)]`.
  - The `TYPE_CHECKING` imports of ops/settings become runtime imports (FastAPI resolves annotations at route registration); check for import cycles with `python -c "import skeino"`.

- [ ] **Step 1: Write failing tests** in `tests/integration/test_dependencies.py`:

```python
def test_get_state_without_lifespan_raises():
    app = FastAPI()  # no lifespan, no state
    req = Request({"type": "http", "app": app})
    with pytest.raises(RuntimeError, match="skeino state missing: app lifespan not started"):
        get_state(req)

def test_route_uses_injected_thread_ops():
    app, _ = build_test_app()
    fake = AsyncMock(); fake.create.return_value = <minimal ThreadModel>
    app.dependency_overrides[get_thread_ops] = lambda: fake
    with TestClient(app) as c:
        c.post("/threads", json={})
    fake.create.assert_awaited_once()

def test_health_uses_injected_settings():
    # override get_settings with settings whose server_version == "9.9.9"
    assert c.get("/api/health").json()["version"] == "9.9.9"
```

- [ ] **Step 2:** Run `poetry run pytest tests/integration/test_dependencies.py -v` → FAIL (`get_thread_ops` missing; `get_state` returns/raises `AttributeError`).
- [ ] **Step 3:** Implement providers/aliases; convert all 33 handlers: each takes only the aliases it uses (e.g. `get_server_info(assistant_ops: AssistantOpsDep, settings: SettingsDep)`); keep `request: Request` only where the handler still reads the body/headers. No handler calls `get_state` afterward.
- [ ] **Step 4:** Run `grep -rn "get_state(request)" src/skeino/api` → no output. Run new tests → PASS; five checks green; OpenAPI snapshot unmodified (providers take only `Request`/`Depends`, so no new parameters appear).
- [ ] **Step 5: Commit** `refactor(api): inject ops into handlers via Depends (#187)`.

---

### Task 6: Changelog, docs, final verification

**Files:**
- Create: `changelog.d/187.changed.md`
- Modify: `docs/concepts/` page covering architecture/errors if one describes ops raising HTTP errors (grep `docs/concepts` for "HTTPException" / "ops"; none found at plan time → skip if still none)

- [ ] **Step 1:** Write fragment: "Core layers (`ops`, `persistence`) now raise `skeino.errors` exceptions (`NotFoundError`, `ConflictError`, `InvalidRequestError`, `InvalidInputError`, `OperationFailedError`) instead of FastAPI's `HTTPException`; HTTP responses are unchanged. Code that called stores or ops directly and caught `HTTPException` must catch `skeino.errors.SkeinoError` instead."
- [ ] **Step 2:** Run all five checks → green. Run `poetry run pytest tests/integration/test_endpoint_matrix.py tests/integration/test_threads_conformance.py tests/integration/test_runs_conformance.py tests/integration/test_stream_conformance.py -v` → PASS with `git diff main -- tests/integration/snapshots tests/integration/test_*_conformance.py` empty.
- [ ] **Step 3:** If Docker is available: `docker compose up -d --wait && poetry install --all-extras --with redis && poetry run pytest tests/api && docker compose down -v` (store contract on real Postgres/Mongo). Report if it could not run.
- [ ] **Step 4: Commit** `docs(changelog): note domain errors replacing HTTPException in core (#187)`.
- [ ] **Step 5:** Hand off to review flow (review-triage → Tier 2 round), then PR with `Closes #187`.
