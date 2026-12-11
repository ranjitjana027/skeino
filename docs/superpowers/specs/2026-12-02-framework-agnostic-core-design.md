# Framework-agnostic core — design

Date: 2026-12-02 · Status: approved approach, design under review · Size: small change (Tier 2 review: >3 files)

## Intent

`ops/` and `persistence/` must not know which web framework serves them. FastAPI
stays skeino's only adapter, but swapping it (e.g. for an async framework such as
Starlette, Litestar or Quart) must mean rewriting `api/` and app wiring only, never
the core. Also fixes the router's two SOLID weak spots: service-locator lookup of
dependencies (DIP) and every handler receiving the whole ops bundle (ISP).

## Goals

- No `fastapi` / `starlette` import in `ops/`, `persistence/`, `streaming/`,
  `schemas/`, `serialization/`; enforced by a test.
- Core raises framework-free domain exceptions; `api/` alone maps them to HTTP.
- Route handlers receive narrow dependencies through FastAPI `Depends`, not
  `get_state(request)`.
- Missing app state fails loud (clear `RuntimeError`), not `AttributeError`.

## Non-goals

- A second adapter (Starlette/Quart/Flask). Option B, declined.
- Protocols/interfaces for ops classes (no second implementation exists).
- Moving body parsing (`parse_request_model`) into a dependency.
- Changing the public surface (`create_app` still returns a FastAPI app).

## Anti-goals (failure even if it works)

- Any change to HTTP status codes or `detail` bodies seen by clients
  (LangGraph SDK parity). Existing integration tests and the OpenAPI snapshot
  must pass unchanged.
- HTTP status numbers reappearing in the core under another name
  (e.g. a `status_code` attribute on domain exceptions).
- An unmapped exception silently becoming something other than a loud 500.

## Current state

- 30 `raise HTTPException` sites in the core: `ops/runs.py` (19),
  `ops/threads.py` (4), `ops/assistants.py` (1), `persistence/metadata_store.py`
  (2), helper builders in `persistence/_common.py` (2) used by stores.
  Statuses: 400 ×5, 404 ×6, 409 ×11, 422 ×1, 500 ×5.
- `ops/runs.py:917` does `except HTTPException: raise` then wraps everything
  else as 500.
- Tests assert `pytest.raises(HTTPException)` 18 times, including the shared
  store contract `tests/store_contract.py`: today the HTTP type is part of the
  `MetadataStoreProtocol` contract for all four backends.
- `api/_request.py` and `api/runs.py` raise `HTTPException` themselves; that is
  the adapter layer and stays.
- 33 handlers call `get_state(request)`; `get_state` does an unchecked `cast`.

## Approaches

1. **Exception class per failure kind, mapped at the edge — chosen.**
   Typed hierarchy in `skeino/errors.py`; one FastAPI exception handler maps
   class → status. Callers can `except NotFoundError`; mypy helps.
2. Single `SkeinoError` with a `kind` enum — rejected: no typed `except`,
   weaker checking.
3. Domain exceptions carrying `status_code` — rejected: HTTP stays in the core
   under a new name.

Scope: option A (clean core, FastAPI only) chosen over B (also ship a second
adapter).

## Design

### `skeino/errors.py` (new, no framework import)

```
SkeinoError(Exception)          message: str  (becomes `detail`)
├── NotFoundError               → 404
├── ConflictError               → 409
├── InvalidRequestError         → 400
├── InvalidInputError           → 422
└── OperationFailedError        → 500
```

Every current core `HTTPException(status, detail)` becomes the matching class
with the same message, preserving `from exc` chaining. `persistence/_common.py`
helpers return `ConflictError`. `ops/runs.py:917` catches `SkeinoError`.

### `api/_errors.py` (new, adapter)

- `_STATUS: dict[type[SkeinoError], int]`, resolved by walking the exception's
  MRO so subclasses inherit their parent's status.
- `install_error_handlers(app)` registers one handler for `SkeinoError`
  returning `JSONResponse({"detail": str(exc)}, status_code=...)`, identical
  to FastAPI's `HTTPException` body.
- A `SkeinoError` with no mapping: log with `exc_info`, respond 500. A test
  asserts every subclass in `errors.py` has a mapping.
- Called from `create_app`.

### Errors raised mid-stream

Verified 2026-12-02: `streaming/` has no `HTTPException` or generic `except`;
the only core catch of `HTTPException` is `ops/runs.py:917`. Errors raised
inside an SSE generator after headers are sent bypass exception handlers both
before and after this change, so streaming behaviour is equivalent.

### Dependencies (`api/_request.py`)

- `get_state` checks `isinstance(..., SkeinoState)` and raises
  `RuntimeError("skeino state missing: app lifespan not started")`.
- Providers `get_thread_ops`, `get_run_ops`, `get_assistant_ops`,
  `get_settings` built on `get_state`; aliases `ThreadOpsDep`, `RunOpsDep`,
  `AssistantOpsDep`, `SettingsDep` via `Annotated[..., Depends(...)]`.
- Handlers take the narrowest alias they need; `request: Request` stays where
  the body is parsed by hand.

### Boundary guard

A unit test scans the core packages' imports (AST, not regex) and fails on any
`fastapi` / `starlette` import.

### Tests

- `pytest.raises(HTTPException)` in core and store-contract tests become the
  matching domain exception (all four backends via `StoreContract`).
- New: handler mapping test per subclass (status + `detail` body); unmapped
  subclass → 500 + log; missing-state `RuntimeError`; `dependency_overrides`
  test proving a route uses the injected ops; boundary import test.
- Unchanged and must pass: integration conformance suites, OpenAPI snapshot.

## Constraints

- All five checks green (ruff format, ruff, mypy strict, bandit, pytest --cov);
  coverage gate not lowered.
- Changelog fragment `changelog.d/<id>.changed.md` (internal refactor; note for
  embedders who caught `HTTPException` from store/ops calls).
- Own branch `refactor/framework-agnostic-core` off `main` + tracking issue.

## Left to the builder

- Exact grouping of commits (errors first, then `Depends`, then guard).
- Helper names inside `api/_errors.py`.
- Whether `OperationFailedError` needs subclasses for logging clarity.
