"""Route handlers receive ops and settings through FastAPI dependencies."""

import inspect
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from fastapi import FastAPI, Request
from fastapi.testclient import TestClient

from skeino.api._request import (
    get_assistant_ops,
    get_run_ops,
    get_settings,
    get_state,
    get_thread_ops,
)
from skeino.config import SkeinoSettings
from skeino.schemas import ThreadModel
from tests.conftest import build_test_app


def test_dependency_providers_are_async() -> None:
    # FastAPI runs a sync dependency in a threadpool; async ones run inline.
    for provider in (
        get_state,
        get_thread_ops,
        get_run_ops,
        get_assistant_ops,
        get_settings,
    ):
        assert inspect.iscoroutinefunction(provider), provider.__name__


async def test_get_state_without_lifespan_raises() -> None:
    app = FastAPI()  # no lifespan, no state
    req = Request({"type": "http", "app": app})
    with pytest.raises(
        RuntimeError, match="skeino state missing: app lifespan not started"
    ):
        await get_state(req)


def test_route_uses_injected_thread_ops() -> None:
    app, _ = build_test_app()
    thread_id = uuid4()
    fake = AsyncMock()
    fake.create.return_value = ThreadModel(
        thread_id=thread_id,
        created_at="2026-01-01T00:00:00Z",
        updated_at="2026-01-01T00:00:00Z",
        status="idle",
    )
    app.dependency_overrides[get_thread_ops] = lambda: fake
    with TestClient(app) as c:
        r = c.post("/threads", json={})
    assert r.status_code == 200
    assert r.json()["thread_id"] == str(thread_id)
    fake.create.assert_awaited_once()


def test_health_uses_injected_settings() -> None:
    app, _ = build_test_app()
    app.dependency_overrides[get_settings] = lambda: SkeinoSettings(
        server_version="9.9.9"
    )
    with TestClient(app) as c:
        assert c.get("/api/health").json()["version"] == "9.9.9"
