"""Helpers shared by all skeino routers."""

import json
from dataclasses import dataclass
from typing import Annotated, TypeVar
from uuid import UUID

from fastapi import Depends, HTTPException, Request, status
from pydantic import BaseModel, ValidationError

from skeino.config import SkeinoSettings
from skeino.ops import AssistantOps, RunOps, ThreadOps

ModelT = TypeVar("ModelT", bound=BaseModel)


@dataclass
class SkeinoState:
    """Bundle of ops + settings attached to ``app.state.skeino`` on startup."""

    thread_ops: ThreadOps
    run_ops: RunOps
    assistant_ops: AssistantOps
    settings: SkeinoSettings


async def get_state(request: Request) -> SkeinoState:
    """Return the skeino state bundle from ``app.state.skeino``.

    Raises ``RuntimeError`` when the bundle is absent or of the wrong type,
    which means the app's lifespan (``create_app``) never ran.
    """
    state = getattr(request.app.state, "skeino", None)
    if not isinstance(state, SkeinoState):
        raise RuntimeError("skeino state missing: app lifespan not started")
    return state


async def get_thread_ops(
    state: Annotated[SkeinoState, Depends(get_state)],
) -> ThreadOps:
    """Provide the app's ``ThreadOps`` to a route handler."""
    return state.thread_ops


async def get_run_ops(state: Annotated[SkeinoState, Depends(get_state)]) -> RunOps:
    """Provide the app's ``RunOps`` to a route handler."""
    return state.run_ops


async def get_assistant_ops(
    state: Annotated[SkeinoState, Depends(get_state)],
) -> AssistantOps:
    """Provide the app's ``AssistantOps`` to a route handler."""
    return state.assistant_ops


async def get_settings(
    state: Annotated[SkeinoState, Depends(get_state)],
) -> SkeinoSettings:
    """Provide the app's ``SkeinoSettings`` to a route handler."""
    return state.settings


ThreadOpsDep = Annotated[ThreadOps, Depends(get_thread_ops)]
RunOpsDep = Annotated[RunOps, Depends(get_run_ops)]
AssistantOpsDep = Annotated[AssistantOps, Depends(get_assistant_ops)]
SettingsDep = Annotated[SkeinoSettings, Depends(get_settings)]


def run_location(thread_id: UUID, run_id: UUID) -> str:
    """Return the canonical URL for a run resource."""
    return f"/threads/{thread_id}/runs/{run_id}"


async def parse_request_model(request: Request, model_cls: type[ModelT]) -> ModelT:
    """Parse a JSON request body even when the client sends text/plain."""
    body = await request.body()
    if not body:
        payload: object = {}
    else:
        try:
            payload = json.loads(body)
        except json.JSONDecodeError as e:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail=f"Invalid JSON body: {e.msg}",
            ) from e

    try:
        return model_cls.model_validate(payload)
    except ValidationError as e:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=json.loads(e.json()),
        ) from e
