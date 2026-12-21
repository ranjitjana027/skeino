"""Health, info, and initial-message routes."""

from fastapi import APIRouter

from skeino.api._request import AssistantOpsDep, SettingsDep
from skeino.schemas import HealthResponse, InitialMessageResponse, ServerInfoModel

router = APIRouter()


@router.get("/api/health", response_model=HealthResponse)
async def health_check(settings: SettingsDep) -> HealthResponse:
    """Return application liveness status."""
    return HealthResponse(status="healthy", version=settings.server_version)


@router.get("/info", response_model=ServerInfoModel)
async def get_server_info(
    assistant_ops: AssistantOpsDep, settings: SettingsDep
) -> ServerInfoModel:
    """Return server information used by LangGraph SDK clients."""
    return assistant_ops.get_server_info(settings.server_version)


@router.get("/api/initial-message", response_model=InitialMessageResponse)
async def get_initial_message(settings: SettingsDep) -> InitialMessageResponse:
    """Return the welcome message displayed when the chat UI loads."""
    return InitialMessageResponse(
        message=settings.welcome_message or "",
        version=settings.server_version,
    )
