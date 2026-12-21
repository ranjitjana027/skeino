"""Map skeino domain errors to HTTP responses at the FastAPI edge (#187).

The core raises :mod:`skeino.errors` exceptions, which know nothing of HTTP.
:func:`install_error_handlers` registers one handler for
:class:`~skeino.errors.SkeinoError` that looks the error's status up in
:data:`STATUS_BY_ERROR` and answers ``{"detail": str(exc)}``. An error class
with no mapped status (nor a mapped ancestor) is a programming mistake: it is
logged with its traceback and answered as a generic 500 that does not echo the
message.
"""

from __future__ import annotations

import logging
from types import MappingProxyType
from typing import Mapping

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from skeino.errors import (
    ConflictError,
    InvalidInputError,
    InvalidRequestError,
    NotFoundError,
    OperationFailedError,
    SkeinoError,
)

logger = logging.getLogger(__name__)

STATUS_BY_ERROR: Mapping[type[SkeinoError], int] = MappingProxyType(
    {
        NotFoundError: 404,
        ConflictError: 409,
        InvalidRequestError: 400,
        InvalidInputError: 422,
        OperationFailedError: 500,
    }
)


def status_for(exc: SkeinoError) -> int | None:
    """Return the HTTP status for *exc*, or ``None`` when its class is unmapped.

    Walks ``type(exc).__mro__`` so a subclass inherits its nearest mapped
    ancestor's status; the first hit wins.
    """
    for cls in type(exc).__mro__:
        status = STATUS_BY_ERROR.get(cls)
        if status is not None:
            return status
    return None


async def _handle_skeino_error(request: Request, exc: Exception) -> JSONResponse:
    # Registered for SkeinoError only; the guard narrows the type for mypy.
    if not isinstance(exc, SkeinoError):  # pragma: no cover
        raise exc
    status = status_for(exc)
    if status is None:
        logger.error("Unmapped skeino error: %s", exc, exc_info=exc)
        return JSONResponse({"detail": "Internal Server Error"}, status_code=500)
    return JSONResponse({"detail": str(exc)}, status_code=status)


def install_error_handlers(app: FastAPI) -> None:
    """Register the :class:`~skeino.errors.SkeinoError` handler on *app*."""
    app.add_exception_handler(SkeinoError, _handle_skeino_error)
