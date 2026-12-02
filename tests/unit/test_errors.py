"""Domain errors and their HTTP mapping at the api edge (#187).

The core raises framework-free ``skeino.errors`` exceptions; the single
handler installed by ``skeino.api._errors.install_error_handlers`` turns them
into HTTP responses. An error with no mapped status fails loud as a 500.
"""

from __future__ import annotations

import inspect
import logging

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from skeino import errors
from skeino.api._errors import install_error_handlers, status_for
from skeino.errors import (
    ConflictError,
    InvalidInputError,
    InvalidRequestError,
    NotFoundError,
    OperationFailedError,
    SkeinoError,
)

SUBCLASSES = [
    cls
    for _, cls in inspect.getmembers(errors, inspect.isclass)
    if issubclass(cls, SkeinoError)
    and cls is not SkeinoError
    and cls.__module__ == errors.__name__
]


def app_raising(exc: Exception) -> FastAPI:
    """A tiny app with the skeino handlers and one ``/boom`` route raising *exc*."""
    app = FastAPI()
    install_error_handlers(app)

    @app.get("/boom")
    async def boom() -> None:
        raise exc

    return app


def test_subclasses_were_discovered() -> None:
    assert set(SUBCLASSES) == {
        NotFoundError,
        ConflictError,
        InvalidRequestError,
        InvalidInputError,
        OperationFailedError,
    }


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
def test_error_maps_to_status_and_detail(
    exc_cls: type[SkeinoError], status: int
) -> None:
    client = TestClient(app_raising(exc_cls("boom")), raise_server_exceptions=False)

    resp = client.get("/boom")

    assert resp.status_code == status
    assert resp.json() == {"detail": "boom"}


def test_every_error_subclass_is_mapped() -> None:
    for cls in SUBCLASSES:
        assert status_for(cls("x")) is not None, cls


def test_subclass_inherits_parent_status() -> None:
    class ThreadGone(NotFoundError): ...

    assert status_for(ThreadGone("x")) == 404


def test_unmapped_error_is_loud_500(caplog: pytest.LogCaptureFixture) -> None:
    class Odd(SkeinoError): ...

    assert status_for(Odd("odd")) is None
    client = TestClient(app_raising(Odd("odd secret")), raise_server_exceptions=False)

    with caplog.at_level(logging.ERROR, logger="skeino.api._errors"):
        resp = client.get("/boom")

    assert resp.status_code == 500
    assert resp.json() == {"detail": "Internal Server Error"}
    assert any(r.exc_info for r in caplog.records)


def test_mapping_survives_mount() -> None:
    root = FastAPI()
    root.mount("/agent", app_raising(NotFoundError("gone")))
    client = TestClient(root)

    resp = client.get("/agent/boom")

    assert resp.status_code == 404
    assert resp.json() == {"detail": "gone"}


def test_errors_module_has_no_status_attribute() -> None:
    for cls in SUBCLASSES:
        assert not hasattr(cls("x"), "status_code"), cls


def test_error_takes_exactly_one_message() -> None:
    assert str(NotFoundError("m")) == "m"
    with pytest.raises(TypeError):
        NotFoundError()  # type: ignore[call-arg]
    with pytest.raises(TypeError):
        NotFoundError("a", "b")  # type: ignore[call-arg]


def test_str_is_the_message() -> None:
    for cls in SUBCLASSES:
        assert str(cls("the message")) == "the message"
