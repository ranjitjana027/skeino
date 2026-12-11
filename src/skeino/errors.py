"""Framework-free domain errors raised by skeino's core (#187).

The core (``ops``, ``persistence``) raises these instead of an HTTP
framework's exception type, so it can run under any web framework.
Each class names a kind of failure, never a status code: translating a failure
into a transport response is the api edge's job
(:mod:`skeino.api._errors` for FastAPI).

Every error is constructed with one positional message; ``str(exc)`` is that
message, and it becomes the client-facing ``detail``, so it should not carry
internal state. Exceptions, kept from before #187: during a stateless wait
or batch run, any non-skeino exception (from the graph or the store) is
relayed as an ``OperationFailedError`` carrying its own text, and a failed
thread run relays its stored error text.
"""

from __future__ import annotations

__all__ = [
    "ConflictError",
    "InvalidInputError",
    "InvalidRequestError",
    "NotFoundError",
    "OperationFailedError",
    "SkeinoError",
]


class SkeinoError(Exception):
    """Base of every skeino domain error.

    Raise a subclass; the base itself names no failure kind.
    """

    def __init__(self, message: str) -> None:
        """Take exactly one client-facing message, so mypy checks every raise."""
        super().__init__(message)


class NotFoundError(SkeinoError):
    """A referenced resource (thread, run, assistant, checkpoint) does not exist."""


class ConflictError(SkeinoError):
    """The request clashes with the resource's current state (exists, busy, wrong status)."""


class InvalidRequestError(SkeinoError):
    """The request is malformed or asks for something the server cannot do as phrased."""


class InvalidInputError(SkeinoError):
    """The request is well-formed but a supplied value fails validation."""


class OperationFailedError(SkeinoError):
    """The server tried to perform a valid request and failed."""
