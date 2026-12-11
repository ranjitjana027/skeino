"""Server-sent-event encoding and stream-retry classification."""

import json
import logging
from typing import Final

from skeino.schemas import JsonValue
from skeino.serialization import finite_json

logger = logging.getLogger(__name__)

STREAM_MAX_RETRIES: Final[int] = 3
STREAM_RETRY_BACKOFF_SECS: Final[float] = 2.0


def _json_dumps(payload: JsonValue) -> str:
    """Serialize a payload for SSE output as strict JSON.

    Non-finite floats become ``null``; ``allow_nan=False`` then makes any that
    slip past ``finite_json`` raise instead of emitting a bare ``NaN`` token.
    """
    return json.dumps(finite_json(payload), separators=(",", ":"), allow_nan=False)


def sse_event(event: str, data: JsonValue, event_id: int | None) -> str:
    """Format a server-sent event chunk.

    ``event_id`` of ``None`` omits the ``id:`` line — for an event synthesised
    after the fact (e.g. a finished run's final state on join), which has no
    place in the run's event sequence and so cannot be resumed from.

    Raises ``ValueError`` for an event name with a line break: names carry graph
    node names (subgraph namespaces), and a line break would let one write
    further SSE fields or frames.
    """
    if "\r" in event or "\n" in event:
        logger.error("Rejected SSE event name with a line break: %r", event)
        # Without the name: the message reaches the client, and
        # ``is_retriable_stream_error`` matches words in it.
        raise ValueError("SSE event name contains a line break; rename the graph node")
    body = f"event: {event}\ndata: {_json_dumps(data)}\n\n"
    return body if event_id is None else f"id: {event_id}\n{body}"


def is_retriable_stream_error(exc: BaseException) -> bool:
    """Return True for transient errors worth retrying during graph streaming."""
    msg = str(exc).lower()
    if "timeout" in msg or "timed out" in msg:
        return True
    if "ssl" in msg or "syscall" in msg or "connection" in msg:
        return True
    if "could not receive data from server" in msg:
        return True
    return False
