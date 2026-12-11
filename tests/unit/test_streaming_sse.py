"""Tests for SSE encoding and retry classification."""

import json

import pytest

from skeino.streaming import (
    STREAM_MAX_RETRIES,
    STREAM_RETRY_BACKOFF_SECS,
    is_retriable_stream_error,
    sse_event,
)


def test_sse_event_shape() -> None:
    chunk = sse_event("values", {"a": 1}, 7)
    assert chunk.startswith("id: 7\n")
    assert "event: values\n" in chunk
    assert chunk.endswith("\n\n")
    data_line = next(line for line in chunk.splitlines() if line.startswith("data: "))
    payload = json.loads(data_line[6:])
    assert payload == {"a": 1}


@pytest.mark.parametrize("line_break", ["\n", "\r", "\r\n"])
def test_sse_event_rejects_a_line_break_in_the_event_name(line_break: str) -> None:
    forged = f"updates{line_break}event: end timeout"
    with pytest.raises(ValueError, match="line break") as raised:
        sse_event(forged, {}, 1)
    # The message reaches the client and drives the retry decision, so it must
    # not echo the name: "timeout" in it would re-run the graph.
    assert "timeout" not in str(raised.value)
    assert not is_retriable_stream_error(raised.value)


def _reject_constant(token: str) -> object:
    raise ValueError(f"non-JSON constant {token!r} in SSE data")


def test_sse_event_maps_non_finite_floats_to_null() -> None:
    chunk = sse_event(
        "values",
        {
            "x": float("nan"),
            "nested": {"bounds": [float("inf"), float("-inf"), 2.5]},
            "rows": [{"r": float("nan")}],
        },
        1,
    )
    data_line = next(line for line in chunk.splitlines() if line.startswith("data: "))
    payload = json.loads(data_line[6:], parse_constant=_reject_constant)
    assert payload == {
        "x": None,
        "nested": {"bounds": [None, None, 2.5]},
        "rows": [{"r": None}],
    }


@pytest.mark.parametrize("value", [float("nan"), float("inf"), float("-inf")])
def test_sse_event_maps_a_bare_non_finite_payload_to_null(value: float) -> None:
    assert "data: null\n" in sse_event("custom", value, None)


def test_retry_constants_have_sensible_defaults() -> None:
    assert STREAM_MAX_RETRIES >= 1
    assert STREAM_RETRY_BACKOFF_SECS > 0


def test_is_retriable_stream_error_detects_transient_classes() -> None:
    assert is_retriable_stream_error(TimeoutError("read timed out"))
    assert is_retriable_stream_error(OSError("connection reset"))
    assert is_retriable_stream_error(Exception("ssl handshake failed"))
    assert is_retriable_stream_error(Exception("could not receive data from server"))


def test_is_retriable_stream_error_skips_permanent_errors() -> None:
    assert not is_retriable_stream_error(ValueError("bad input"))
    assert not is_retriable_stream_error(KeyError("missing"))
