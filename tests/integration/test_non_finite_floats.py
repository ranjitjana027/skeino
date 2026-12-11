"""NaN and Infinity in graph state reach clients as valid JSON (``null``).

A bare ``NaN``/``Infinity`` token is not JSON (RFC 8259): a strict consumer
(a browser's ``JSON.parse``, a Go gateway) rejects the whole event. Every
response here is parsed strictly, so a regression fails loudly.
"""

from __future__ import annotations

import json
from typing import Any

import pytest

from tests.real_graphs import ASSISTANT_ID, real_client, user_input

EXPECTED_NESTED = {"bounds": [None, None, 1.5], "inner": {"x": None}}


def _reject_constant(token: str) -> Any:
    raise ValueError(f"non-JSON constant {token!r} in output")


def strict_loads(raw: str) -> Any:
    """``json.loads`` that refuses ``NaN``/``Infinity``/``-Infinity`` tokens."""
    return json.loads(raw, parse_constant=_reject_constant)


def _strict_sse(body: str) -> list[tuple[str, Any]]:
    events: list[tuple[str, Any]] = []
    for frame in body.split("\n\n"):
        name: str | None = None
        data: str | None = None
        for line in frame.splitlines():
            if line.startswith("event: "):
                name = line[len("event: ") :]
            elif line.startswith("data: "):
                data = line[len("data: ") :]
        if name is not None:
            events.append((name, strict_loads(data) if data else None))
    return events


@pytest.mark.parametrize("stateless", [False, True], ids=["thread", "stateless"])
def test_stream_events_carry_null_for_non_finite_floats(stateless: bool) -> None:
    with real_client("non_finite") as client:
        if stateless:
            path = "/runs/stream"
        else:
            thread_id = client.post("/threads", json={}).json()["thread_id"]
            path = f"/threads/{thread_id}/runs/stream"
        response = client.post(
            path,
            json={
                "assistant_id": ASSISTANT_ID,
                "input": user_input(),
                "stream_mode": ["values", "updates"],
            },
        )
    assert response.status_code == 200, response.text
    events = _strict_sse(response.text)
    assert events[-1][0] == "end", response.text
    final_values = [data for name, data in events if name == "values"][-1]
    assert final_values["ratio"] is None
    assert final_values["nested"] == EXPECTED_NESTED
    update = next(data for name, data in events if name == "updates")
    assert update["compute"]["ratio"] is None
    assert update["compute"]["nested"] == EXPECTED_NESTED


def test_wait_and_state_return_null_for_non_finite_floats() -> None:
    with real_client("non_finite") as client:
        thread_id = client.post("/threads", json={}).json()["thread_id"]
        waited = client.post(
            f"/threads/{thread_id}/runs/wait",
            json={"assistant_id": ASSISTANT_ID, "input": user_input()},
        )
        assert waited.status_code == 200, waited.text
        output = strict_loads(waited.text)
        assert output["ratio"] is None
        assert output["nested"] == EXPECTED_NESTED

        state = client.get(f"/threads/{thread_id}/state")
        assert state.status_code == 200, state.text
        values = strict_loads(state.text)["values"]
        assert values["ratio"] is None
        assert values["nested"] == EXPECTED_NESTED

        history = client.post(f"/threads/{thread_id}/history", json={})
        assert history.status_code == 200, history.text
        assert strict_loads(history.text)[0]["values"]["ratio"] is None
