"""A run's graph is told which assistant and graph it is running.

A LangGraph server puts both in the run config, so graphs written for it can
read them, and ``runtime.server_info`` is filled in. They come from the server:
nothing the client sends replaces them.
"""

from __future__ import annotations

import json
import logging
from typing import Any

import pytest
from fastapi.testclient import TestClient

from tests.real_graphs import ASSISTANT_ID, parse_sse, real_client, user_input

PATHS = [
    "/threads/{thread_id}/runs/wait",
    "/threads/{thread_id}/runs/stream",
    "/runs/wait",
    "/runs/stream",
    "/runs/batch",
]


def _assistant_uuid(client: TestClient) -> str:
    return str(client.get(f"/assistants/{ASSISTANT_ID}").json()["assistant_id"])


def _seen(
    client: TestClient, path: str, assistant_id: str = ASSISTANT_ID, **body: Any
) -> dict[str, Any]:
    """Run the echo graph on ``path`` and return what its node saw."""
    thread_id = client.post("/threads", json={}).json()["thread_id"]
    payload: Any = {"assistant_id": assistant_id, "input": user_input(), **body}
    response = client.post(
        path.format(thread_id=thread_id),
        json=[payload] if path == "/runs/batch" else payload,
    )
    assert response.status_code == 200, response.text
    if path.endswith("/stream"):
        state = [d for n, d in parse_sse(response.text) if n == "values"][-1]
    elif path == "/runs/batch":
        state = response.json()[0]
    else:
        state = response.json()
    seen: dict[str, Any] = json.loads(state["messages"][-1]["content"])
    return seen


@pytest.mark.parametrize("path", PATHS)
def test_a_graph_is_told_its_assistant_and_graph(path: str) -> None:
    with real_client("identity_echo") as client:
        ids = [_assistant_uuid(client), ASSISTANT_ID]
        seen = _seen(client, path)

    assert seen == {"configurable": ids, "metadata": ids, "server_info": ids}


def test_the_assistant_may_be_named_by_its_uuid() -> None:
    with real_client("identity_echo") as client:
        uuid = _assistant_uuid(client)
        seen = _seen(client, "/threads/{thread_id}/runs/wait", assistant_id=uuid)

    assert seen["configurable"] == [uuid, ASSISTANT_ID]


@pytest.mark.parametrize(
    "config",
    [
        {"configurable": {"assistant_id": "theirs", "graph_id": "theirs"}},
        {"assistant_id": "theirs", "graph_id": "theirs"},
        {"metadata": {"assistant_id": "theirs", "graph_id": "theirs"}},
    ],
    ids=["configurable", "top-level", "metadata"],
)
def test_a_client_cannot_replace_them(
    config: dict[str, Any], caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO, logger="skeino")
    with real_client("identity_echo") as client:
        ids = [_assistant_uuid(client), ASSISTANT_ID]
        seen = _seen(client, "/threads/{thread_id}/runs/wait", config=config)

    assert seen == {"configurable": ids, "metadata": ids, "server_info": ids}
    (record,) = [r for r in caplog.records if "ignored" in r.getMessage()]
    assert record.levelname == "INFO"
    assert "assistant_id" in record.getMessage()
    assert "theirs" not in record.getMessage()


@pytest.mark.parametrize(
    "config",
    [
        {"configurable": {"graph_id": "theirs"}},
        {"metadata": {"graph_id": "theirs"}},
        {"graph_id": "theirs"},
    ],
    ids=["configurable", "metadata", "top-level"],
)
def test_a_replaced_graph_id_alone_is_logged(
    config: dict[str, Any], caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO, logger="skeino")
    with real_client("identity_echo") as client:
        _seen(client, "/threads/{thread_id}/runs/wait", config=config)

    (record,) = [r for r in caplog.records if "ignored" in r.getMessage()]
    name = "metadata.graph_id" if "metadata" in config else "graph_id"
    assert record.getMessage().endswith(f": {name}")
    assert "theirs" not in record.getMessage()


def test_a_client_sending_the_servers_own_values_is_not_logged(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A ``RemoteGraph`` forwards its parent's ids on every call."""
    caplog.set_level(logging.INFO, logger="skeino")
    with real_client("identity_echo") as client:
        ids = {"assistant_id": _assistant_uuid(client), "graph_id": ASSISTANT_ID}
        _seen(
            client,
            "/threads/{thread_id}/runs/wait",
            config={"configurable": ids, "metadata": ids},
        )

    assert "ignored" not in caplog.text


def test_a_background_run_is_told_them() -> None:
    with real_client("identity_echo") as client:
        ids = [_assistant_uuid(client), ASSISTANT_ID]
        thread_id = client.post("/threads", json={}).json()["thread_id"]
        run = client.post(
            f"/threads/{thread_id}/runs",
            json={"assistant_id": ASSISTANT_ID, "input": user_input()},
        ).json()
        joined = client.get(f"/threads/{thread_id}/runs/{run['run_id']}/join").json()

    seen = json.loads(joined["messages"][-1]["content"])
    assert seen == {"configurable": ids, "metadata": ids, "server_info": ids}


def test_a_run_from_a_checkpoint_is_told_them() -> None:
    with real_client("identity_echo") as client:
        ids = [_assistant_uuid(client), ASSISTANT_ID]
        thread_id = client.post("/threads", json={}).json()["thread_id"]
        client.post(
            f"/threads/{thread_id}/runs/wait",
            json={"assistant_id": ASSISTANT_ID, "input": user_input()},
        )
        first = client.get(f"/threads/{thread_id}/history").json()[-1]["checkpoint"]
        response = client.post(
            f"/threads/{thread_id}/runs/wait",
            json={
                "assistant_id": ASSISTANT_ID,
                "input": user_input("again"),
                "checkpoint": first,
            },
        )

    seen = json.loads(response.json()["messages"][-1]["content"])
    assert seen == {"configurable": ids, "metadata": ids, "server_info": ids}


def test_checkpoints_a_run_writes_carry_them() -> None:
    with real_client("identity_echo") as client:
        thread_id = client.post("/threads", json={}).json()["thread_id"]
        client.post(
            f"/threads/{thread_id}/runs/wait",
            json={
                "assistant_id": ASSISTANT_ID,
                "input": user_input(),
                "config": {"metadata": {"assistant_id": "theirs"}},
            },
        )
        uuid = _assistant_uuid(client)
        history = client.get(f"/threads/{thread_id}/history").json()

    assert history
    assert {
        (s["metadata"]["assistant_id"], s["metadata"]["graph_id"]) for s in history
    } == {(uuid, ASSISTANT_ID)}
