"""A run's ``config`` can never move it off its thread or requested checkpoint.

LangGraph folds unknown top-level config keys into ``configurable``, over what
is already there, so the thread id from the URL and the request's
``checkpoint`` have to be applied after that fold. Driven against real graphs:
only a real checkpointer shows where state was actually read and written.
"""

from __future__ import annotations

import json
import logging
from typing import Any
from uuid import UUID

import pytest
from fastapi.testclient import TestClient

from tests.real_graphs import ASSISTANT_ID, parse_sse, real_client, user_input

THREAD_PATHS = [
    "/threads/{thread_id}/runs",
    "/threads/{thread_id}/runs/stream",
    "/threads/{thread_id}/runs/wait",
]
STATELESS_PATHS = ["/runs", "/runs/stream", "/runs/wait", "/runs/batch"]
OTHER_MESSAGE = "belongs to the other thread"


def _new_thread(client: TestClient) -> str:
    return str(client.post("/threads", json={}).json()["thread_id"])


def _run(client: TestClient, path: str, thread_id: str, **body: Any) -> str:
    """Run to completion on any run endpoint; return the response body."""
    payload: Any = {"assistant_id": ASSISTANT_ID, **body}
    if path == "/runs/batch":
        payload = [payload]
    response = client.post(path.format(thread_id=thread_id), json=payload)
    assert response.status_code == 200, response.text
    if path.endswith("/runs"):
        run = response.json()
        if path.startswith("/threads/"):
            joined = client.get(f"/threads/{thread_id}/runs/{run['run_id']}/join")
            assert joined.status_code == 200, joined.text
        else:
            assert run["status"] == "success", response.text
    if path.endswith("/stream"):
        names = [name for name, _ in parse_sse(response.text)]
        assert names[-1] == "end", response.text
    return response.text


def _state(client: TestClient, thread_id: str) -> dict[str, Any]:
    response = client.get(f"/threads/{thread_id}/state")
    assert response.status_code == 200, response.text
    state: dict[str, Any] = response.json()
    return state


def _contents(client: TestClient, thread_id: str) -> list[str]:
    values = _state(client, thread_id)["values"]
    return [m["content"] for m in values.get("messages", [])]


def _seeded_thread(client: TestClient) -> str:
    thread_id = _new_thread(client)
    _run(
        client,
        "/threads/{thread_id}/runs/wait",
        thread_id,
        input=user_input(OTHER_MESSAGE),
    )
    return thread_id


def _redirect(shape: str, other: str) -> dict[str, Any]:
    """Config naming ``other`` as the thread, in each place a client can."""
    return {
        "top-level": {"thread_id": other},
        "configurable": {"configurable": {"thread_id": other}},
        "both": {"thread_id": other, "configurable": {"thread_id": other}},
    }[shape]


# --- thread id -------------------------------------------------------------


@pytest.mark.parametrize("shape", ["top-level", "configurable", "both"])
@pytest.mark.parametrize("path", THREAD_PATHS)
def test_config_cannot_move_a_run_to_another_thread(path: str, shape: str) -> None:
    with real_client("echo") as client:
        other = _seeded_thread(client)
        before = _state(client, other)
        thread_id = _new_thread(client)

        body = _run(
            client,
            path,
            thread_id,
            input=user_input("mine"),
            config=_redirect(shape, other),
        )

        assert _state(client, other) == before
        assert _contents(client, thread_id) == ["mine", "echo: mine"]
        assert OTHER_MESSAGE not in body


@pytest.mark.parametrize("shape", ["top-level", "configurable", "both"])
@pytest.mark.parametrize("path", STATELESS_PATHS)
def test_config_cannot_point_a_stateless_run_at_a_thread(path: str, shape: str) -> None:
    with real_client("echo") as client:
        other = _seeded_thread(client)
        before = _state(client, other)

        body = _run(
            client,
            path,
            "",
            input=user_input("mine"),
            config=_redirect(shape, other),
        )

        assert _state(client, other) == before
        assert OTHER_MESSAGE not in body


# --- run identity ----------------------------------------------------------


@pytest.mark.parametrize("path", THREAD_PATHS)
def test_client_metadata_cannot_pass_a_run_off_as_a_resume(path: str) -> None:
    """LangGraph drops the input of a run whose ``metadata.run_id`` matches the
    checkpoint it starts from."""
    config = {"metadata": {"run_id": "parent-run"}}
    with real_client("echo") as client:
        thread_id = _new_thread(client)
        _run(client, path, thread_id, input=user_input("first"), config=config)
        _run(client, path, thread_id, input=user_input("second"), config=config)
        contents = _contents(client, thread_id)

    assert contents == ["first", "echo: first", "second", "echo: second"]


@pytest.mark.parametrize("place", ["metadata", "configurable"])
def test_the_run_identity_is_the_servers(place: str) -> None:
    config = {place: {"run_id": "theirs", "thread_id": "theirs"}}
    with real_client("config_echo") as client:
        thread_id = _new_thread(client)
        base = f"/threads/{thread_id}"
        run = client.post(
            f"{base}/runs",
            json={
                "assistant_id": ASSISTANT_ID,
                "input": user_input(),
                "config": config,
            },
        ).json()
        joined = client.get(f"{base}/runs/{run['run_id']}/join")
        history = client.get(f"{base}/history").json()

    assert joined.status_code == 200, joined.text
    seen = json.loads(joined.json()["messages"][-1]["content"])
    assert seen["run_id"] == run["run_id"]
    assert history
    assert {s["metadata"]["run_id"] for s in history} == {run["run_id"]}


# --- what was ignored is logged --------------------------------------------


@pytest.mark.parametrize("path", THREAD_PATHS)
def test_ignored_config_keys_are_logged_by_name(
    path: str, caplog: pytest.LogCaptureFixture
) -> None:
    config = {
        "thread_id": "secret-thread",
        "metadata": {"run_id": "secret-run"},
        "configurable": {"checkpoint_id": "secret-checkpoint"},
    }
    with real_client("echo") as client:
        thread_id = _new_thread(client)
        _run(client, path, thread_id, input=user_input("one"))
        first = _state(client, thread_id)["checkpoint"]["checkpoint_id"]
        caplog.clear()
        _run(
            client,
            path,
            thread_id,
            input=user_input("two"),
            checkpoint={"checkpoint_id": first},
            config=config,
        )

    (message,) = [r.getMessage() for r in caplog.records if "ignored" in r.getMessage()]
    for name in ("thread_id", "metadata.run_id", "checkpoint_id"):
        assert name in message
    assert thread_id in message
    assert "secret" not in message


def test_a_config_that_overrides_nothing_is_not_logged(
    caplog: pytest.LogCaptureFixture,
) -> None:
    with real_client("echo") as client:
        thread_id = _new_thread(client)
        _run(
            client,
            "/threads/{thread_id}/runs/wait",
            thread_id,
            input=user_input("mine"),
            config={"my_key": 1, "configurable": {"thread_id": thread_id}},
        )

    assert "ignored" not in caplog.text


@pytest.mark.parametrize(
    ("config", "name", "level"),
    [
        ({"run_id": str(UUID(int=1))}, "config.run_id", "INFO"),
        ({"metadata": {"run_id": "parent"}}, "metadata.run_id", "INFO"),
        ({"configurable": {"run_id": "parent"}}, "run_id", "INFO"),
        ({"thread_id": "another"}, "thread_id", "WARNING"),
        ({"configurable": {"checkpoint_id": "x"}}, "checkpoint_id", "WARNING"),
    ],
    ids=["config-run-id", "metadata-run-id", "run-id", "thread-id", "checkpoint"],
)
def test_ignored_keys_are_loud_only_when_they_name_other_state(
    config: dict[str, Any], name: str, level: str, caplog: pytest.LogCaptureFixture
) -> None:
    """A ``RemoteGraph`` forwards its parent's run id on every call."""
    caplog.set_level(logging.INFO, logger="skeino")
    with real_client("echo") as client:
        thread_id = _new_thread(client)
        _run(
            client,
            "/threads/{thread_id}/runs/wait",
            thread_id,
            input=user_input("mine"),
            checkpoint={"checkpoint_ns": "", "checkpoint_map": {}}
            if name == "checkpoint_id"
            else None,
            config=config,
        )

    (record,) = [r for r in caplog.records if "ignored" in r.getMessage()]
    assert record.getMessage().endswith(f": {name}")
    assert record.levelname == level


# --- config.metadata -------------------------------------------------------


@pytest.mark.parametrize(
    "metadata", [5, "x", [["k", "v"]]], ids=["int", "str", "pairs"]
)
@pytest.mark.parametrize("path", [*THREAD_PATHS, "/runs/wait"])
def test_config_metadata_must_be_an_object(path: str, metadata: Any) -> None:
    with real_client("echo") as client:
        response = client.post(
            path.format(thread_id=_new_thread(client)),
            json={
                "assistant_id": ASSISTANT_ID,
                "input": user_input(),
                "config": {"metadata": metadata},
            },
        )

    assert response.status_code == 422, response.text
    assert "config.metadata" in response.text


@pytest.mark.parametrize("metadata", [None, []], ids=["null", "empty-list"])
def test_empty_config_metadata_counts_as_none(metadata: Any) -> None:
    with real_client("echo") as client:
        thread_id = _new_thread(client)
        _run(
            client,
            "/threads/{thread_id}/runs/wait",
            thread_id,
            input=user_input("mine"),
            config={"metadata": metadata},
        )
        contents = _contents(client, thread_id)

    assert contents == ["mine", "echo: mine"]


# --- checkpoint ------------------------------------------------------------


def _coordinate(shape: str, later: str) -> dict[str, Any]:
    """Config pointing somewhere other than the requested checkpoint."""
    key, _, place = shape.partition("@")
    coordinates: dict[str, Any] = {
        "checkpoint_id": {"checkpoint_id": later},
        "checkpoint_ns": {"checkpoint_ns": "elsewhere"},
        # LangGraph consults the map only for a namespace the config names.
        "checkpoint_map": {"checkpoint_ns": "", "checkpoint_map": {"": later}},
    }[key]
    return coordinates if place == "top" else {"configurable": coordinates}


@pytest.mark.parametrize(
    "shape",
    [
        f"{key}@{place}"
        for key in ("checkpoint_id", "checkpoint_ns", "checkpoint_map")
        for place in ("top", "configurable")
    ],
)
@pytest.mark.parametrize("path", THREAD_PATHS)
def test_the_requested_checkpoint_wins_over_config(path: str, shape: str) -> None:
    wait = "/threads/{thread_id}/runs/wait"
    with real_client("echo") as client:
        thread_id = _new_thread(client)
        _run(client, wait, thread_id, input=user_input("one"))
        first = _state(client, thread_id)["checkpoint"]["checkpoint_id"]
        _run(client, wait, thread_id, input=user_input("two"))
        later = _state(client, thread_id)["checkpoint"]["checkpoint_id"]

        _run(
            client,
            path,
            thread_id,
            input=user_input("three"),
            checkpoint={"checkpoint_id": first},
            config=_coordinate(shape, later),
        )
        contents = _contents(client, thread_id)

    # Forked from ``first``: the second turn is not in this branch.
    assert contents == ["one", "echo: one", "three", "echo: three"]


@pytest.mark.parametrize("path", THREAD_PATHS)
def test_the_request_checkpoint_cannot_name_another_thread(path: str) -> None:
    with real_client("echo") as client:
        other = _seeded_thread(client)
        before = _state(client, other)
        thread_id = _new_thread(client)

        body = _run(
            client,
            path,
            thread_id,
            input=user_input("mine"),
            checkpoint={"thread_id": other},
        )

        assert _state(client, other) == before
        assert _contents(client, thread_id) == ["mine", "echo: mine"]
        assert OTHER_MESSAGE not in body


# --- what must still reach the graph ---------------------------------------


def _echoed_config(client: TestClient, path: str, config: dict[str, Any]) -> Any:
    thread_id = _new_thread(client)
    body = _run(client, path, thread_id, input=user_input(), config=config)
    if path.endswith("/stream"):
        state = [data for name, data in parse_sse(body) if name == "values"][-1]
    else:
        state = json.loads(body)
    return thread_id, json.loads(state["messages"][-1]["content"])


@pytest.mark.parametrize(
    "path",
    [
        "/threads/{thread_id}/runs/wait",
        "/runs/wait",
        "/threads/{thread_id}/runs/stream",
        "/runs/stream",
    ],
)
def test_custom_config_keys_still_reach_the_graph(path: str) -> None:
    config = {"my_key": "custom", "configurable": {"user_id": "u"}}
    with real_client("config_echo") as client:
        thread_id, seen = _echoed_config(client, path, config)

    assert seen["my_key"] == "custom"
    assert seen["user_id"] == "u"
    if path.startswith("/threads/"):
        assert seen["thread_id"] == thread_id


def test_top_level_custom_key_still_overrides_configurable() -> None:
    """As on a LangGraph server, for keys skeino does not own."""
    config = {"user_id": "top", "configurable": {"user_id": "nested"}}
    with real_client("config_echo") as client:
        _, seen = _echoed_config(client, "/threads/{thread_id}/runs/wait", config)

    assert seen["user_id"] == "top"


def test_graph_sees_the_url_thread_whatever_config_says() -> None:
    config = {"thread_id": "not-this-one", "my_key": "custom"}
    with real_client("config_echo") as client:
        thread_id, seen = _echoed_config(
            client, "/threads/{thread_id}/runs/wait", config
        )

    assert seen["thread_id"] == thread_id
    assert seen["my_key"] == "custom"
