"""The output filter fails closed whatever shape a chunk or state takes.

Graphs hiding state behind an output schema produce list deltas, list-state or
bare-value subgraphs and reserved-looking names; graphs hiding nothing check
that nothing is withheld from them.
"""

from __future__ import annotations

from collections.abc import AsyncIterator
from types import SimpleNamespace
from typing import Any

import pytest
from fastapi.testclient import TestClient

from tests.real_graphs import (
    ASSISTANT_ID,
    INTERNAL_VALUE,
    parse_sse,
    real_client,
    user_input,
)

# Graphs whose hidden state shows at the root, and those that only show it in a
# subgraph's own events and checkpoints.
ROOT_SHAPE_GRAPHS = ["command_list", "subgraph_command_list"]
NESTED_SHAPE_GRAPHS = ["subgraph_list_state", "subgraph_entrypoint"]
STREAM_CASES = [
    *((graph, subgraphs) for graph in ROOT_SHAPE_GRAPHS for subgraphs in (False, True)),
    *((graph, True) for graph in NESTED_SHAPE_GRAPHS),
]


def _new_thread(client: TestClient) -> str:
    return str(client.post("/threads", json={}).json()["thread_id"])


def _stream(
    client: TestClient, path: str, modes: list[str], **extra: Any
) -> list[tuple[str, Any]]:
    response = client.post(
        path,
        json={
            "assistant_id": ASSISTANT_ID,
            "input": user_input(),
            "stream_mode": modes,
            **extra,
        },
    )
    assert response.status_code == 200, response.text
    events = parse_sse(response.text)
    assert events[-1][0] == "end", response.text
    return events


def _data(events: list[tuple[str, Any]], mode: str) -> list[tuple[str, Any]]:
    return [(n, d) for n, d in events if n == mode or n.startswith(f"{mode}|")]


@pytest.mark.parametrize("stateless", [False, True], ids=["thread", "stateless"])
@pytest.mark.parametrize(
    "modes", [["updates"], ["values"], ["updates", "values"]], ids="+".join
)
@pytest.mark.parametrize(("graph_name", "subgraphs"), STREAM_CASES)
def test_hidden_state_never_reaches_the_stream(
    graph_name: str, modes: list[str], subgraphs: bool, stateless: bool
) -> None:
    with real_client(graph_name) as client:
        path = (
            "/runs/stream"
            if stateless
            else f"/threads/{_new_thread(client)}/runs/stream"
        )
        events = _stream(client, path, modes, stream_subgraphs=subgraphs)

    # ``metadata`` echoes the request; only the graph's own output is at issue.
    for mode in modes:
        assert _data(events, mode), events
        assert INTERNAL_VALUE not in str(_data(events, mode))


def test_command_list_update_keeps_its_output_keys() -> None:
    with real_client("command_list") as client:
        events = _stream(
            client, f"/threads/{_new_thread(client)}/runs/stream", ["updates"]
        )

    ((_, update),) = _data(events, "updates")
    # Still a list, as LangGraph shaped it, with each item filtered on its own.
    first, hidden, second = update["reply"]
    assert [m["content"] for m in first["messages"]] == ["echo: hi"]
    assert hidden == {}
    assert [m["content"] for m in second["messages"]] == ["again"]


def test_subgraph_command_list_keeps_its_output_keys_under_the_namespace() -> None:
    with real_client("subgraph_command_list") as client:
        events = _stream(
            client,
            f"/threads/{_new_thread(client)}/runs/stream",
            ["updates"],
            stream_subgraphs=True,
        )

    (inner,) = [d for n, d in events if n.startswith("updates|inner:")]
    first, hidden, second = inner["reply"]
    assert [m["content"] for m in first["messages"]] == ["echo: hi"]
    assert hidden == {}
    assert [m["content"] for m in second["messages"]] == ["again"]


def test_a_node_named_like_a_reserved_channel_is_still_filtered() -> None:
    with real_client("dunder_node") as client:
        events = _stream(
            client, f"/threads/{_new_thread(client)}/runs/stream", ["updates"]
        )

    ((_, update),) = _data(events, "updates")
    assert list(update["__reply__"]) == ["messages"]


def test_dropping_a_stream_event_is_logged_without_its_content(
    caplog: pytest.LogCaptureFixture,
) -> None:
    with real_client("subgraph_list_state") as client:
        _stream(
            client,
            f"/threads/{_new_thread(client)}/runs/stream",
            ["values"],
            stream_subgraphs=True,
        )

    assert "dropped a values event of type list" in caplog.text
    assert INTERNAL_VALUE not in caplog.text


@pytest.mark.parametrize(
    ("graph_name", "values", "updates"),
    [
        ("entrypoint_text", "answer", {"answer": "answer"}),
        ("list_state", ["added"], {"step": ["added"]}),
    ],
)
def test_a_graph_without_output_keys_streams_whatever_shape_it_has(
    graph_name: str, values: Any, updates: dict[str, Any]
) -> None:
    with real_client(graph_name) as client:
        events = _stream(
            client,
            f"/threads/{_new_thread(client)}/runs/stream",
            ["values", "updates"],
            input={"q": "hi"} if graph_name == "entrypoint_text" else [],
        )

    assert _data(events, "values")[-1][1] == values
    assert _data(events, "updates")[-1][1] == updates


def test_replayed_events_are_filtered_too() -> None:
    with real_client("command_list") as client:
        thread_id = _new_thread(client)
        events = _stream(
            client,
            f"/threads/{thread_id}/runs/stream",
            ["updates"],
            stream_resumable=True,
        )
        run_id = next(d for n, d in events if n == "metadata")["run_id"]
        replayed = client.get(
            f"/threads/{thread_id}/runs/{run_id}/stream",
            headers={"Last-Event-ID": "-1"},
        )

    replayed_updates = _data(parse_sse(replayed.text), "updates")
    assert replayed_updates, replayed.text
    assert INTERNAL_VALUE not in str(replayed_updates)


@pytest.mark.parametrize("graph_name", ROOT_SHAPE_GRAPHS)
def test_run_output_and_thread_reads_hide_internal_state(graph_name: str) -> None:
    body = {"assistant_id": ASSISTANT_ID, "input": user_input()}
    with real_client(graph_name) as client:
        thread_id = _new_thread(client)
        base = f"/threads/{thread_id}"
        waited = client.post(f"{base}/runs/wait", json=body)
        run = client.post(f"{base}/runs", json=body).json()
        responses = [
            waited,
            client.get(f"{base}/runs/{run['run_id']}/join"),
            client.get(f"{base}/runs/{run['run_id']}/stream"),
            client.post("/runs/wait", json=body),
            client.post("/runs/batch", json=[body]),
            client.get(base),
            client.post("/threads/search", json={"ids": [thread_id]}),
            client.get(f"{base}/history"),
            client.post(f"{base}/history", json={"limit": 10}),
        ]

    for response in responses:
        assert response.status_code == 200, response.text
    for response in responses:
        assert INTERNAL_VALUE not in response.text, response.url


def test_a_list_state_subgraph_is_withheld_and_logged_without_its_content(
    caplog: pytest.LogCaptureFixture,
) -> None:
    with real_client("subgraph_list_state") as client:
        thread_id = _new_thread(client)
        events = _stream(
            client,
            f"/threads/{thread_id}/runs/stream",
            ["updates", "values"],
            stream_subgraphs=True,
            durability="sync",
        )
        namespace = next(n for n, _ in events if "|" in n).split("|", 1)[1]
        response = client.post(
            f"/threads/{thread_id}/history",
            json={"limit": 10, "checkpoint": {"checkpoint_ns": namespace}},
        )

    assert response.status_code == 200, response.text
    snapshots = response.json()
    assert snapshots, "the subgraph checkpoints were not read"
    assert INTERNAL_VALUE not in response.text
    assert [s["values"] for s in snapshots] == [{}] * len(snapshots)
    # The subgraph's ``updates`` still name its node; its ``values`` name no
    # state keys, so no such event is sent at all.
    assert not _data([(n, d) for n, d in events if "|" in n], "values"), events
    assert "list values of a checkpoint" in caplog.text
    assert INTERNAL_VALUE not in caplog.text


async def _list_state(*_args: Any, **_kwargs: Any) -> AsyncIterator[Any]:
    yield SimpleNamespace(values=[{"internal": INTERNAL_VALUE}])


def _end_every_run_on_a_list(client: TestClient) -> None:
    client.app.state.skeino.run_ops._graph.aget_state_history = _list_state  # type: ignore[attr-defined]


@pytest.mark.parametrize("endpoint", ["wait", "join"])
def test_run_output_that_is_not_a_mapping_is_withheld(endpoint: str) -> None:
    """No real graph with an output schema ends on one; the filter still holds."""
    body = {"assistant_id": ASSISTANT_ID, "input": user_input()}
    with real_client("typed_output") as client:
        thread_id = _new_thread(client)
        _end_every_run_on_a_list(client)
        if endpoint == "wait":
            response = client.post(f"/threads/{thread_id}/runs/wait", json=body)
        else:
            run = client.post(f"/threads/{thread_id}/runs", json=body).json()
            response = client.get(f"/threads/{thread_id}/runs/{run['run_id']}/join")

    assert response.status_code == 200, response.text
    assert response.json() is None


def test_joined_stream_withholds_and_logs_a_non_mapping_output(
    caplog: pytest.LogCaptureFixture,
) -> None:
    body = {"assistant_id": ASSISTANT_ID, "input": user_input()}
    with real_client("typed_output") as client:
        thread_id = _new_thread(client)
        _end_every_run_on_a_list(client)
        run = client.post(f"/threads/{thread_id}/runs", json=body).json()
        response = client.get(f"/threads/{thread_id}/runs/{run['run_id']}/stream")

    assert [name for name, _ in parse_sse(response.text)] == ["end"], response.text
    assert "dropped a state snapshot of type list" in caplog.text
    assert INTERNAL_VALUE not in caplog.text


# --- graphs that hide nothing are not affected -----------------------------


def test_a_task_in_a_graph_hiding_nothing_streams_its_value() -> None:
    with real_client("task") as client:
        events = _stream(
            client, f"/threads/{_new_thread(client)}/runs/stream", ["updates"]
        )

    assert ("updates", {"shout": "HI"}) in events


def test_a_task_under_an_output_schema_streams_no_bare_value() -> None:
    with real_client("task_typed_output") as client:
        events = _stream(
            client, f"/threads/{_new_thread(client)}/runs/stream", ["updates"]
        )

    assert ("updates", {"shout": None}) in events


def test_a_list_state_subgraph_of_a_graph_hiding_nothing_is_not_withheld() -> None:
    with real_client("plain_subgraph_list_state") as client:
        thread_id = _new_thread(client)
        events = _stream(
            client,
            f"/threads/{thread_id}/runs/stream",
            ["updates", "values"],
            stream_subgraphs=True,
            durability="sync",
        )
        namespace = next(n for n, _ in events if "|" in n).split("|", 1)[1]
        history = client.post(
            f"/threads/{thread_id}/history",
            json={"limit": 10, "checkpoint": {"checkpoint_ns": namespace}},
        ).json()

    nested = [(n.split("|")[0], d) for n, d in events if "|" in n]
    assert ("values", ["seed", "added"]) in nested
    assert ("updates", {"step": ["added"]}) in nested
    assert history[0]["values"] == ["seed", "added"]


# --- reserved names are matched exactly ------------------------------------


@pytest.mark.parametrize(
    "graph_name", ["metadata_node", "metadata_node_cached", "dunder_key"]
)
def test_a_reserved_looking_name_does_not_get_past_the_filter(
    graph_name: str,
) -> None:
    with real_client(graph_name) as client:
        thread_id = _new_thread(client)
        events = _stream(
            client, f"/threads/{thread_id}/runs/stream", ["updates", "values"]
        )
        waited = client.post(
            "/runs/wait",
            json={"assistant_id": ASSISTANT_ID, "input": user_input()},
        )

    assert INTERNAL_VALUE not in str(_data(events, "updates") + _data(events, "values"))
    assert INTERNAL_VALUE not in waited.text


# --- an output schema naming nothing ---------------------------------------


def test_an_empty_output_schema_lets_no_state_out() -> None:
    with real_client("empty_output") as client:
        thread_id = _new_thread(client)
        events = _stream(
            client, f"/threads/{thread_id}/runs/stream", ["updates", "values"]
        )
        history = client.get(f"/threads/{thread_id}/history").json()

    assert _data(events, "updates") and _data(events, "values"), events
    assert INTERNAL_VALUE not in str(_data(events, "updates") + _data(events, "values"))
    assert history
    assert all(snapshot["values"] == {} for snapshot in history)


# --- stateless run output, and history without output keys -----------------


@pytest.mark.parametrize("path", ["/runs/wait", "/runs/batch"])
def test_stateless_output_that_is_not_a_mapping_is_withheld(path: str) -> None:
    """No real graph with an output schema returns one; the filter still holds."""

    async def list_result(*_args: Any, **_kwargs: Any) -> Any:
        return [{"internal": INTERNAL_VALUE}]

    body: Any = {"assistant_id": ASSISTANT_ID, "input": user_input()}
    with real_client("typed_output") as client:
        client.app.state.skeino.run_ops._graph.ainvoke = list_result  # type: ignore[attr-defined]
        response = client.post(path, json=[body] if path == "/runs/batch" else body)

    assert response.status_code == 200, response.text
    assert INTERNAL_VALUE not in response.text


def test_history_of_a_graph_without_output_keys_keeps_its_list_state() -> None:
    with real_client("list_state") as client:
        thread_id = _new_thread(client)
        _stream(
            client,
            f"/threads/{thread_id}/runs/stream",
            ["values"],
            input=[],
            durability="sync",
        )
        history = client.get(f"/threads/{thread_id}/history").json()

    assert history[0]["values"] == ["added"]


def test_list_items_of_a_graph_hiding_nothing_are_not_emptied() -> None:
    with real_client("plain_subgraph_messages") as client:
        events = _stream(
            client,
            f"/threads/{_new_thread(client)}/runs/stream",
            ["updates"],
            stream_subgraphs=True,
        )

    ((_, update),) = [(n, d) for n, d in events if n.startswith("updates|")]
    assert [m["content"] for m in update["step"]] == ["from the subgraph"]


def test_a_functional_api_task_streams_its_value_whatever_the_return_type() -> None:
    with real_client("entrypoint_model") as client:
        events = _stream(
            client,
            f"/threads/{_new_thread(client)}/runs/stream",
            ["updates"],
            input={"q": "hi"},
        )

    assert ("updates", {"shout": "HI"}) in events


@pytest.mark.parametrize(
    ("graph_name", "graph_input", "output"),
    [("entrypoint_text", {"q": "hi"}, "answer"), ("list_state", [], ["added"])],
)
def test_joined_stream_sends_output_that_is_not_a_mapping(
    graph_name: str, graph_input: Any, output: Any
) -> None:
    with real_client(graph_name) as client:
        thread_id = _new_thread(client)
        run = client.post(
            f"/threads/{thread_id}/runs",
            json={"assistant_id": ASSISTANT_ID, "input": graph_input},
        ).json()
        response = client.get(f"/threads/{thread_id}/runs/{run['run_id']}/stream")

    events = parse_sse(response.text)
    assert [name for name, _ in events] == ["values", "end"], response.text
    assert events[0][1] == output
