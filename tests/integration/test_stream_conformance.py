"""Streaming conformance against real LangGraph graphs.

The contract is the upstream LangGraph server's SSE protocol (what
``langgraph-sdk`` clients parse), checked mode by mode with graphs from
``tests/real_graphs.py``, so chunk shapes are exactly what LangGraph emits:

* every stream opens with ``metadata`` and closes with ``end``;
* each requested mode yields events named after it (``messages-tuple`` is
  delivered as ``messages``; subgraph events as ``mode|namespace``);
* payloads have the mode's shape; ``values``/``updates`` honour the graph's
  ``output_schema`` while ``__interrupt__`` always passes through.
"""

from __future__ import annotations

from typing import Any

import pytest
from fastapi.testclient import TestClient

from tests.real_graphs import (
    ASSISTANT_ID,
    FAKE_LLM_REPLY,
    TOOL_CALL_ARG_FRAGMENTS,
    TOOL_CALL_ID,
    gate,
    parse_sse,
    real_client,
    user_input,
    wait_until_gated,
)

Events = list[tuple[str, Any]]


# Event names each requested mode may produce (upstream langgraph_api/stream.py).
MODE_EVENTS: dict[str, set[str]] = {
    "values": {"values"},
    "updates": {"updates"},
    "messages": {"messages/metadata", "messages/partial", "messages/complete"},
    "messages-tuple": {"messages"},
    "custom": {"custom"},
    "events": {"events"},
    "debug": {"debug"},
    "tasks": {"tasks"},
    "checkpoints": {"checkpoints"},
}
ALL_MODES = list(MODE_EVENTS)


def _stream(
    client: TestClient, stream_mode: list[str], *, path: str | None = None, **body: Any
) -> Events:
    if path is None:
        thread_id = client.post("/threads", json={}).json()["thread_id"]
        path = f"/threads/{thread_id}/runs/stream"
    payload = {"input": user_input(), **body}
    response = client.post(
        path,
        json={"assistant_id": ASSISTANT_ID, "stream_mode": stream_mode, **payload},
    )
    assert response.status_code == 200, response.text
    return parse_sse(response.text)


def _names(events: Events) -> list[str]:
    return [name for name, _ in events]


def _data(events: Events, name: str) -> list[Any]:
    return [data for event, data in events if event == name]


# --- framing ---------------------------------------------------------------


@pytest.mark.parametrize("mode", ALL_MODES)
def test_stream_is_framed_by_metadata_and_end(mode: str) -> None:
    with real_client("fake_llm") as client:
        events = _stream(client, [mode])
    names = _names(events)
    assert names[0] == "metadata"
    assert names[-1] == "end"
    assert names.count("metadata") == names.count("end") == 1
    assert events[-1][1]["status"] == "success"


@pytest.mark.parametrize("mode", ALL_MODES)
def test_requested_mode_produces_only_its_own_events(mode: str) -> None:
    # ``custom`` needs a graph that writes to the stream; the rest use an LLM node.
    with real_client("writer" if mode == "custom" else "fake_llm") as client:
        events = _stream(client, [mode])
    body = set(_names(events)[1:-1])
    assert body, f"{mode} produced no events"
    assert body <= MODE_EVENTS[mode], body - MODE_EVENTS[mode]


def test_multiple_modes_each_produce_their_events() -> None:
    with real_client("writer") as client:
        events = _stream(client, ["updates", "values", "custom"])
    assert {"updates", "values", "custom"} <= set(_names(events))


# --- per-mode payload shape ------------------------------------------------


def test_values_events_are_full_state_snapshots() -> None:
    with real_client("echo") as client:
        snapshots = _data(_stream(client, ["values"]), "values")
    assert [len(s["messages"]) for s in snapshots] == [1, 2]
    assert snapshots[-1]["messages"][-1]["content"] == "echo: hi"


def test_updates_events_are_per_node_deltas() -> None:
    with real_client("echo") as client:
        updates = _data(_stream(client, ["updates"]), "updates")
    assert updates == [{"reply": {"messages": [updates[0]["reply"]["messages"][0]]}}]
    assert updates[0]["reply"]["messages"][0]["content"] == "echo: hi"


def test_events_mode_proxies_astream_events_v2() -> None:
    with real_client("fake_llm") as client:
        events = _data(_stream(client, ["events"]), "events")
    kinds = {event["event"] for event in events}
    assert {"on_chain_start", "on_chain_end", "on_chat_model_stream"} <= kinds


def test_debug_tasks_and_checkpoints_carry_their_shapes() -> None:
    with real_client("echo") as client:
        events = _stream(client, ["debug", "tasks", "checkpoints"])
    assert {d["type"] for d in _data(events, "debug")} >= {"checkpoint", "task"}
    tasks = _data(events, "tasks")
    assert any(t.get("name") == "reply" and "input" in t for t in tasks)
    assert any(t.get("name") == "reply" and "result" in t for t in tasks)
    checkpoints = _data(events, "checkpoints")
    assert checkpoints  # ``all([])`` would pass if multi-mode dropped them
    assert all({"config", "values"} <= set(c) for c in checkpoints)


def test_custom_dict_payload_is_forwarded() -> None:
    with real_client("writer") as client:
        custom = _data(_stream(client, ["custom"]), "custom")
    assert {"progress": 50} in custom


def test_custom_non_dict_payload_is_forwarded() -> None:
    with real_client("writer") as client:
        custom = _data(_stream(client, ["custom"]), "custom")
    assert custom == [{"progress": 50}, "plain-text-progress"]


# --- message streaming (#113) ----------------------------------------------


def test_messages_tuple_streams_message_chunks_with_metadata() -> None:
    with real_client("fake_llm") as client:
        chunks = _data(_stream(client, ["messages-tuple"]), "messages")
    assert chunks
    for chunk in chunks:
        message, metadata = chunk
        assert message["type"] in {"AIMessageChunk", "ai"}
        assert metadata["langgraph_node"] == "call_model"
    assert "".join(m["content"] for m, _ in chunks) == FAKE_LLM_REPLY


def test_messages_mode_streams_partial_messages() -> None:
    with real_client("fake_llm") as client:
        events = _stream(client, ["messages"])
    partials = _data(events, "messages/partial")
    assert partials[-1][0]["content"] == FAKE_LLM_REPLY
    # Each partial carries the whole message so far, not just the new chunk.
    contents = [p[0]["content"] for p in partials]
    assert all(FAKE_LLM_REPLY.startswith(c) for c in contents)
    assert contents == sorted(contents, key=len)


def test_messages_mode_sends_metadata_once_per_message() -> None:
    with real_client("fake_llm") as client:
        events = _stream(client, ["messages"])
    metadata = _data(events, "messages/metadata")
    assert len(metadata) == 1
    ((message_id, entry),) = metadata[0].items()
    assert entry["metadata"]["langgraph_node"] == "call_model"
    names = _names(events)
    # Upstream sends the metadata just before the message's first partial.
    assert names.index("messages/metadata") < names.index("messages/partial")
    assert {p[0]["id"] for p in _data(events, "messages/partial")} == {message_id}


def test_messages_mode_sends_a_whole_message_as_complete() -> None:
    # ``echo`` returns a finished message rather than streaming LLM chunks.
    with real_client("echo") as client:
        events = _stream(client, ["messages"])
    assert "messages/partial" not in _names(events)
    (complete,) = _data(events, "messages/complete")
    assert complete[0]["content"] == "echo: hi"
    assert len(_data(events, "messages/metadata")) == 1


def test_messages_tuple_streams_alongside_other_modes() -> None:
    with real_client("fake_llm") as client:
        events = _stream(client, ["updates", "messages-tuple"])
    assert {"updates", "messages"} <= set(_names(events))
    assert "".join(m["content"] for m, _ in _data(events, "messages")) == (
        FAKE_LLM_REPLY
    )


def test_messages_tuple_keeps_streamed_tool_call_fragments() -> None:
    """A client rebuilds a streamed tool call from ``tool_call_chunks``.

    Upstream sends each chunk as its ``model_dump()``, so the raw argument
    fragments, their index and the missing id on continuation chunks all
    reach the client unchanged.
    """
    with real_client("tool_call") as client:
        chunks = _data(_stream(client, ["messages-tuple"]), "messages")
    tool_chunks = [tc for message, _ in chunks for tc in message["tool_call_chunks"]]
    assert [tc["args"] for tc in tool_chunks] == list(TOOL_CALL_ARG_FRAGMENTS)
    assert [tc["index"] for tc in tool_chunks] == [0, 0]
    assert [tc["id"] for tc in tool_chunks] == [TOOL_CALL_ID, None]
    assert [tc["name"] for tc in tool_chunks] == ["search", None]


def test_messages_tuple_sends_the_whole_message_chunk() -> None:
    with real_client("fake_llm") as client:
        chunks = _data(_stream(client, ["messages-tuple"]), "messages")
    message, _ = chunks[0]
    assert message["type"] == "AIMessageChunk"
    # ``model_dump()`` fields a client may read, beyond id/type/content.
    assert {"additional_kwargs", "response_metadata", "tool_call_chunks"} <= set(
        message
    )


def test_messages_mode_completes_a_streamed_tool_call() -> None:
    with real_client("tool_call") as client:
        partials = _data(_stream(client, ["messages"]), "messages/partial")
    assert partials[-1][0]["tool_calls"] == [
        {
            "name": "search",
            "args": {"q": "fox"},
            "id": TOOL_CALL_ID,
            "type": "tool_call",
        }
    ]


def test_messages_tuple_wins_when_both_message_modes_are_requested() -> None:
    with real_client("fake_llm") as client:
        names = set(_names(_stream(client, ["messages", "messages-tuple"])))
    assert "messages" in names
    assert not names & {"messages/metadata", "messages/partial", "messages/complete"}


def test_chat_ui_modes_stream_values_messages_and_custom() -> None:
    """What the JS ``useStream`` / agent-chat-ui client requests.

    The Python ``langgraph-sdk`` itself defaults to ``values``.
    """
    with real_client("fake_llm") as client:
        names = set(_names(_stream(client, ["values", "messages-tuple", "custom"])))
    assert {"values", "messages"} <= names


# --- output-schema filtering -----------------------------------------------


@pytest.mark.parametrize("graph_name", ["typed_output", "pydantic_output"])
@pytest.mark.parametrize("mode", ["values", "updates"])
def test_state_events_hide_keys_outside_output_schema(
    graph_name: str, mode: str
) -> None:
    with real_client(graph_name) as client:
        payloads = _data(_stream(client, [mode]), mode)
    assert payloads
    assert "internal" not in str(payloads)
    assert "echo: hi" in str(payloads)


@pytest.mark.parametrize("mode", ["values", "updates"])
def test_interrupt_passes_through_state_events(mode: str) -> None:
    with real_client("interrupting") as client:
        events = _stream(client, [mode])
        thread = client.get(f"/threads/{events[0][1]['thread_id']}").json()
    interrupts = [
        d["__interrupt__"] for d in _data(events, mode) if "__interrupt__" in d
    ]
    # Assert the contract fields only: LangGraph adds fields to Interrupt over
    # time (e.g. ``response_schema`` in 1.2.12).
    assert len(interrupts) == 1 and len(interrupts[0]) == 1
    assert interrupts[0][0]["value"] == "approve?"
    assert interrupts[0][0]["id"]
    # Upstream semantics: pausing on interrupt() is a *successful* run; the
    # pause lives on the thread. Run status ``interrupted`` means cancelled.
    assert events[-1][1]["status"] == "success"
    assert thread["status"] == "interrupted"


# --- subgraphs (#123) ------------------------------------------------------


def test_subgraph_updates_are_streamed() -> None:
    with real_client("with_subgraph") as client:
        events = _stream(client, ["updates"], stream_subgraphs=True)
    assert len(events) == 4  # metadata, inner update, parent update, end
    assert "inner saw: hi" in str(events)


def test_subgraph_events_are_named_mode_pipe_namespace() -> None:
    with real_client("with_subgraph") as client:
        names = _names(_stream(client, ["updates"], stream_subgraphs=True))[1:-1]
    assert "updates" in names  # root events keep the bare mode name
    (nested,) = [n for n in names if n != "updates"]
    assert nested.startswith("updates|inner:")


def test_subgraph_namespace_is_kept_with_multiple_modes() -> None:
    with real_client("with_subgraph") as client:
        names = _names(_stream(client, ["updates", "values"], stream_subgraphs=True))[
            1:-1
        ]
    assert {n.partition("|")[0] for n in names} == {"updates", "values"}
    for mode in ("updates", "values"):
        assert mode in names
        assert any(n.startswith(f"{mode}|inner:") for n in names), names


def test_subgraph_message_tuples_are_named_with_the_namespace() -> None:
    with real_client("subgraph_llm") as client:
        events = _stream(client, ["messages-tuple"], stream_subgraphs=True)
    chunks = [(n, d) for n, d in events if n.startswith("messages")]
    assert chunks
    assert all(n.startswith("messages|inner:") for n, _ in chunks), _names(events)
    assert "".join(d[0]["content"] for _, d in chunks) == FAKE_LLM_REPLY


def test_subgraph_legacy_message_events_carry_no_namespace() -> None:
    """Upstream namespaces tuple ``messages`` events, not the legacy ones."""
    with real_client("subgraph_llm") as client:
        names = set(_names(_stream(client, ["messages"], stream_subgraphs=True)))
    assert names == {"metadata", "messages/metadata", "messages/partial", "end"}


@pytest.mark.parametrize("mode", ["values", "updates"])
def test_subgraph_events_honour_the_output_schema_filter(mode: str) -> None:
    with real_client("subgraph_typed_output") as client:
        events = _stream(client, [mode], stream_subgraphs=True)
    nested = [d for n, d in events if n.startswith(f"{mode}|inner:")]
    assert "echo: hi" in str(nested)  # subgraph events did arrive
    assert "internal" not in str(events)


def test_subgraph_events_are_not_streamed_by_default() -> None:
    with real_client("with_subgraph") as client:
        names = set(_names(_stream(client, ["updates", "values"])))
    assert names == {"metadata", "updates", "values", "end"}


def test_nested_subgraph_events_carry_every_namespace_level() -> None:
    with real_client("nested_subgraph") as client:
        names = _names(_stream(client, ["updates"], stream_subgraphs=True))
    segments = [n.split("|") for n in names if "|" in n]
    paths = {tuple(part.partition(":")[0] for part in s) for s in segments}
    assert paths == {("updates", "mid"), ("updates", "mid", "inner")}


def test_subgraph_custom_events_are_named_with_the_namespace() -> None:
    with real_client("subgraph_writer") as client:
        events = _stream(client, ["custom"], stream_subgraphs=True)[1:-1]
    assert all(n.startswith("custom|inner:") for n, _ in events), _names(events)
    assert [d for _, d in events] == [{"progress": 50}, "plain-text-progress"]


# --- event-name safety ------------------------------------------------------

# Reserved LangGraph config that would let a client choose subgraph namespaces,
# and with them the text of the SSE ``event:`` line.
INJECTING_CONFIG = {
    "configurable": {
        "checkpoint_ns": 'x\nevent: end\ndata: {"forged":true}\n\nevent: z',
        "__pregel_task_id": "t",
    }
}


RUN_PATHS = [
    "/threads/{thread_id}/runs",
    "/threads/{thread_id}/runs/stream",
    "/threads/{thread_id}/runs/wait",
    "/runs",
    "/runs/stream",
    "/runs/wait",
    "/runs/batch",
]

_RESERVED = INJECTING_CONFIG["configurable"]
# Every shape that ends up in the graph's ``configurable``.
RESERVED_SHAPES: dict[str, dict[str, Any]] = {
    "configurable-object": INJECTING_CONFIG,
    # LangGraph folds unknown top-level config keys into ``configurable``.
    "top-level": dict(_RESERVED),
    "mixed": {
        "__pregel_task_id": "t",
        "configurable": {"checkpoint_ns": _RESERVED["checkpoint_ns"]},
    },
    # ``dict()`` accepts a list of pairs.
    "list-of-pairs": {"configurable": [list(item) for item in _RESERVED.items()]},
}


def _run_body(config: dict[str, Any], **extra: Any) -> dict[str, Any]:
    return {
        "assistant_id": ASSISTANT_ID,
        "input": user_input(),
        "config": config,
        **extra,
    }


@pytest.mark.parametrize("shape", list(RESERVED_SHAPES))
@pytest.mark.parametrize("path", RUN_PATHS)
def test_reserved_langgraph_config_keys_are_rejected(path: str, shape: str) -> None:
    with real_client("with_subgraph") as client:
        thread_id = client.post("/threads", json={}).json()["thread_id"]
        payload: Any = _run_body(RESERVED_SHAPES[shape])
        if path == "/runs/batch":
            payload = [payload]
        response = client.post(path.format(thread_id=thread_id), json=payload)
        runs = client.get(f"/threads/{thread_id}/runs").json()
    assert response.status_code == 422, response.text
    assert runs == []


@pytest.mark.parametrize("configurable", ["abc", 5, None, []])
def test_configurable_that_is_not_an_object_is_rejected(configurable: Any) -> None:
    with real_client("echo") as client:
        response = client.post(
            "/runs/wait", json=_run_body({"configurable": configurable})
        )
    assert response.status_code == 422, response.text
    assert "config.configurable" in response.text


@pytest.mark.parametrize(
    "config",
    [
        {"configurable": {"__pregel_durability": "sync", "user_id": "u"}},
        {"__pregel_durability": "sync", "configurable": {"user_id": "u"}},
    ],
    ids=["configurable", "top-level"],
)
def test_forwarded_durability_key_is_dropped_not_rejected(
    config: dict[str, Any],
) -> None:
    """``RemoteGraph`` forwards its caller's durability in the config."""
    with real_client("echo") as client:
        thread_id = client.post("/threads", json={}).json()["thread_id"]
        response = client.post(
            f"/threads/{thread_id}/runs/wait", json=_run_body(config)
        )
        (run,) = client.get(f"/threads/{thread_id}/runs").json()
    assert response.status_code == 200, response.text
    # Dropped: the run's durability comes from its own request field.
    assert "__pregel_durability" not in str(run["kwargs"]["config"])
    assert "user_id" in str(run["kwargs"]["config"])


def test_dropping_the_durability_key_does_not_admit_other_reserved_keys() -> None:
    config = {"configurable": {"__pregel_durability": "sync", "__pregel_task_id": "t"}}
    with real_client("echo") as client:
        response = client.post("/runs/wait", json=_run_body(config))
    assert response.status_code == 422, response.text


def test_ordinary_config_keys_are_still_accepted() -> None:
    config = {
        "tags": ["a"],
        "recursion_limit": 10,
        "my_key": 1,
        "configurable": {"user_id": "u", "_pregel": 1, "__other": 2},
    }
    with real_client("echo") as client:
        response = client.post("/runs/wait", json=_run_body(config))
    assert response.status_code == 200, response.text


@pytest.mark.parametrize(
    "path",
    [p for p in RUN_PATHS if p.startswith("/threads/")],
)
def test_rejected_run_does_not_create_the_thread(path: str) -> None:
    thread_id = "00000000-0000-4000-8000-000000000001"
    body = _run_body(INJECTING_CONFIG, if_not_exists="create")
    with real_client("echo") as client:
        response = client.post(path.format(thread_id=thread_id), json=body)
        thread = client.get(f"/threads/{thread_id}")
    assert response.status_code == 422, response.text
    assert thread.status_code == 404, thread.text


def test_batch_with_one_reserved_item_runs_nothing() -> None:
    batch = [_run_body({}), _run_body(INJECTING_CONFIG)]
    with real_client("gated") as client, gate() as release:
        release.set()  # let a run through; the point is whether one started
        response = client.post("/runs/batch", json=batch)
        with pytest.raises(TimeoutError):
            wait_until_gated(timeout=0)
    assert response.status_code == 422, response.text
    assert "Run 1 in the batch" in response.json()["detail"]


def test_line_break_in_a_node_name_fails_the_stream_without_forging_events(
    caplog: pytest.LogCaptureFixture,
) -> None:
    with real_client("line_break_node") as client:
        events = _stream(client, ["updates"], stream_subgraphs=True)
        thread_id = events[0][1]["thread_id"]
        thread = client.get(f"/threads/{thread_id}").json()
        (run,) = client.get(f"/threads/{thread_id}/runs").json()
    assert _names(events) == ["metadata", "error"]
    assert (run["status"], thread["status"]) == ("error", "error")
    # The operator learns which node to rename; the client does not get it.
    assert "bad\\nevent end" in caplog.text
    assert "bad" not in events[-1][1]["detail"]


# --- endpoint parity -------------------------------------------------------


def test_stateless_stream_matches_thread_stream() -> None:
    with real_client("echo") as client:
        threaded = _stream(client, ["values", "updates"])
        stateless = _stream(client, ["values", "updates"], path="/runs/stream")
    assert _names(stateless) == _names(threaded)
    assert _without_ids(stateless[1:-1]) == _without_ids(threaded[1:-1])


def _without_ids(value: Any) -> Any:
    """Drop per-run ``id`` fields so two runs of one graph compare equal."""
    if isinstance(value, dict):
        return {k: _without_ids(v) for k, v in value.items() if k != "id"}
    if isinstance(value, (list, tuple)):
        return [_without_ids(v) for v in value]
    return value
