"""``messages``-mode accumulation (upstream's legacy v1 message events).

The streamed-chunk and whole-message paths run end to end against real graphs
in ``tests/integration/test_stream_conformance.py``; this pins the merge rules
those graphs don't reach.
"""

from typing import Any

from langchain_core.messages import AIMessage, AIMessageChunk, BaseMessage

from skeino.streaming.runner import Streamer

META = {"langgraph_node": "call_model"}


def _events(*messages: BaseMessage) -> list[tuple[str, Any]]:
    accumulated: dict[str | None, BaseMessage] = {}
    events: list[tuple[str, Any]] = []
    for message in messages:
        events += Streamer._accumulate_message(accumulated, message, META)
    return events


def test_chunks_accumulate_and_metadata_comes_first_once() -> None:
    events = _events(
        AIMessageChunk(content="the ", id="m1"),
        AIMessageChunk(content="fox", id="m1"),
    )
    assert [name for name, _ in events] == [
        "messages/metadata",
        "messages/partial",
        "messages/partial",
    ]
    assert events[0][1] == {"m1": {"metadata": META}}
    assert [data[0]["content"] for _, data in events[1:]] == ["the ", "the fox"]


def test_whole_message_under_a_seen_id_replaces_it() -> None:
    events = _events(
        AIMessageChunk(content="draft", id="m1"),
        AIMessage(content="final", id="m1"),
    )
    assert [name for name, _ in events] == [
        "messages/metadata",
        "messages/partial",
        "messages/complete",
    ]
    assert events[-1][1][0]["content"] == "final"


def test_messages_with_different_ids_are_kept_apart() -> None:
    events = _events(
        AIMessageChunk(content="a", id="m1"),
        AIMessageChunk(content="b", id="m2"),
    )
    metadata = [data for name, data in events if name == "messages/metadata"]
    assert metadata == [{"m1": {"metadata": META}}, {"m2": {"metadata": META}}]
    partials = [
        data[0]["content"] for name, data in events if name == "messages/partial"
    ]
    assert partials == ["a", "b"]
