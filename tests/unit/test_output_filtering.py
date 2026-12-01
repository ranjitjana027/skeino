"""Output-schema filtering must fail closed, never open.

When a graph declares an output schema, internal state keys are stripped before
reaching clients. If the schema can't be introspected the filter must drop
everything (fail closed) rather than pass everything through (a data leak).
"""

import logging
from types import SimpleNamespace
from typing import Any, TypedDict

import pytest

from skeino.schemas import RunCreateRequest
from skeino.streaming.runner import Streamer, hides_state_keys
from tests.real_graphs import build_dunder_key


class _OutputSchema(TypedDict):
    messages: list
    pipeline_status: list


def test_no_output_schema_passes_all_values() -> None:
    # No declared output schema → no filtering is the intended behaviour.
    streamer = Streamer(SimpleNamespace())
    assert streamer._filter_values({"a": 1, "b": 2}) == {"a": 1, "b": 2}


def test_unintrospectable_output_schema_fails_closed() -> None:
    # output_schema instance has neither ``model_fields`` nor ``__annotations__``
    # → drop every value.
    streamer = Streamer(SimpleNamespace(output_schema=object()))
    assert streamer._filter_values({"secret_internal": "leak"}) == {}


def test_typeddict_output_schema_keeps_declared_keys() -> None:
    # The common ``StateGraph(State, output=OutputState)`` pattern yields a
    # TypedDict output schema: no ``model_fields``, but introspectable via
    # ``__annotations__``. Declared keys (incl. ``messages``) must pass; internal
    # pipeline keys must still be dropped. Regression: failing closed here
    # stripped ``messages`` from every streamed value, killing token-by-token
    # streaming so the UI only saw the message after the post-run state fetch.
    streamer = Streamer(SimpleNamespace(output_schema=_OutputSchema))
    filtered = streamer._filter_values(
        {"messages": [{"id": "a"}], "evidence": "internal-secret"}
    )
    assert filtered == {"messages": [{"id": "a"}]}


def test_updates_filter_strips_internal_keys_per_node() -> None:
    # An ``updates`` payload is ``{node: {state_key: value}}``. Each node's delta
    # carries internal routing/raw fields that must be stripped, while declared
    # output keys (e.g. ``messages``) pass. Regression: without per-node
    # filtering, ``updates`` mode leaked ``agent_type``/``final_report_raw`` etc.
    streamer = Streamer(SimpleNamespace(output_schema=_OutputSchema))
    filtered = streamer._filter_updates(
        {
            "router": {"agent_type": "simple", "pipeline_status": ["go"]},
            "simple": {"messages": [{"id": "a"}], "final_report_raw": "leak"},
        }
    )
    assert filtered == {
        "router": {"pipeline_status": ["go"]},
        "simple": {"messages": [{"id": "a"}]},
    }


def test_updates_filter_no_schema_passes_through() -> None:
    # No declared output schema → no filtering, same posture as _filter_values.
    streamer = Streamer(SimpleNamespace())
    payload = {"node": {"messages": [{"id": "a"}], "anything": 1}}
    assert streamer._filter_updates(payload) == payload


def test_values_filter_keeps_the_interrupt_channel() -> None:
    # ``__interrupt__`` rides in the ``values`` payload when a graph pauses for
    # human input. It is protocol, not graph state, so the output-schema filter
    # must not strip it: the SDK's ``useStream`` reads the pending interrupt
    # straight off this key, and without it a paused run looks like a run that
    # stopped for no reason.
    streamer = Streamer(SimpleNamespace(output_schema=_OutputSchema))
    filtered = streamer._filter_values(
        {
            "messages": [{"id": "a"}],
            "evidence": "internal-secret",
            "__interrupt__": [{"value": {"action_requests": []}, "id": "i1"}],
        }
    )
    assert filtered == {
        "messages": [{"id": "a"}],
        "__interrupt__": [{"value": {"action_requests": []}, "id": "i1"}],
    }


def test_updates_filter_keeps_the_interrupt_channel() -> None:
    # Same for ``updates``, where ``__interrupt__`` sits where a node name would
    # and its payload is a list of interrupts rather than a state delta.
    streamer = Streamer(SimpleNamespace(output_schema=_OutputSchema))
    filtered = streamer._filter_updates(
        {
            "simple": {"messages": [{"id": "a"}], "final_report_raw": "leak"},
            "__interrupt__": [{"value": {"action_requests": []}, "id": "i1"}],
        }
    )
    assert filtered == {
        "simple": {"messages": [{"id": "a"}]},
        "__interrupt__": [{"value": {"action_requests": []}, "id": "i1"}],
    }


def test_updates_filter_strips_internal_keys_from_each_list_item() -> None:
    streamer = Streamer(SimpleNamespace(output_schema=_OutputSchema))
    filtered = streamer._filter_updates(
        {"node": [{"messages": [{"id": "a"}], "evidence": "x"}, {"evidence": "y"}]}
    )
    assert filtered == {"node": [{"messages": [{"id": "a"}]}, {}]}


@pytest.mark.parametrize(
    "update",
    ["internal-secret", 7, True, ["internal-secret"], [["internal-secret"]]],
    ids=["str", "int", "bool", "list-of-str", "nested-list"],
)
def test_updates_filter_drops_and_logs_what_it_cannot_filter(
    update: Any, caplog: pytest.LogCaptureFixture
) -> None:
    streamer = Streamer(SimpleNamespace(output_schema=_OutputSchema))
    with caplog.at_level(logging.WARNING, logger="skeino.streaming.runner"):
        filtered = streamer._filter_updates({"leaky_node": update})

    assert filtered == {"leaky_node": [] if isinstance(update, list) else None}
    assert "leaky_node" in caplog.text
    # The log says what was dropped, never what it held.
    assert "internal-secret" not in caplog.text


def test_updates_filter_keeps_a_node_without_writes_silently(
    caplog: pytest.LogCaptureFixture,
) -> None:
    streamer = Streamer(SimpleNamespace(output_schema=_OutputSchema))
    with caplog.at_level(logging.WARNING, logger="skeino.streaming.runner"):
        assert streamer._filter_updates({"node": None}) == {"node": None}
    assert caplog.text == ""


def test_updates_filter_keeps_a_list_item_without_writes_silently(
    caplog: pytest.LogCaptureFixture,
) -> None:
    streamer = Streamer(SimpleNamespace(output_schema=_OutputSchema))
    with caplog.at_level(logging.WARNING, logger="skeino.streaming.runner"):
        filtered = streamer._filter_updates({"node": [None, {"evidence": "y"}]})

    assert filtered == {"node": [None, {}]}
    assert caplog.text == ""


def test_updates_filter_keeps_the_cache_metadata_channel() -> None:
    streamer = Streamer(SimpleNamespace(output_schema=_OutputSchema))
    payload = {"__metadata__": {"cached": True}}
    assert streamer._filter_updates(payload) == payload


def test_values_filter_passes_an_absent_snapshot_silently(
    caplog: pytest.LogCaptureFixture,
) -> None:
    streamer = Streamer(SimpleNamespace(output_schema=_OutputSchema))
    with caplog.at_level(logging.WARNING, logger="skeino.streaming.runner"):
        assert streamer.filter_values(None) is None

    assert caplog.text == ""


@pytest.mark.parametrize(
    "payload",
    ["internal-secret", [{"evidence": "internal-secret"}], 7],
    ids=["str", "list", "int"],
)
def test_values_filter_drops_and_logs_a_non_mapping_snapshot(
    payload: Any, caplog: pytest.LogCaptureFixture
) -> None:
    streamer = Streamer(SimpleNamespace(output_schema=_OutputSchema))
    with caplog.at_level(logging.WARNING, logger="skeino.streaming.runner"):
        assert streamer.filter_values(payload) is None

    assert "output filter" in caplog.text
    assert "internal-secret" not in caplog.text


def test_values_filter_without_schema_passes_a_non_mapping_snapshot() -> None:
    streamer = Streamer(SimpleNamespace())
    assert streamer.filter_values(["a"]) == ["a"]


@pytest.mark.parametrize("mode", ["values", "updates"])
async def test_a_non_mapping_event_is_not_streamed(mode: str) -> None:
    async def astream(*_args: Any, **_kwargs: Any) -> Any:
        yield mode, ["internal-secret"]

    streamer = Streamer(SimpleNamespace(output_schema=_OutputSchema, astream=astream))
    request = RunCreateRequest(assistant_id="agent", stream_mode=[mode])

    assert [e async for e in streamer.stream({}, {}, request, [mode])] == []


def test_cache_metadata_is_not_assumed_when_a_node_has_that_name() -> None:
    graph = SimpleNamespace(
        output_schema=_OutputSchema, nodes={"__metadata__": object()}
    )
    payload = {"__metadata__": {"cached": True}}

    assert Streamer(graph)._filter_updates(payload) == {"__metadata__": {}}


def test_cache_metadata_is_only_a_boolean_flag() -> None:
    # A subgraph may have a node of that name, writing anything under ``cached``.
    streamer = Streamer(SimpleNamespace(output_schema=_OutputSchema))
    payload = {"__metadata__": {"cached": "internal-secret"}}

    assert streamer._filter_updates(payload) == {"__metadata__": {}}


def test_a_hidden_state_key_with_a_reserved_looking_name_counts() -> None:
    assert hides_state_keys(build_dunder_key(None), frozenset({"messages"}))
