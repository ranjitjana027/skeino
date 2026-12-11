"""Tests for inbound/outbound payload normalisation."""

from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any
from uuid import UUID, uuid4

import pytest
from langchain_core.messages import AIMessage, HumanMessage

from skeino.schemas import CheckpointConfigModel, CommandModel
from skeino.serialization import (
    build_thread_config,
    coerce_stream_modes,
    normalize_command_payload,
    normalize_input_payload,
    serialize_message,
    serialize_value,
)


def test_serialize_value_handles_primitives() -> None:
    assert serialize_value(None) is None
    assert serialize_value(True) is True
    assert serialize_value(42) == 42
    assert serialize_value(3.14) == 3.14
    assert serialize_value("hi") == "hi"


def test_serialize_value_converts_uuid_and_datetime() -> None:
    uid = uuid4()
    when = datetime(2026, 1, 1, tzinfo=UTC)
    assert serialize_value(uid) == str(uid)
    assert serialize_value(when) == when.isoformat()


def test_serialize_value_recurses_dict_and_list() -> None:
    payload = {"id": uuid4(), "items": [1, 2, {"nested": True}]}
    out = serialize_value(payload)
    assert isinstance(out, dict)
    assert isinstance(out["id"], str)
    assert out["items"][2] == {"nested": True}


def test_serialize_message_ai_basic() -> None:
    msg = AIMessage(content="hello")
    out = serialize_message(msg)
    assert out["type"] == "ai"
    assert out["content"] == "hello"
    assert "id" in out


def test_serialize_message_flattens_content_blocks() -> None:
    msg = AIMessage(content=[{"type": "text", "text": "foo"}, "bar"])
    out = serialize_message(msg)
    assert out["content"] == "foobar"


def test_normalize_input_payload_converts_messages() -> None:
    payload = {"messages": [{"role": "user", "content": "hi"}]}
    out = normalize_input_payload(payload)
    assert isinstance(out["messages"], list)
    assert isinstance(out["messages"][0], HumanMessage)


def test_normalize_command_payload_passthrough_none() -> None:
    assert normalize_command_payload(None) is None


def test_normalize_command_payload_builds_command() -> None:
    cmd = normalize_command_payload(CommandModel(resume="ok"))
    assert cmd is not None
    assert cmd.resume == "ok"


def test_coerce_stream_modes_accepts_str_or_list() -> None:
    assert coerce_stream_modes("values") == ["values"]
    assert coerce_stream_modes(["values", "messages"]) == ["values", "messages"]


def test_build_thread_config_sets_thread_id_and_run_id() -> None:
    run_id = str(uuid4())
    cfg = build_thread_config(
        "abc",
        {"metadata": {"x": 1}},
        checkpoint=CheckpointConfigModel(checkpoint_ns="ns", checkpoint_id="cp1"),
        run_id=run_id,
        assistant_id="uuid",
        graph_id="agent",
    )
    configurable = cfg["configurable"]
    assert configurable["thread_id"] == "abc"
    # A run from a checkpoint is told its assistant and graph like any other.
    assert (configurable["assistant_id"], configurable["graph_id"]) == ("uuid", "agent")
    assert (cfg["metadata"]["assistant_id"], cfg["metadata"]["graph_id"]) == (
        "uuid",
        "agent",
    )
    assert configurable["checkpoint_ns"] == "ns"
    assert configurable["checkpoint_id"] == "cp1"
    assert cfg["run_id"] == UUID(run_id)
    assert cfg["metadata"]["run_id"] == run_id
    assert cfg["metadata"]["thread_id"] == "abc"


def test_build_thread_config_owns_the_run_identity() -> None:
    # LangGraph resumes, ignoring the input, when ``metadata.run_id`` matches the
    # latest checkpoint's, and final state is read back by it: it is ours to set.
    run_id = str(uuid4())
    cfg = build_thread_config(
        "abc",
        {
            "metadata": {"run_id": "theirs", "thread_id": "theirs", "tag": "t"},
            "configurable": {"run_id": "theirs"},
        },
        run_id=run_id,
        assistant_id="uuid",
        graph_id="agent",
    )
    assert cfg["metadata"] == {
        "run_id": run_id,
        "thread_id": "abc",
        "assistant_id": "uuid",
        "graph_id": "agent",
        "tag": "t",
    }
    assert cfg["configurable"]["run_id"] == run_id


def test_build_thread_config_folds_custom_keys_before_the_thread_id() -> None:
    # LangGraph folds unknown top-level keys into ``configurable``, over what is
    # there, so none may be left at the top level to overrule the thread id.
    cfg = build_thread_config(
        "abc",
        {
            "thread_id": "other",
            "my_key": 1,
            "user_id": "top",
            "tags": ["t"],
            "recursion_limit": 7,
            "configurable": {"user_id": "nested", "thread_id": "another"},
        },
    )
    assert cfg == {
        "tags": ["t"],
        "recursion_limit": 7,
        "configurable": {"thread_id": "abc", "my_key": 1, "user_id": "top"},
    }


def test_build_thread_config_does_not_fold_values_langgraph_ignores() -> None:
    # LangGraph skips ``None`` and empty containers when folding; so do we.
    cfg = build_thread_config(
        "abc",
        {"a": None, "b": [], "c": {}, "d": 0, "e": ""},
    )
    assert cfg["configurable"] == {"thread_id": "abc", "d": 0, "e": ""}


def test_build_thread_config_checkpoint_replaces_client_coordinates() -> None:
    cfg = build_thread_config(
        "abc",
        {
            "checkpoint_ns": "ns",
            "configurable": {"checkpoint_map": {"": "x"}, "checkpoint_id": "y"},
        },
        checkpoint=CheckpointConfigModel(checkpoint_id="cp1"),
    )
    assert cfg["configurable"] == {"thread_id": "abc", "checkpoint_id": "cp1"}


@pytest.mark.parametrize(
    "checkpoint", [{"checkpoint_ns": "n"}, {"checkpoint_map": {"": "m"}}]
)
def test_build_thread_config_drops_a_config_id_the_checkpoint_does_not_replace(
    checkpoint: dict[str, Any],
) -> None:
    cfg = build_thread_config(
        "abc",
        {"configurable": {"checkpoint_id": "y"}},
        checkpoint=CheckpointConfigModel(**checkpoint),
    )
    assert "checkpoint_id" not in cfg["configurable"]


@pytest.mark.parametrize(
    "checkpoint",
    [{}, {"thread_id": "abc"}, {"checkpoint_ns": ""}],
    ids=["empty", "thread-only", "root-namespace"],
)
def test_build_thread_config_keeps_config_selectors_when_none_is_requested(
    checkpoint: dict[str, Any],
) -> None:
    cfg = build_thread_config(
        "abc",
        {"configurable": {"checkpoint_id": "y"}},
        checkpoint=CheckpointConfigModel(**checkpoint),
    )
    assert cfg["configurable"] == {"thread_id": "abc", "checkpoint_id": "y"}


def test_build_thread_config_takes_the_map_but_not_the_thread_of_a_checkpoint() -> None:
    cfg = build_thread_config(
        "abc",
        {"configurable": {"checkpoint_map": {"": "x"}}},
        checkpoint=CheckpointConfigModel(
            thread_id="other", checkpoint_map={"": "requested"}
        ),
    )
    assert cfg["configurable"] == {
        "thread_id": "abc",
        "checkpoint_map": {"": "requested"},
    }


def test_build_thread_config_keeps_config_coordinates_without_a_checkpoint() -> None:
    # Selecting a checkpoint of this thread through ``config`` stays possible.
    cfg = build_thread_config("abc", {"configurable": {"checkpoint_id": "cp1"}})
    assert cfg["configurable"] == {"thread_id": "abc", "checkpoint_id": "cp1"}


def test_interrupt_serializes_to_its_fields_not_its_repr() -> None:
    # LangGraph's ``Interrupt`` is a slotted dataclass: no ``_asdict``, no
    # ``__dict__``. Serialized as a string, the client sees a Python repr where
    # it expects ``{"value": ..., "id": ...}`` — and an approval UI that reads
    # ``interrupt.value.action_requests`` finds nothing to render.
    from langgraph.types import Interrupt

    serialized = serialize_value(
        {
            "__interrupt__": (
                Interrupt(value={"action_requests": [{"name": "link_account"}]}),
            )
        }
    )

    assert isinstance(serialized, dict)
    interrupts = serialized["__interrupt__"]
    assert isinstance(interrupts, list)
    assert interrupts[0]["value"] == {"action_requests": [{"name": "link_account"}]}
    assert "id" in interrupts[0]


def test_build_thread_config_stamps_the_assistant_and_graph() -> None:
    run_id = str(uuid4())
    cfg = build_thread_config(
        "abc",
        {
            "assistant_id": "top",
            "configurable": {"assistant_id": "theirs", "graph_id": "theirs"},
            "metadata": {"graph_id": "theirs", "tag": "t"},
        },
        run_id=run_id,
        assistant_id="uuid",
        graph_id="agent",
    )
    assert cfg["configurable"]["assistant_id"] == "uuid"
    assert cfg["configurable"]["graph_id"] == "agent"
    assert cfg["metadata"] == {
        "run_id": run_id,
        "thread_id": "abc",
        "assistant_id": "uuid",
        "graph_id": "agent",
        "tag": "t",
    }


@pytest.mark.parametrize(
    "ids",
    [{}, {"assistant_id": "uuid"}, {"graph_id": "agent"}],
    ids=["neither", "assistant-only", "graph-only"],
)
def test_build_thread_config_requires_both_ids_for_a_run(ids: dict[str, str]) -> None:
    with pytest.raises(ValueError, match="assistant_id and graph_id"):
        build_thread_config("abc", {}, run_id=str(uuid4()), **ids)


@pytest.mark.parametrize("ids", [{"assistant_id": "uuid"}, {"graph_id": "agent"}])
def test_build_thread_config_takes_the_ids_only_for_a_run(ids: dict[str, str]) -> None:
    with pytest.raises(ValueError, match="run_id"):
        build_thread_config("abc", {}, **ids)


def test_serialize_value_maps_non_finite_floats_to_none() -> None:
    @dataclass
    class Metrics:
        ratio: float
        series: tuple[float, ...]

    class Holder:
        def __init__(self) -> None:
            self.score = float("-inf")

    result = serialize_value(
        {
            "nan": float("nan"),
            "list": [float("inf"), 1.0],
            "dc": Metrics(ratio=float("nan"), series=(float("-inf"), 2.0)),
            "obj": Holder(),
            "finite": 0.5,
        }
    )
    assert result == {
        "nan": None,
        "list": [None, 1.0],
        "dc": {"ratio": None, "series": [None, 2.0]},
        "obj": {"score": None},
        "finite": 0.5,
    }
