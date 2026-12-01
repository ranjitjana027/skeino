"""Assistant schema routes against real graphs (``/schemas``, ``/subgraphs``).

Upstream (``langgraph_api/api/assistants.py`` ``_graph_schemas``) builds each
schema independently — clients see ``null`` for one that cannot be generated —
and derives ``state_schema`` from the graph's stream channels, not from the
input schema, typing a channel it cannot describe as ``Any`` (#133).
"""

from __future__ import annotations

import logging
import sys
import typing
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Annotated, Any

import pytest
from fastapi.testclient import TestClient
from langgraph.func import entrypoint
from langgraph.graph import START, StateGraph
from langgraph.managed import RemainingSteps
from typing_extensions import TypedDict

from skeino import SkeinoSettings, create_app
from tests.real_graphs import ASSISTANT_ID, real_client

ROUTES = ["schemas", "subgraphs"]
SCHEMA_KEYS = (
    "input_schema",
    "output_schema",
    "state_schema",
    "config_schema",
    "context_schema",
)


class Opaque:
    """A type pydantic cannot build a JSON schema for."""


class Question(TypedDict):
    question: str


class Answer(TypedDict):
    answer: str


class ScratchState(TypedDict):
    question: str
    scratch: str
    answer: str


class OpaqueState(TypedDict):
    question: str
    blob: Opaque
    answer: str


class Context(TypedDict):
    tenant: str


class StdlibContext(typing.TypedDict):
    tenant: str


class ManagedState(TypedDict):
    question: str
    remaining_steps: RemainingSteps


class NodePrivate(TypedDict):
    scratchpad: str


def _concat(left: list[str], right: list[str]) -> list[str]:
    return left + right


class ReducedState(TypedDict):
    question: str
    answer: str
    notes: Annotated[list[str], _concat]


def _build(state: Any, **schemas: Any) -> Any:
    def factory(checkpointer: Any) -> Any:
        graph = StateGraph(state, **schemas)
        graph.add_node("answer", lambda _: {"answer": "42"})
        graph.add_edge(START, "answer")
        return graph.compile(checkpointer=checkpointer)

    return factory


def _breaking(factory: Any, method: str) -> Any:
    """``factory``'s real graph, with one schema method raising."""

    def broken(checkpointer: Any) -> Any:
        compiled = factory(checkpointer)

        def boom(*_: Any, **__: Any) -> Any:
            raise RuntimeError(f"{method} exploded")

        setattr(compiled, method, boom)
        return compiled

    return broken


@contextmanager
def _client(factory: Any) -> Iterator[TestClient]:
    app = create_app(
        graphs={ASSISTANT_ID: factory},
        settings=SkeinoSettings(default_assistant_id=ASSISTANT_ID),
    )
    with TestClient(app) as client:
        yield client


def _properties(schema: dict[str, Any] | None) -> set[str]:
    return set((schema or {}).get("properties", {}))


def _schema_record(client: TestClient, route: str) -> dict[str, Any]:
    """The registered graph's schemas, as served by either schema route."""
    response = client.get(f"/assistants/{ASSISTANT_ID}/{route}")
    assert response.status_code == 200, response.text
    body = response.json()
    record = body if route == "schemas" else body[ASSISTANT_ID]
    assert set(SCHEMA_KEYS) <= set(record)
    return record


def _warnings(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    return [
        record
        for record in caplog.records
        if record.name == "skeino.ops.assistants" and record.levelno == logging.WARNING
    ]


def test_input_and_output_schemas_follow_the_declared_schemas() -> None:
    graph = _build(ScratchState, input_schema=Question, output_schema=Answer)
    with _client(graph) as client:
        schemas = client.get(f"/assistants/{ASSISTANT_ID}/schemas").json()
    assert _properties(schemas["input_schema"]) == {"question"}
    assert _properties(schemas["output_schema"]) == {"answer"}


@pytest.mark.parametrize("route", ROUTES)
def test_state_schema_lists_every_state_channel(route: str) -> None:
    graph = _build(ScratchState, input_schema=Question, output_schema=Answer)
    with _client(graph) as client:
        schemas = _schema_record(client, route)
    assert _properties(schemas["state_schema"]) == {"question", "scratch", "answer"}
    assert schemas["state_schema"]["title"] == "LangGraphState"
    assert _properties(schemas["input_schema"]) == {"question"}


def test_state_schema_omits_managed_values_and_keeps_node_private_keys() -> None:
    def factory(checkpointer: Any) -> Any:
        graph = StateGraph(ManagedState)
        graph.add_node("answer", lambda _: {}, input_schema=NodePrivate)
        graph.add_edge(START, "answer")
        return graph.compile(checkpointer=checkpointer)

    with _client(factory) as client:
        schemas = _schema_record(client, "schemas")
    assert _properties(schemas["state_schema"]) == {"question", "scratchpad"}


def test_functional_graph_state_schema_exposes_the_end_channel() -> None:
    def factory(checkpointer: Any) -> Any:
        def reply(question: str) -> str:
            return question

        return entrypoint(checkpointer=checkpointer)(reply)

    with _client(factory) as client:
        schemas = _schema_record(client, "schemas")
    assert _properties(schemas["state_schema"]) == {"__end__"}


def test_state_schema_types_a_reduced_channel_by_its_update() -> None:
    with _client(_build(ReducedState)) as client:
        schemas = _schema_record(client, "schemas")
    notes = schemas["state_schema"]["properties"]["notes"]
    assert notes["type"] == "array"
    assert notes["items"] == {"type": "string"}


@pytest.mark.parametrize("route", ROUTES)
def test_unbuildable_schema_degrades_to_none(route: str) -> None:
    # ``blob: Opaque`` breaks only the input schema; the rest must still render.
    with _client(_build(OpaqueState, output_schema=Answer)) as client:
        schemas = _schema_record(client, route)
    assert schemas["input_schema"] is None
    assert _properties(schemas["output_schema"]) == {"answer"}
    assert schemas["state_schema"]["type"] == "object"


@pytest.mark.parametrize("route", ROUTES)
def test_unbuildable_state_channel_degrades_to_any(
    route: str, caplog: pytest.LogCaptureFixture
) -> None:
    with _client(_build(OpaqueState, output_schema=Answer)) as client:
        state = _schema_record(client, route)["state_schema"]
    assert _properties(state) == {"question", "blob", "answer"}
    # ``Any`` carries no type; the neighbouring channels keep theirs.
    assert state["properties"]["blob"] == {"default": None, "title": "Blob"}
    assert state["properties"]["question"]["type"] == "string"
    assert state["properties"]["answer"]["type"] == "string"
    records = _warnings(caplog)
    assert all(f"assistant '{ASSISTANT_ID}'" in r.getMessage() for r in records)
    assert any(
        "'blob'" in record.getMessage() and record.exc_info for record in records
    )


@pytest.mark.parametrize("route", ROUTES)
@pytest.mark.parametrize(
    ("key", "method"),
    [
        ("input_schema", "get_input_jsonschema"),
        ("output_schema", "get_output_jsonschema"),
        ("config_schema", "get_config_jsonschema"),
        ("context_schema", "get_context_jsonschema"),
    ],
)
def test_each_failing_schema_degrades_alone(
    route: str, key: str, method: str, caplog: pytest.LogCaptureFixture
) -> None:
    factory = _breaking(_build(ScratchState, context_schema=Context), method)
    with _client(factory) as client:
        schemas = _schema_record(client, route)
    assert [k for k in SCHEMA_KEYS if schemas[k] is None] == [key]
    [record] = _warnings(caplog)
    assert key in record.getMessage()
    assert f"assistant '{ASSISTANT_ID}'" in record.getMessage()
    assert record.exc_info is not None
    assert str(record.exc_info[1]) == f"{method} exploded"


@pytest.mark.parametrize("route", ROUTES)
def test_unbuildable_state_schema_degrades_to_none(
    route: str, caplog: pytest.LogCaptureFixture
) -> None:
    def factory(checkpointer: Any) -> Any:
        compiled = _build(ScratchState)(checkpointer)
        get_name = compiled.get_name

        def named(suffix: str | None = None, **kwargs: Any) -> str:
            if suffix == "State":
                raise RuntimeError("no state name")
            return get_name(suffix, **kwargs)

        compiled.get_name = named
        return compiled

    with _client(factory) as client:
        schemas = _schema_record(client, route)
    assert schemas["state_schema"] is None
    assert _properties(schemas["output_schema"]) == {"question", "scratch", "answer"}
    [record] = _warnings(caplog)
    assert "state_schema" in record.getMessage()
    assert f"assistant '{ASSISTANT_ID}'" in record.getMessage()
    assert record.exc_info is not None


def test_context_schema_follows_the_declared_context() -> None:
    with _client(_build(ScratchState, context_schema=Context)) as client:
        schemas = _schema_record(client, "schemas")
    assert _properties(schemas["context_schema"]) == {"tenant"}


def test_undeclared_context_schema_is_none_without_a_warning(
    caplog: pytest.LogCaptureFixture,
) -> None:
    with _client(_build(ScratchState)) as client:
        schemas = _schema_record(client, "schemas")
    assert schemas["context_schema"] is None
    assert schemas["config_schema"] is not None
    assert _warnings(caplog) == []


@pytest.mark.parametrize("route", ROUTES)
def test_failing_context_schema_is_null_and_logged_once(
    route: str, caplog: pytest.LogCaptureFixture
) -> None:
    # LangGraph only schemas BaseModel/TypedDict/dataclass contexts, so a plain
    # ``dict`` raises there while the config schema can still describe it. The
    # config schema must not stand in for the context.
    with _client(_build(ScratchState, context_schema=dict)) as client:
        schemas = _schema_record(client, route)
    assert schemas["context_schema"] is None
    assert "configurable" in _properties(schemas["config_schema"])
    [record] = _warnings(caplog)
    assert "context_schema" in record.getMessage()
    assert record.exc_info is not None


@pytest.mark.parametrize("route", ROUTES)
def test_stdlib_typed_dict_context(
    route: str, caplog: pytest.LogCaptureFixture
) -> None:
    # The config schema embeds the context type, so below Python 3.12 both fail.
    with _client(_build(ScratchState, context_schema=StdlibContext)) as client:
        schemas = _schema_record(client, route)
    unsupported = ["config_schema", "context_schema"]
    if sys.version_info >= (3, 12):
        unsupported = []
    assert [k for k in SCHEMA_KEYS if schemas[k] is None] == unsupported
    messages = [record.getMessage() for record in _warnings(caplog)]
    assert len(messages) == len(unsupported)
    assert all(key in message for key, message in zip(unsupported, messages))


@pytest.mark.parametrize(
    ("recurse", "namespaces"),
    [("false", ["left", "right"]), ("true", ["left|inner", "right|inner"])],
)
def test_subgraph_warnings_name_the_failing_namespace(
    recurse: str, namespaces: list[str], caplog: pytest.LogCaptureFixture
) -> None:
    # Unnamed graphs are all called "LangGraph", so the name cannot tell them apart.
    def factory(checkpointer: Any) -> Any:
        def child() -> Any:
            graph = _build(OpaqueState)(None)
            if recurse == "true":
                middle = StateGraph(Question)
                middle.add_node("inner", graph)
                middle.add_edge(START, "inner")
                graph = middle.compile()
            return graph

        parent = StateGraph(Question)
        for name in ("left", "right"):
            parent.add_node(name, child())
            parent.add_edge(START, name)
        return parent.compile(checkpointer=checkpointer)

    with _client(factory) as client:
        response = client.get(
            f"/assistants/{ASSISTANT_ID}/subgraphs", params={"recurse": recurse}
        )
    assert response.status_code == 200, response.text
    messages = [record.getMessage() for record in _warnings(caplog)]
    assert messages
    for message in messages:
        assert f"assistant '{ASSISTANT_ID}'" in message
        assert sum(f"subgraph '{ns}'" in message for ns in namespaces) == 1
    for namespace in namespaces:
        for failed in ("input_schema", "output_schema", "'blob'"):
            assert any(f"subgraph '{namespace}'" in m and failed in m for m in messages)


def test_subgraph_state_schema_lists_every_channel() -> None:
    def factory(checkpointer: Any) -> Any:
        child = _build(OpaqueState, input_schema=Question, output_schema=Answer)
        parent = StateGraph(Question)
        parent.add_node("child", child(None))
        parent.add_edge(START, "child")
        return parent.compile(checkpointer=checkpointer)

    with _client(factory) as client:
        response = client.get(f"/assistants/{ASSISTANT_ID}/subgraphs")
    assert response.status_code == 200, response.text
    child = response.json()["child"]
    assert _properties(child["input_schema"]) == {"question"}
    assert _properties(child["state_schema"]) == {"question", "blob", "answer"}


@pytest.mark.parametrize("route", ROUTES)
def test_stdlib_typed_dict_graph_keeps_its_state_schema(route: str) -> None:
    # ``real_graphs`` states are ``typing.TypedDict``, which pydantic refuses to
    # schema below Python 3.12: input/output go ``None`` there, state does not.
    with real_client("echo") as client:
        schemas = _schema_record(client, route)
    assert _properties(schemas["state_schema"]) == {"messages"}
    unsupported = sys.version_info < (3, 12)
    assert (schemas["input_schema"] is None) == unsupported
    assert (schemas["output_schema"] is None) == unsupported
