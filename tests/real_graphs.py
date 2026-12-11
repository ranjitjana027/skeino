"""Real compiled LangGraph graphs for conformance tests.

``FakeGraph`` (``tests/conftest.py``) stays the tool for failure injection, but
it only emits the chunk shapes someone thought to give it — which is how a
``messages``-mode regression shipped unnoticed (#113). The graphs here are
genuine ``StateGraph`` compilations run through skeino's public
``create_app`` with in-memory persistence: no Docker, no LLM, milliseconds per
run, and every stream chunk has exactly the shape LangGraph really produces.

Each builder takes the checkpointer skeino resolves and returns the compiled
graph, matching ``create_app(graphs={...})``'s factory signature.
"""

from __future__ import annotations

import asyncio
import itertools
import json
import operator
import threading
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from typing import Annotated, Any, TypedDict

from fastapi.testclient import TestClient
from langchain_core.language_models import BaseChatModel
from langchain_core.language_models.fake_chat_models import GenericFakeChatModel
from langchain_core.messages import (
    AIMessage,
    AIMessageChunk,
    AnyMessage,
    HumanMessage,
)
from langchain_core.outputs import ChatGeneration, ChatGenerationChunk, ChatResult
from langchain_core.runnables import RunnableConfig
from langgraph.config import get_stream_writer
from langgraph.func import entrypoint, task
from langgraph.graph import START, StateGraph
from langgraph.graph.message import add_messages
from langgraph.runtime import Runtime
from langgraph.types import Command, interrupt
from pydantic import BaseModel

from skeino import SkeinoSettings, create_app

ASSISTANT_ID = "agent"
FAKE_LLM_REPLY = "the quick brown fox"
INTERNAL_VALUE = "internal-pipeline-detail"
# A tool call streamed in fragments, as providers do: the first chunk names the
# call, later ones carry only argument text (no id, no name) and its index.
TOOL_CALL_ID = "call_1"
TOOL_CALL_ARG_FRAGMENTS = ('{"q": ', '"fox"}')
FAILURE_MESSAGE = "graph exploded"
GATE_TIMEOUT_SECONDS = 5.0

# Holds ``gated`` runs open until the test releases them; see ``gate()``.
_GATE = threading.Event()
_GATE.set()  # open by default: outside gate() ``gated`` behaves like ``echo``
# Set by a ``gated`` run once it is parked at the gate (input consumed).
_ENTERED = threading.Event()


class MessagesState(TypedDict):
    messages: Annotated[list[AnyMessage], add_messages]


class StateWithInternal(TypedDict):
    messages: Annotated[list[AnyMessage], add_messages]
    internal: str


class TypedOutput(TypedDict):
    messages: Annotated[list[AnyMessage], add_messages]


class PydanticOutput(BaseModel):
    messages: list[AnyMessage]


class ParentState(TypedDict):
    messages: Annotated[list[AnyMessage], add_messages]
    inner_result: str


def _last_text(state: dict[str, Any]) -> str:
    messages = state.get("messages") or []
    return str(messages[-1].content) if messages else ""


def build_echo(checkpointer: Any) -> Any:
    """One node that replies ``echo: <last message>``."""

    def reply(state: MessagesState) -> dict[str, Any]:
        return {"messages": [AIMessage(f"echo: {_last_text(state)}")]}

    graph = StateGraph(MessagesState)
    graph.add_node("reply", reply)
    graph.add_edge(START, "reply")
    return graph.compile(checkpointer=checkpointer)


def _build_with_internal(checkpointer: Any, output_schema: type) -> Any:
    def reply(state: StateWithInternal) -> dict[str, Any]:
        return {
            "messages": [AIMessage(f"echo: {_last_text(state)}")],
            "internal": INTERNAL_VALUE,
        }

    graph = StateGraph(StateWithInternal, output_schema=output_schema)
    graph.add_node("reply", reply)
    graph.add_edge(START, "reply")
    return graph.compile(checkpointer=checkpointer)


def build_typed_output(checkpointer: Any) -> Any:
    """State carries an ``internal`` key; the TypedDict output schema hides it."""
    return _build_with_internal(checkpointer, TypedOutput)


def build_pydantic_output(checkpointer: Any) -> Any:
    """Same as ``typed_output`` but with a Pydantic output schema."""
    return _build_with_internal(checkpointer, PydanticOutput)


def build_writer(checkpointer: Any) -> Any:
    """Emits ``custom`` events: a dict payload and a non-dict (string) payload."""

    def work(state: MessagesState) -> dict[str, Any]:
        write = get_stream_writer()
        write({"progress": 50})
        write("plain-text-progress")
        return {"messages": [AIMessage("done")]}

    graph = StateGraph(MessagesState)
    graph.add_node("work", work)
    graph.add_edge(START, "work")
    return graph.compile(checkpointer=checkpointer)


def build_interrupting(checkpointer: Any) -> Any:
    """Pauses on ``interrupt("approve?")``; resumes with the answer."""

    def ask(state: MessagesState) -> dict[str, Any]:
        answer = interrupt("approve?")
        return {"messages": [AIMessage(f"approved: {answer}")]}

    graph = StateGraph(MessagesState)
    graph.add_node("ask", ask)
    graph.add_edge(START, "ask")
    return graph.compile(checkpointer=checkpointer)


def build_gated(checkpointer: Any) -> Any:
    """Echo that blocks until the test opens ``gate()``, keeping its thread busy."""

    async def reply(state: MessagesState) -> dict[str, Any]:
        _ENTERED.set()
        opened = await asyncio.to_thread(_GATE.wait, GATE_TIMEOUT_SECONDS)
        if not opened:
            raise TimeoutError("gated run never released; open gate() in the test")
        return {"messages": [AIMessage(f"echo: {_last_text(state)}")]}

    graph = StateGraph(MessagesState)
    graph.add_node("reply", reply)
    graph.add_edge(START, "reply")
    return graph.compile(checkpointer=checkpointer)


def build_failing(checkpointer: Any) -> Any:
    """One node that raises ``ValueError(FAILURE_MESSAGE)``."""

    def explode(state: MessagesState) -> dict[str, Any]:
        raise ValueError(FAILURE_MESSAGE)

    graph = StateGraph(MessagesState)
    graph.add_node("explode", explode)
    graph.add_edge(START, "explode")
    return graph.compile(checkpointer=checkpointer)


def build_with_subgraph(checkpointer: Any) -> Any:
    """Parent graph whose only node is a compiled subgraph."""

    def inner_step(state: ParentState) -> dict[str, Any]:
        return {"inner_result": f"inner saw: {_last_text(state)}"}

    inner = StateGraph(ParentState)
    inner.add_node("inner_step", inner_step)
    inner.add_edge(START, "inner_step")

    parent = StateGraph(ParentState)
    parent.add_node("inner", inner.compile())
    parent.add_edge(START, "inner")
    return parent.compile(checkpointer=checkpointer)


def build_fake_llm(checkpointer: Any) -> Any:
    """A chat-model node, so ``messages`` mode carries real token chunks."""
    model = GenericFakeChatModel(messages=itertools.cycle([AIMessage(FAKE_LLM_REPLY)]))

    def call_model(state: MessagesState) -> dict[str, Any]:
        return {"messages": [model.invoke(state["messages"])]}

    graph = StateGraph(MessagesState)
    graph.add_node("call_model", call_model)
    graph.add_edge(START, "call_model")
    return graph.compile(checkpointer=checkpointer)


def build_subgraph_llm(checkpointer: Any) -> Any:
    """A chat-model node inside a subgraph, so token chunks carry a namespace."""
    parent = StateGraph(MessagesState)
    parent.add_node("inner", build_fake_llm(None))
    parent.add_edge(START, "inner")
    return parent.compile(checkpointer=checkpointer)


def build_nested_subgraph(checkpointer: Any) -> Any:
    """``with_subgraph`` nested once more: namespaces two levels deep."""
    parent = StateGraph(ParentState)
    parent.add_node("mid", build_with_subgraph(None))
    parent.add_edge(START, "mid")
    return parent.compile(checkpointer=checkpointer)


def build_subgraph_writer(checkpointer: Any) -> Any:
    """``writer`` as a subgraph, so ``custom`` events carry a namespace."""
    parent = StateGraph(MessagesState)
    parent.add_node("inner", build_writer(None))
    parent.add_edge(START, "inner")
    return parent.compile(checkpointer=checkpointer)


def build_line_break_node(checkpointer: Any) -> Any:
    """A subgraph node whose name contains a line break (LangGraph allows it)."""
    parent = StateGraph(MessagesState)
    parent.add_node("bad\nevent end", build_echo(None))
    parent.add_edge(START, "bad\nevent end")
    return parent.compile(checkpointer=checkpointer)


def build_subgraph_typed_output(checkpointer: Any) -> Any:
    """A ``TypedOutput`` parent around a subgraph that outputs ``internal``.

    So ``internal`` would ride the subgraph's events if they went unfiltered.
    """
    parent = StateGraph(StateWithInternal, output_schema=TypedOutput)
    parent.add_node("inner", _build_with_internal(None, StateWithInternal))
    parent.add_edge(START, "inner")
    return parent.compile(checkpointer=checkpointer)


# The ``configurable`` keys ``config_echo`` reports back.
ECHOED_CONFIG_KEYS = ("thread_id", "my_key", "user_id", "run_id")


def build_config_echo(checkpointer: Any) -> Any:
    """Replies with the ``ECHOED_CONFIG_KEYS`` its node's config carries, as JSON."""

    def reply(state: MessagesState, config: RunnableConfig) -> dict[str, Any]:
        configurable = config["configurable"]
        seen = {key: configurable.get(key) for key in ECHOED_CONFIG_KEYS}
        return {"messages": [AIMessage(json.dumps(seen))]}

    graph = StateGraph(MessagesState)
    graph.add_node("reply", reply)
    graph.add_edge(START, "reply")
    return graph.compile(checkpointer=checkpointer)


def _build_command_list(checkpointer: Any, output_schema: type) -> Any:
    def reply(state: StateWithInternal) -> list[Command[Any]]:
        return [
            Command(
                update={
                    "messages": [AIMessage(f"echo: {_last_text(state)}")],
                    "internal": INTERNAL_VALUE,
                }
            ),
            Command(update={"messages": [AIMessage("again")]}),
        ]

    graph = StateGraph(StateWithInternal, output_schema=output_schema)
    graph.add_node("reply", reply)
    graph.add_edge(START, "reply")
    return graph.compile(checkpointer=checkpointer)


def build_command_list(checkpointer: Any) -> Any:
    """A node returning ``Command``s that write one key twice.

    LangGraph then makes that node's ``updates`` delta a list of single-key
    dicts rather than one dict.
    """
    return _build_command_list(checkpointer, TypedOutput)


def build_subgraph_command_list(checkpointer: Any) -> Any:
    """Such a node in a subgraph that outputs ``internal``; the parent hides it."""
    parent = StateGraph(StateWithInternal, output_schema=TypedOutput)
    parent.add_node("inner", _build_command_list(None, StateWithInternal))
    parent.add_edge(START, "inner")
    return parent.compile(checkpointer=checkpointer)


def _build_calling(checkpointer: Any, child: Any, child_input: Any) -> Any:
    """A ``TypedOutput`` graph whose node invokes ``child`` as a subgraph."""

    def call(state: StateWithInternal) -> dict[str, Any]:
        child.invoke(child_input)
        return {"messages": [AIMessage("done")]}

    graph = StateGraph(StateWithInternal, output_schema=TypedOutput)
    graph.add_node("call", call)
    graph.add_edge(START, "call")
    return graph.compile(checkpointer=checkpointer)


def build_subgraph_list_state(checkpointer: Any) -> Any:
    """A subgraph whose whole state is a list, so its events name no state keys."""
    child = StateGraph(Annotated[list, operator.add])
    child.add_node("step", lambda state: [{"internal": INTERNAL_VALUE}])
    child.add_edge(START, "step")
    return _build_calling(checkpointer, child.compile(), [{"seed": INTERNAL_VALUE}])


def build_subgraph_entrypoint(checkpointer: Any) -> Any:
    """A Functional-API subgraph returning a bare string."""

    @entrypoint()
    def child(inputs: dict[str, Any]) -> str:
        return INTERNAL_VALUE

    return _build_calling(checkpointer, child, {})


def build_dunder_node(checkpointer: Any) -> Any:
    """A node named like one of LangGraph's reserved channels, writing ``internal``."""

    def reply(state: StateWithInternal) -> dict[str, Any]:
        return {"messages": [AIMessage("done")], "internal": INTERNAL_VALUE}

    graph = StateGraph(StateWithInternal, output_schema=TypedOutput)
    graph.add_node("__reply__", reply)
    graph.add_edge(START, "__reply__")
    return graph.compile(checkpointer=checkpointer)


def build_entrypoint_text(checkpointer: Any) -> Any:
    """Functional-API graph returning a bare string: no output keys to filter by."""

    @entrypoint(checkpointer=checkpointer)
    def answer(inputs: dict[str, Any]) -> str:
        return "answer"

    return answer


def build_list_state(checkpointer: Any) -> Any:
    """A root graph whose whole state is a list: no output keys to filter by."""
    graph = StateGraph(Annotated[list, operator.add])
    graph.add_node("step", lambda state: ["added"])
    graph.add_edge(START, "step")
    return graph.compile(checkpointer=checkpointer)


def _build_task_calling(checkpointer: Any, graph: StateGraph) -> Any:
    """Add a node that calls a ``@task`` returning a bare string."""

    @task
    def shout(text: str) -> str:
        return text.upper()

    def call(state: dict[str, Any]) -> dict[str, Any]:
        return {"messages": [AIMessage(shout(_last_text(state)).result())]}

    graph.add_node("call", call)
    graph.add_edge(START, "call")
    return graph.compile(checkpointer=checkpointer)


def build_task(checkpointer: Any) -> Any:
    """A ``@task`` in a graph that declares no output schema."""
    return _build_task_calling(checkpointer, StateGraph(MessagesState))


def build_task_typed_output(checkpointer: Any) -> Any:
    """A ``@task`` in a graph whose output schema hides ``internal``."""
    graph = StateGraph(StateWithInternal, output_schema=TypedOutput)
    return _build_task_calling(checkpointer, graph)


def build_plain_subgraph_list_state(checkpointer: Any) -> Any:
    """A list-state subgraph under a graph that hides nothing."""
    child = StateGraph(Annotated[list, operator.add])
    child.add_node("step", lambda state: ["added"])
    child.add_edge(START, "step")
    compiled = child.compile()

    def call(state: MessagesState) -> dict[str, Any]:
        compiled.invoke(["seed"])
        return {"messages": [AIMessage("done")]}

    graph = StateGraph(MessagesState)
    graph.add_node("call", call)
    graph.add_edge(START, "call")
    return graph.compile(checkpointer=checkpointer)


def build_metadata_node(checkpointer: Any) -> Any:
    """A node named like LangGraph's cache channel, writing ``internal``."""

    def reply(state: StateWithInternal) -> dict[str, Any]:
        return {"messages": [AIMessage("done")], "internal": INTERNAL_VALUE}

    graph = StateGraph(StateWithInternal, output_schema=TypedOutput)
    graph.add_node("__metadata__", reply)
    graph.add_edge(START, "__metadata__")
    return graph.compile(checkpointer=checkpointer)


# A state key named like a reserved channel, hidden by the output schema.
DunderState = TypedDict(
    "DunderState",
    {"messages": Annotated[list[AnyMessage], add_messages], "__secret__": str},
)


def build_dunder_key(checkpointer: Any) -> Any:
    graph = StateGraph(DunderState, output_schema=TypedOutput)
    graph.add_node(
        "reply",
        lambda state: {
            "messages": [AIMessage("done")],
            "__secret__": INTERNAL_VALUE,
        },
    )
    graph.add_edge(START, "reply")
    return graph.compile(checkpointer=checkpointer)


class NoOutput(TypedDict):
    pass


def build_empty_output(checkpointer: Any) -> Any:
    """An output schema naming nothing: no state may leave."""
    return _build_with_internal(checkpointer, NoOutput)


class PydanticAnswer(BaseModel):
    answer: str


def build_identity_echo(checkpointer: Any) -> Any:
    """Replies with the assistant and graph ids its node can see, as JSON."""

    def reply(
        state: MessagesState, config: RunnableConfig, runtime: Runtime[Any]
    ) -> dict[str, Any]:
        configurable = config["configurable"]
        metadata = config["metadata"]
        info = runtime.server_info
        seen = {
            "configurable": [configurable.get(k) for k in ("assistant_id", "graph_id")],
            "metadata": [metadata.get(k) for k in ("assistant_id", "graph_id")],
            "server_info": [info.assistant_id, info.graph_id] if info else None,
        }
        return {"messages": [AIMessage(json.dumps(seen))]}

    graph = StateGraph(MessagesState)
    graph.add_node("reply", reply)
    graph.add_edge(START, "reply")
    return graph.compile(checkpointer=checkpointer)


def build_plain_subgraph_messages(checkpointer: Any) -> Any:
    """A list-state subgraph of messages under a graph that hides nothing."""
    child = StateGraph(Annotated[list, add_messages])
    child.add_node("step", lambda state: [AIMessage("from the subgraph")])
    child.add_edge(START, "step")
    compiled = child.compile()

    def call(state: MessagesState) -> dict[str, Any]:
        compiled.invoke([HumanMessage("seed")])
        return {"messages": [AIMessage("done")]}

    graph = StateGraph(MessagesState)
    graph.add_node("call", call)
    graph.add_edge(START, "call")
    return graph.compile(checkpointer=checkpointer)


def build_entrypoint_model(checkpointer: Any) -> Any:
    """Functional-API graph typed to return a model, with a bare ``@task``."""

    @task
    def shout(text: str) -> str:
        return text.upper()

    def answer(inputs: dict[str, Any]) -> Any:
        return PydanticAnswer(answer=shout(inputs["q"]).result())

    # The class itself: this module's annotations are strings, and LangGraph
    # builds the output schema from the object it finds.
    answer.__annotations__["return"] = PydanticAnswer
    return entrypoint(checkpointer=checkpointer)(answer)


class CachedState(TypedDict):
    messages: Annotated[list[AnyMessage], add_messages]
    cached: str


def build_metadata_node_cached(checkpointer: Any) -> Any:
    """A node named like the cache channel, writing a hidden key named ``cached``."""
    graph = StateGraph(CachedState, output_schema=TypedOutput)
    graph.add_node("__metadata__", lambda state: {"cached": INTERNAL_VALUE})
    graph.add_edge(START, "__metadata__")
    return graph.compile(checkpointer=checkpointer)


class _ToolCallingChatModel(BaseChatModel):
    """Streams one ``search`` tool call in fragments (``GenericFakeChatModel``
    cannot stream a message with empty content)."""

    @property
    def _llm_type(self) -> str:
        return "tool-calling-fake"

    def _chunks(self) -> Iterator[ChatGenerationChunk]:
        for index, args in enumerate(TOOL_CALL_ARG_FRAGMENTS):
            first = index == 0
            yield ChatGenerationChunk(
                message=AIMessageChunk(
                    content="",
                    tool_call_chunks=[
                        {
                            "name": "search" if first else None,
                            "args": args,
                            "id": TOOL_CALL_ID if first else None,
                            "index": 0,
                        }
                    ],
                )
            )

    def _stream(self, *args: Any, **kwargs: Any) -> Iterator[ChatGenerationChunk]:
        yield from self._chunks()

    def _generate(self, *args: Any, **kwargs: Any) -> ChatResult:
        merged = None
        for chunk in self._chunks():
            merged = chunk if merged is None else merged + chunk
        assert merged is not None
        message = AIMessage(**merged.message.model_dump(exclude={"type"}))
        return ChatResult(generations=[ChatGeneration(message=message)])


def build_tool_call(checkpointer: Any) -> Any:
    """A chat-model node whose reply is a streamed tool call."""
    model = _ToolCallingChatModel()

    def call_model(state: MessagesState) -> dict[str, Any]:
        return {"messages": [model.invoke(state["messages"])]}

    graph = StateGraph(MessagesState)
    graph.add_node("call_model", call_model)
    graph.add_edge(START, "call_model")
    return graph.compile(checkpointer=checkpointer)


def build_entrypoint(checkpointer: Any) -> Any:
    """Functional-API graph: its output is the return value, not state keys."""

    @entrypoint(checkpointer=checkpointer)
    def answer(inputs: dict[str, Any]) -> dict[str, Any]:
        return {"answer": f"echo: {inputs['q']}"}

    return answer


def make_gated(entered: asyncio.Event, gate: asyncio.Event) -> Callable[[Any], Any]:
    """Two steps with a pause between: a run observably mid-flight.

    ``first`` writes a message and a ``custom`` event; ``second`` sets
    ``entered`` and waits on ``gate`` before replying — so a test can join the
    run while it is parked, then let it finish. Not in ``GRAPHS``: the events
    are per-test, and must belong to the test's event loop.
    """

    def build(checkpointer: Any) -> Any:
        def first(state: MessagesState) -> dict[str, Any]:
            get_stream_writer()({"step": "first"})
            return {"messages": [AIMessage("step one")]}

        async def second(state: MessagesState) -> dict[str, Any]:
            entered.set()
            await gate.wait()
            return {"messages": [AIMessage(f"step two after: {_last_text(state)}")]}

        graph = StateGraph(MessagesState)
        graph.add_node("first", first)
        graph.add_node("second", second)
        graph.add_edge(START, "first")
        graph.add_edge("first", "second")
        return graph.compile(checkpointer=checkpointer)

    return build


class NonFiniteState(TypedDict, total=False):
    messages: Annotated[list[AnyMessage], add_messages]
    ratio: float
    nested: dict[str, Any]


def build_non_finite(checkpointer: Any) -> Any:
    """One node that writes NaN and +/-Infinity into state, top-level and nested.

    A ratio divided by zero in a pandas or numpy step lands in state exactly so.
    """

    def compute(state: NonFiniteState) -> dict[str, Any]:
        return {
            "ratio": float("nan"),
            "nested": {
                "bounds": [float("inf"), float("-inf"), 1.5],
                "inner": {"x": float("nan")},
            },
        }

    graph = StateGraph(NonFiniteState)
    graph.add_node("compute", compute)
    graph.add_edge(START, "compute")
    return graph.compile(checkpointer=checkpointer)


GRAPHS: dict[str, Callable[[Any], Any]] = {
    "echo": build_echo,
    "typed_output": build_typed_output,
    "pydantic_output": build_pydantic_output,
    "writer": build_writer,
    "interrupting": build_interrupting,
    "with_subgraph": build_with_subgraph,
    "subgraph_llm": build_subgraph_llm,
    "nested_subgraph": build_nested_subgraph,
    "subgraph_writer": build_subgraph_writer,
    "line_break_node": build_line_break_node,
    "subgraph_typed_output": build_subgraph_typed_output,
    "fake_llm": build_fake_llm,
    "tool_call": build_tool_call,
    "gated": build_gated,
    "failing": build_failing,
    "entrypoint": build_entrypoint,
    "config_echo": build_config_echo,
    "command_list": build_command_list,
    "subgraph_command_list": build_subgraph_command_list,
    "subgraph_list_state": build_subgraph_list_state,
    "subgraph_entrypoint": build_subgraph_entrypoint,
    "dunder_node": build_dunder_node,
    "entrypoint_text": build_entrypoint_text,
    "list_state": build_list_state,
    "task": build_task,
    "task_typed_output": build_task_typed_output,
    "plain_subgraph_list_state": build_plain_subgraph_list_state,
    "metadata_node": build_metadata_node,
    "dunder_key": build_dunder_key,
    "empty_output": build_empty_output,
    "plain_subgraph_messages": build_plain_subgraph_messages,
    "entrypoint_model": build_entrypoint_model,
    "identity_echo": build_identity_echo,
    "metadata_node_cached": build_metadata_node_cached,
    "non_finite": build_non_finite,
}


@contextmanager
def real_client(graph_name: str) -> Iterator[TestClient]:
    """Yield a ``TestClient`` over skeino serving the named real graph."""
    app = create_app(
        graphs={ASSISTANT_ID: GRAPHS[graph_name]},
        settings=SkeinoSettings(default_assistant_id=ASSISTANT_ID),
    )
    with TestClient(app) as client:
        yield client


@contextmanager
def gate() -> Iterator[threading.Event]:
    """Close the ``gated`` graph's gate for the block; always reopen on exit.

    Inside the block ``gated`` runs stay busy; ``.set()`` releases them early.
    Reopening on exit means a failing test never leaves a run hanging.
    """
    _ENTERED.clear()
    _GATE.clear()
    try:
        yield _GATE
    finally:
        _GATE.set()


def wait_until_gated(timeout: float = GATE_TIMEOUT_SECONDS) -> None:
    """Block until a ``gated`` run has reached the gate inside ``gate()``.

    A run's status flips to ``running`` before the graph executes, so polling
    status alone races the node; this proves the node consumed its input.
    """
    if not _ENTERED.wait(timeout):
        raise TimeoutError("no gated run reached the gate")


def user_input(text: str = "hi") -> dict[str, Any]:
    """Run ``input`` payload carrying one user message."""
    return {"messages": [{"role": "user", "content": text}]}


def parse_sse(body: str) -> list[tuple[str, Any]]:
    """Split an SSE body into ``(event, decoded data)`` pairs, in order."""
    events: list[tuple[str, Any]] = []
    for frame in body.split("\n\n"):
        name: str | None = None
        data_lines: list[str] = []
        for line in frame.splitlines():
            if line.startswith("event: "):
                name = line[len("event: ") :]
            elif line.startswith("data: "):
                data_lines.append(line[len("data: ") :])
        if name is None:
            continue
        raw = "\n".join(data_lines)
        events.append((name, json.loads(raw) if raw else None))
    return events
