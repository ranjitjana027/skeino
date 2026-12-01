"""Stream-mode dispatcher.

``Streamer.stream`` picks one of two execution paths:

* ``["events"]`` — proxy ``graph.astream_events`` (LangGraph v2 events).
* anything else — straight ``graph.astream`` with the requested modes, faithful
  to a real LangGraph server: ``values`` = full state per super-step,
  ``updates`` = per-node deltas, ``custom`` = graph-emitted writer events
  (forwarded whatever their type).

Message streaming follows the upstream server (``langgraph_api/stream.py``):
``messages-tuple`` is not a LangGraph mode, so it is requested as ``messages``
and each ``(message_chunk, metadata)`` pair is sent as a ``messages`` event.
Plain ``messages`` (the SDK's legacy mode) is accumulated per message id: a
``messages/metadata`` event on a message's first chunk, then
``messages/partial`` (streamed chunks) or ``messages/complete`` (a whole
message) carrying the message so far. When both are requested, the tuple form
wins, as upstream.

With ``stream_subgraphs``, an event from a subgraph is named ``mode|namespace``
(tuple ``messages`` events included; the legacy ``messages/*`` ones are not).

State-bearing events (``values`` and ``updates``) are passed through a
fail-closed output-key filter so internal pipeline fields do not leak through
them. Other modes are not filtered, ``checkpoints``, ``tasks``, ``debug`` and
``events`` included.
If the graph hides state, whatever has no keys to filter by (a non-mapping
snapshot, a bare node delta or list item) is withheld and logged.
LangGraph's ``__interrupt__`` is exempt: it is protocol, not graph state, and a
client that never sees it cannot tell that a run paused for human input.

The runner is intentionally stateless across calls; per-stream state lives in
locals of the async generator.
"""

import logging
from collections.abc import Mapping
from typing import Any, AsyncIterator

from langchain_core.messages import (
    BaseMessage,
    BaseMessageChunk,
    message_chunk_to_message,
)
from pydantic import RootModel

from skeino.schemas import JsonValue, RunCreateRequest
from skeino.serialization import (
    normalize_input_payload,
    serialize_mapping,
    serialize_value,
)

logger = logging.getLogger(__name__)

# What LangGraph puts beside graph state: how a paused run reports what it is
# waiting for. Matched exactly, as are all reserved names: a graph may name its
# own keys and nodes ``__something__``.
_INTERRUPT_KEY = "__interrupt__"
# Beside the node names of an ``updates`` payload: ``{"cached": bool}``.
_METADATA_KEY = "__metadata__"


def hides_state_keys(graph: Any, output_keys: frozenset[str] | None) -> bool:
    """Whether the graph's state has keys that its output schema leaves out.

    Every ``StateGraph`` reports an output schema, built from its state when
    none was declared, so having one does not mean anything is hidden. Private
    channels count as hidden. A Functional API graph has no state of its own,
    only LangGraph's ``__`` channels. ``True`` when the state cannot be
    inspected.
    """
    if output_keys is None:
        return False
    builder = getattr(graph, "builder", None)
    channels = getattr(graph if builder is None else builder, "channels", None)
    if not isinstance(channels, Mapping):
        return True
    return any(
        name not in output_keys
        for name in channels
        # Without a builder these are LangGraph's own; with one, state keys.
        if builder is not None or not name.startswith("__")
    )


def _is_cache_metadata(key: str, value: JsonValue) -> bool:
    return (
        key == _METADATA_KEY
        and isinstance(value, dict)
        and set(value) == {"cached"}
        and isinstance(value["cached"], bool)
    )


def _dump_message(message: BaseMessage) -> JsonValue:
    """Dump a message as upstream sends it on message events (``model_dump()``).

    Lossless, unlike the display serializer used for state: a streamed tool
    call is rebuilt client-side from ``tool_call_chunks`` (raw argument
    fragments, their index, and no id on continuation chunks), which that
    serializer drops.
    """
    return serialize_value(message.model_dump())


class Streamer:
    """Dispatch graph streams across the supported LangGraph stream modes."""

    def __init__(self, graph: Any) -> None:
        """Capture the graph and resolve its declared output keys for filtering."""
        self._graph = graph
        self._output_keys: frozenset[str] | None = self._resolve_output_keys()
        # What has no keys to filter by is withheld only if something is hidden.
        self._hides_state = hides_state_keys(graph, self._output_keys)
        # LangGraph lets a node take the cache channel's name.
        self._has_metadata_node = _METADATA_KEY in getattr(graph, "nodes", ())

    def _resolve_output_keys(self) -> frozenset[str] | None:
        schema = getattr(self._graph, "output_schema", None)
        if schema is None:
            # No declared output schema → no filtering (everything passes).
            return None
        if isinstance(schema, type) and issubclass(schema, RootModel):
            # Functional API (@entrypoint): the output is the whole return
            # value, not state keys, so there is nothing to filter by.
            return None
        # Pydantic model schema: keys live in model_fields.
        model_fields = getattr(schema, "model_fields", None)
        if isinstance(model_fields, dict) and model_fields:
            return frozenset(model_fields.keys())
        # TypedDict / annotated-class schema (the common LangGraph case, e.g.
        # `StateGraph(State, output=OutputState)`): the declared keys are
        # introspectable via __annotations__, so we can still filter precisely
        # without leaking internal state — and without dropping `messages`.
        annotations = getattr(schema, "__annotations__", None)
        if isinstance(annotations, dict) and annotations:
            return frozenset(annotations.keys())
        # Genuinely opaque schema. Fail *closed*: an empty allow-set drops every
        # field rather than leaking internal pipeline state to clients.
        logger.warning(
            "Could not resolve output schema fields for %s; filtering out "
            "all streamed values to avoid leaking internal fields",
            type(self._graph).__name__,
        )
        return frozenset()

    def _is_allowed(self, key: str) -> bool:
        """Whether a state key may be streamed to clients.

        ``__interrupt__`` rides in the same payload as graph state but is not
        graph state, and the SDK's ``useStream`` reads it straight off the
        ``values`` event. Dropping it would leave the client with a run that
        simply stopped.
        """
        if key == _INTERRUPT_KEY:
            return True
        return self._output_keys is None or key in self._output_keys

    def filter_values(self, payload: JsonValue) -> JsonValue:
        """Apply the fail-closed output filter to a full-state snapshot.

        Public so a state read outside a live stream (a run's final state)
        honours the same output schema as the stream. A mapping is filtered by
        key. Anything else has no keys to check: ``None`` is returned in its
        place if the graph hides state, and it is returned as it is otherwise.
        """
        if isinstance(payload, dict):
            return self._filter_values(payload)
        if payload is None or not self._hides_state:
            return payload
        self._log_dropped("a state snapshot", payload)
        return None

    @staticmethod
    def _log_dropped(what: str, value: JsonValue) -> None:
        """Record that the output filter withheld something, without its content."""
        logger.warning(
            "The output filter dropped %s of type %s: it has no state keys to "
            "check against the output schema",
            what,
            type(value).__name__,
        )

    def _filter_values(self, payload: dict[str, JsonValue]) -> dict[str, JsonValue]:
        """Drop non-output keys from a ``values`` (full-state) snapshot."""
        if self._output_keys is None:
            return payload
        return {k: v for k, v in payload.items() if self._is_allowed(k)}

    def _filter_updates(self, payload: dict[str, JsonValue]) -> dict[str, JsonValue]:
        """Drop non-output keys from each node's delta in an ``updates`` event.

        An ``updates`` payload is ``{node_name: {state_key: value}}``. Node
        deltas carry internal pipeline fields (routing metadata, raw reports,
        etc.), so apply the same fail-closed allow-set to each node's update.
        """
        if self._output_keys is None:
            return payload
        filtered: dict[str, JsonValue] = {}
        for node, update in payload.items():
            if node == _INTERRUPT_KEY or (
                not self._has_metadata_node and _is_cache_metadata(node, update)
            ):
                # Added by LangGraph, not a node delta.
                filtered[node] = update
            else:
                filtered[node] = self._filter_node_update(node, update)
        return filtered

    def _filter_node_update(self, node: str, update: JsonValue) -> JsonValue:
        """Filter one node's delta.

        A mapping is filtered by key. Anything else is returned as it is unless
        the graph hides state. Then a list (a node's several ``Command``s
        writing one key, or a list-state subgraph's delta) is filtered item by
        item, mappings by key and anything but ``None`` removed, and any other
        delta becomes ``None``.
        """
        if isinstance(update, dict):
            return self._filter_values(update)
        if update is None or not self._hides_state:
            return update
        if not isinstance(update, list):
            self._log_dropped(f"the update of node {node!r}", update)
            return None
        items: list[JsonValue] = []
        for item in update:
            if isinstance(item, dict):
                items.append(self._filter_values(item))
            elif item is None:
                items.append(item)
            else:
                self._log_dropped(f"an item of node {node!r}'s update", item)
        return items

    async def stream(
        self,
        runnable_input: Any,
        config: dict[str, Any],
        request: RunCreateRequest,
        stream_modes: list[str],
    ) -> AsyncIterator[tuple[str, JsonValue]]:
        """Yield ``(event_name, payload)`` tuples for one streaming run.

        Payloads are any JSON value: ``custom`` writes and message events need
        not be objects.
        """
        if stream_modes == ["events"]:
            async for event in self._graph.astream_events(
                runnable_input,
                config,
                version="v2",
                interrupt_before=request.interrupt_before,
                interrupt_after=request.interrupt_after,
                durability=request.durability,
            ):
                yield "events", serialize_mapping(event)
            return

        # ``messages-tuple`` is the server's name for LangGraph's ``messages``.
        graph_modes = list(
            dict.fromkeys(
                "messages" if mode == "messages-tuple" else mode
                for mode in stream_modes
            )
        )
        as_tuples = "messages-tuple" in stream_modes
        # Plain ``messages`` mode: each message accumulated so far, by id.
        accumulated: dict[str | None, BaseMessage] = {}

        async for chunk in self._graph.astream(
            runnable_input,
            config,
            context=normalize_input_payload(request.context),
            # Always a list, so every chunk is tagged with its mode; a single
            # mode as a string would yield bare payloads, and a
            # ``(message, metadata)`` pair would be misread as ``(mode, data)``.
            stream_mode=graph_modes,
            interrupt_before=request.interrupt_before,
            interrupt_after=request.interrupt_after,
            durability=request.durability,
            subgraphs=request.stream_subgraphs,
        ):
            # ``(namespace, mode, payload)`` with subgraphs, else ``(mode, payload)``.
            mode, payload = chunk[-2], chunk[-1]
            namespace = chunk[0] if len(chunk) == 3 else ()
            # A subgraph's event is named ``mode|namespace``; the root's, ``mode``.
            event_name = "|".join((mode, *namespace))
            if mode == "messages":
                if as_tuples:
                    message, metadata = payload
                    yield (
                        event_name,
                        [_dump_message(message), serialize_value(metadata)],
                    )
                else:
                    # Upstream leaves the legacy events un-namespaced.
                    for event in self._accumulate_message(accumulated, *payload):
                        yield event
                continue
            event_payload = serialize_value(payload)
            if mode in ("values", "updates"):
                if isinstance(event_payload, dict):
                    event_payload = (
                        self._filter_values(event_payload)
                        if mode == "values"
                        else self._filter_updates(event_payload)
                    )
                elif self._hides_state:
                    self._log_dropped(f"a {mode} event", event_payload)
                    continue
            yield event_name, event_payload

    @staticmethod
    def _accumulate_message(
        accumulated: dict[str | None, BaseMessage],
        message: BaseMessage,
        metadata: dict[str, Any],
    ) -> list[tuple[str, JsonValue]]:
        """Events for one ``messages``-mode chunk, upstream's legacy v1 shape."""
        events: list[tuple[str, JsonValue]] = []
        previous = accumulated.get(message.id)
        if previous is None:
            events.append(
                (
                    "messages/metadata",
                    {str(message.id): {"metadata": serialize_value(metadata)}},
                )
            )
            accumulated[message.id] = message
        elif isinstance(previous, BaseMessageChunk) and isinstance(
            message, BaseMessageChunk
        ):
            accumulated[message.id] = previous + message
        else:
            # A whole message under an id already seen replaces it: adding two
            # whole messages would build a prompt template, not a message.
            accumulated[message.id] = message
        name = (
            "messages/partial"
            if isinstance(message, BaseMessageChunk)
            else "messages/complete"
        )
        whole = message_chunk_to_message(accumulated[message.id])
        events.append((name, [_dump_message(whole)]))
        return events
