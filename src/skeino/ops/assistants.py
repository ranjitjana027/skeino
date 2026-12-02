"""Assistant search/lookup and graph-schema introspection.

The v1 surface assumes a single-graph deployment per ``AssistantOps`` instance.
A simple in-memory registry can be layered on top to support multi-graph
deployments; for now ``default_assistant_id`` names the only assistant
exposed.
"""

import logging
from collections.abc import Callable
from datetime import datetime
from typing import Any
from uuid import NAMESPACE_URL, UUID, uuid5

from fastapi import HTTPException, status
from langchain_core.utils.pydantic import create_model
from langgraph import version as langgraph_version

from skeino.schemas import (
    AssistantModel,
    AssistantSearchRequest,
    GraphSchemaModel,
    ServerFlagsModel,
    ServerInfoModel,
)
from skeino.schemas.common import JsonValue
from skeino.serialization import serialize_mapping, serialize_optional_mapping
from skeino.tracing import tracing_enabled

logger = logging.getLogger(__name__)


def _graph_schemas(graph: Any, source: str) -> dict[str, dict[str, JsonValue] | None]:
    """Build each of a graph's JSON schemas independently.

    A schema that cannot be generated is logged and returned as ``None`` without
    affecting the others. ``state_schema`` instead types an undescribable channel
    as ``Any`` and is ``None`` only if the whole build fails.
    ``config_schema`` is LangGraph's whole config schema (#177).

    ``source`` identifies the graph in warnings; graph names are not unique.
    """
    builders: dict[str, Callable[[], Any]] = {
        "input_schema": lambda: graph.get_input_jsonschema(),
        "output_schema": lambda: graph.get_output_jsonschema(),
        "state_schema": lambda: _state_jsonschema(graph, source),
        "config_schema": lambda: graph.get_config_jsonschema(),
        "context_schema": lambda: graph.get_context_jsonschema(),
    }
    return {key: _build_schema(source, key, build) for key, build in builders.items()}


def _build_schema(
    source: str, key: str, build: Callable[[], Any]
) -> dict[str, JsonValue] | None:
    """Return one serialized schema, or ``None`` (logged) if it cannot be built."""
    try:
        return serialize_optional_mapping(build())
    except Exception:
        logger.warning(
            "Failed to build %s for %s; returning null", key, source, exc_info=True
        )
        return None


def _state_jsonschema(graph: Any, source: str) -> Any:
    """Return a JSON schema over the graph's stream channels, by update type.

    As in langgraph-api's ``_state_jsonschema``, a channel whose type cannot be
    described is typed as ``Any``, keeping the rest of the state.
    """
    fields: dict[str, Any] = {}
    for key in graph.stream_channels_list:
        channel = graph.channels[key]
        try:
            # Probe the channel alone so a failure can be pinned on it.
            create_model(key, __root__=(channel.UpdateType, None)).model_json_schema()
            fields[key] = (channel.UpdateType, None)
        except Exception:
            logger.warning(
                "Failed to build state_schema field %r for %s; typing it as Any",
                key,
                source,
                exc_info=True,
            )
            fields[key] = (Any, None)
    return create_model(graph.get_name("State"), **fields).model_json_schema()


class AssistantOps:
    """Singleton assistant facade backed by a single compiled graph."""

    def __init__(
        self,
        *,
        graph: Any,
        default_assistant_id: str,
        assistant_name: str | None = None,
        assistant_description: str | None = None,
        supported_assistant_ids: frozenset[str] | None = None,
        assistant_namespace: str = "https://skeino.local/assistants",
        now: datetime,
    ) -> None:
        """Capture the graph and immutable assistant metadata."""
        self._graph = graph
        self._default_assistant_id = default_assistant_id
        self._assistant_name = assistant_name
        self._assistant_description = assistant_description
        self._supported_ids: frozenset[str] = (
            supported_assistant_ids
            if supported_assistant_ids is not None
            else frozenset({default_assistant_id})
        )
        self._assistant_uuid: UUID = uuid5(
            NAMESPACE_URL, f"{assistant_namespace}/{default_assistant_id}"
        )
        self._created_at: datetime = now

    @property
    def assistant_uuid(self) -> UUID:
        """Stable deterministic UUID derived from the assistant id."""
        return self._assistant_uuid

    @property
    def run_ids(self) -> dict[str, str]:
        """The ``assistant_id`` and ``graph_id`` a run's config carries.

        The same values ``GET /assistants/{id}`` reports, whichever id a request
        named the assistant by.
        """
        return {
            "assistant_id": str(self._assistant_uuid),
            "graph_id": self._default_assistant_id,
        }

    @property
    def default_assistant_id(self) -> str:
        """Configured default assistant identifier."""
        return self._default_assistant_id

    def get_server_info(self, server_version: str) -> ServerInfoModel:
        """Return server information, including langgraph-api's capability flags.

        ``flags.langsmith`` is live: it reflects whether this process traces to
        LangSmith right now. The session flags are always on, because runs
        always accept ``langsmith_tracer`` (skeino.tracing).
        """
        return ServerInfoModel(
            status="ok",
            name=self._default_assistant_id,
            version=server_version,
            langgraph_py_version=langgraph_version.__version__,
            flags=ServerFlagsModel(langsmith=tracing_enabled()),
        )

    def matches(self, assistant_id: str) -> bool:
        """Return True only for ids that resolve to the singleton assistant.

        Accepts a supported id, the configured default id, or the deterministic
        assistant UUID (compared by value, so any valid textual form — uppercase,
        URN, braces — matches). A syntactically-valid but unrelated UUID is *not*
        accepted — it resolves to 404 via :meth:`ensure_supported`.
        """
        if assistant_id in self._supported_ids:
            return True
        if assistant_id == self._default_assistant_id:
            return True
        try:
            return UUID(assistant_id) == self._assistant_uuid
        except ValueError:
            return False

    def ensure_supported(self, assistant_id: str) -> None:
        """Validate that the requested assistant is available."""
        if self.matches(assistant_id):
            return
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Assistant {assistant_id!r} is not available.",
        )

    def search(self, request: AssistantSearchRequest) -> list[AssistantModel]:
        """Return the singleton assistant when it matches the filters."""
        assistant = self._build_assistant_model()

        if request.graph_id is not None and request.graph_id != assistant.graph_id:
            return []
        if request.name is not None:
            assistant_name = (assistant.name or "").lower()
            if request.name.lower() not in assistant_name:
                return []
        if request.metadata is not None:
            for key, value in request.metadata.items():
                if assistant.metadata.get(key) != value:
                    return []

        return [assistant][request.offset : request.offset + request.limit]

    def get(self, assistant_id: str) -> AssistantModel:
        """Return the singleton assistant for compatible IDs."""
        self.ensure_supported(assistant_id)
        return self._build_assistant_model()

    def get_schemas(self, assistant_id: str) -> GraphSchemaModel:
        """Return graph schemas for the singleton assistant."""
        self.ensure_supported(assistant_id)
        return GraphSchemaModel(
            graph_id=self._default_assistant_id,
            **_graph_schemas(self._graph, self._log_source),
        )

    def get_graph(
        self, assistant_id: str, *, xray: bool | int = False
    ) -> dict[str, Any]:
        """Return the graph structure (nodes, edges) for visualization.

        ``xray`` is forwarded to LangGraph to expand subgraph internals.
        """
        self.ensure_supported(assistant_id)
        graph_obj = self._graph.get_graph(xray=xray)
        raw = graph_obj.to_json()
        return serialize_mapping(raw)

    def get_subgraphs(
        self, assistant_id: str, *, recurse: bool = False
    ) -> dict[str, Any]:
        """Return subgraph schemas, or the main graph schema if no subgraphs.

        ``recurse`` is forwarded to LangGraph to descend into nested subgraphs.
        """
        self.ensure_supported(assistant_id)
        subgraphs_raw = dict(self._graph.get_subgraphs(recurse=recurse))
        if not subgraphs_raw:
            schemas = _graph_schemas(self._graph, self._log_source)
            return {self._default_assistant_id: schemas}
        return {
            str(name): _graph_schemas(
                subgraph, f"subgraph {str(name)!r} of {self._log_source}"
            )
            for name, subgraph in subgraphs_raw.items()
        }

    @property
    def _log_source(self) -> str:
        """How warnings name this assistant's graph."""
        return f"assistant {self._default_assistant_id!r}"

    def _build_assistant_model(self) -> AssistantModel:
        """Build the singleton assistant descriptor."""
        created_at = self._created_at.isoformat()
        return AssistantModel(
            assistant_id=self._assistant_uuid,
            graph_id=self._default_assistant_id,
            config={},
            context={},
            created_at=created_at,
            updated_at=created_at,
            metadata={"runtime": "skeino", "created_by": "system"},
            version=1,
            name=self._assistant_name,
            description=self._assistant_description,
        )
