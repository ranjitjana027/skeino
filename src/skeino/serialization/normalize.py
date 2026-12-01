"""Inbound normalizers that prepare HTTP payloads for the LangGraph runtime."""

import logging
from collections.abc import Sequence
from typing import Any, Final
from uuid import UUID

from langchain_core.messages.utils import convert_to_messages
from langchain_core.runnables.config import CONFIG_KEYS
from langgraph.types import Command

from skeino.schemas import CheckpointConfigModel, CommandModel, JsonValue

logger = logging.getLogger(__name__)

# The ``configurable`` keys that select which checkpoint of a thread is used.
_CHECKPOINT_COORDINATES: Final[tuple[str, ...]] = (
    "checkpoint_ns",
    "checkpoint_id",
    "checkpoint_map",
)


def normalize_input_payload(input_payload: JsonValue) -> Any:
    """Convert JSON request input into LangGraph-ready Python objects."""
    if isinstance(input_payload, dict):
        normalized_payload: dict[str, Any] = {}
        for key, value in input_payload.items():
            if key == "messages" and isinstance(value, list):
                normalized_payload[key] = list(convert_to_messages(value))
            else:
                normalized_payload[key] = normalize_input_payload(value)
        return normalized_payload

    if isinstance(input_payload, list):
        return [normalize_input_payload(item) for item in input_payload]

    return input_payload


def normalize_command_payload(command: CommandModel | None) -> Command | None:
    """Convert an HTTP command payload into a LangGraph command."""
    if command is None:
        return None
    return Command(
        update=normalize_input_payload(command.update),
        resume=normalize_input_payload(command.resume),
        goto=normalize_input_payload(command.goto),
    )


def coerce_stream_modes(stream_mode: str | Sequence[str]) -> list[str]:
    """Normalize stream mode inputs into a list."""
    if isinstance(stream_mode, str):
        return [stream_mode]
    return list(stream_mode)


def _fold_custom_keys(config: dict[str, Any]) -> tuple[dict[str, Any], dict[str, Any]]:
    """Split ``config`` into its LangChain keys and a complete ``configurable``.

    LangGraph moves every other top-level key into ``configurable``, over what
    is already there. Doing that here leaves it nothing to move, so what is set
    on ``configurable`` afterwards holds. As in LangGraph, ``None`` and empty
    containers are not moved.
    """
    known = {key: value for key, value in config.items() if key in CONFIG_KEYS}
    configurable = dict(known.get("configurable", {}))
    for key, value in config.items():
        if key not in CONFIG_KEYS and value not in (None, [], {}, ()):
            configurable[key] = value
    return known, configurable


def build_thread_config(
    thread_id: str,
    config: dict[str, JsonValue],
    checkpoint: CheckpointConfigModel | None = None,
    run_id: str | None = None,
    assistant_id: str | None = None,
    graph_id: str | None = None,
) -> dict[str, Any]:
    """Build the runnable config used for LangGraph calls.

    ``thread_id``, ``run_id`` and ``checkpoint`` always win over ``config``,
    which comes from the client. A ``checkpoint`` that names a coordinate drops
    every one ``config`` names, not only those it replaces: a leftover one can
    move the run off the requested checkpoint. For a run, ``run_id``,
    ``assistant_id`` and ``graph_id`` are the server's as well, so all three are
    required together, and the ``config`` keys given a different value or
    dropped are logged by name.

    Raises:
        ValueError: ``run_id`` was given without both ids, or the ids without it.

    """
    given = (run_id is not None, assistant_id is not None, graph_id is not None)
    if any(given) and not all(given):
        raise ValueError(
            "A run's config needs its run_id, assistant_id and graph_id together."
        )
    merged_config, configurable = _fold_custom_keys(
        {key: normalize_input_payload(value) for key, value in config.items()}
    )
    requested = dict(configurable)
    configurable["thread_id"] = thread_id

    if checkpoint is not None and (
        checkpoint.checkpoint_ns
        or checkpoint.checkpoint_id
        or checkpoint.checkpoint_map is not None
    ):
        for key in _CHECKPOINT_COORDINATES:
            configurable.pop(key, None)
        if checkpoint.checkpoint_ns:
            configurable["checkpoint_ns"] = checkpoint.checkpoint_ns
        if checkpoint.checkpoint_id:
            configurable["checkpoint_id"] = checkpoint.checkpoint_id
        if checkpoint.checkpoint_map is not None:
            configurable["checkpoint_map"] = normalize_input_payload(
                checkpoint.checkpoint_map
            )

    merged_config["configurable"] = configurable

    if run_id is not None:
        sent_run_id = merged_config.get("run_id")
        merged_config["run_id"] = UUID(run_id)
        configurable["run_id"] = run_id
        served = {"assistant_id": assistant_id, "graph_id": graph_id}
        configurable.update(served)
        # Overwritten, not defaulted: when ``metadata.run_id`` matches the one
        # on the checkpoint a run starts from, LangGraph treats the run as a
        # resume and ignores its input. Final state is read back by it too.
        metadata = merged_config.get("metadata") or {}
        identity = {"run_id": run_id, "thread_id": thread_id, **served}
        merged_config["metadata"] = {**metadata, **identity}
        replaced = _overridden(requested, configurable, ("run_id", *served))
        replaced += [
            f"metadata.{key}"
            for key in _overridden(metadata, identity, tuple(identity))
        ]
        if sent_run_id is not None and str(sent_run_id) != run_id:
            replaced.append("config.run_id")
        _log_ignored_keys(
            thread_id,
            run_id,
            elsewhere=_overridden(
                requested, configurable, ("thread_id", *_CHECKPOINT_COORDINATES)
            ),
            replaced=replaced,
        )

    return merged_config


def _overridden(
    requested: dict[str, Any], effective: dict[str, Any], owned: tuple[str, ...]
) -> list[str]:
    """List the ``owned`` keys requested but dropped or given another value."""
    return [
        key
        for key in owned
        if key in requested and requested[key] != effective.get(key)
    ]


def _log_ignored_keys(
    thread_id: str, run_id: str, *, elsewhere: list[str], replaced: list[str]
) -> None:
    """Record, without their values, the client config keys a run did not use.

    A warning when a key named another thread or checkpoint (``elsewhere``).
    Only information when the run's identity alone was ``replaced``: a
    ``RemoteGraph`` forwards its parent's on every call.
    """
    if elsewhere or replaced:
        logger.log(
            logging.WARNING if elsewhere else logging.INFO,
            "Run %s on thread %s ignored client config keys: %s",
            run_id,
            thread_id,
            ", ".join([*elsewhere, *replaced]),
        )
