"""In-process MetadataStore implementation.

Provides the same async surface as :class:`skeino.persistence.MetadataStore`
without touching Postgres. Useful for tests, ``langgraph dev``-style local
runs, and any deployment where durability is not required.
"""

from collections.abc import Collection, Sequence
from copy import deepcopy
from datetime import timedelta

from skeino.persistence._common import (
    new_run_row,
    new_thread_row,
    resolve_sort_by,
    thread_exists_error,
    ttl_payload,
    utcnow,
)
from skeino.persistence.base import IN_FLIGHT_RUN_STATUSES, RunRow, ThreadRow
from skeino.schemas import (
    JsonValue,
    MultitaskStrategy,
    RunStatus,
    ThreadIfExists,
    ThreadSearchRequest,
    ThreadStatus,
    ThreadTtlConfig,
)


class InMemoryMetadataStore:
    """Dict-backed thread + run metadata store."""

    def __init__(self) -> None:
        """Initialise empty thread and run maps."""
        self._threads: dict[str, ThreadRow] = {}
        self._runs: dict[str, RunRow] = {}

    async def setup(self) -> None:
        """No-op; the dicts are already ready."""
        return None

    async def fetch_thread_row(self, thread_id: str) -> ThreadRow | None:
        """Return the stored row for ``thread_id`` (or None)."""
        return deepcopy(self._threads.get(thread_id))

    async def create_thread(
        self,
        thread_id: str,
        *,
        metadata: dict[str, JsonValue],
        config: dict[str, JsonValue],
        ttl: ThreadTtlConfig | None,
        if_exists: ThreadIfExists,
    ) -> ThreadRow:
        """Insert a thread row and return it."""
        if thread_id in self._threads:
            if if_exists == "do_nothing":
                return deepcopy(self._threads[thread_id])
            raise thread_exists_error(thread_id)
        now = utcnow()
        row = new_thread_row(
            thread_id, now, metadata=metadata, config=config, ttl=ttl_payload(ttl, now)
        )
        self._threads[thread_id] = deepcopy(row)
        return deepcopy(row)

    async def update_thread(
        self,
        thread_id: str,
        *,
        status_value: ThreadStatus | None = None,
        config: dict[str, JsonValue] | None = None,
        metadata: dict[str, JsonValue] | None = None,
        mark_state_updated: bool = False,
    ) -> None:
        """Update mutable thread fields, leaving an empty update unchanged."""
        if (
            status_value is None
            and config is None
            and metadata is None
            and not mark_state_updated
        ):
            return
        row = self._threads.get(thread_id)
        if row is None:
            return
        # Copy before the first write: a value that fails to copy must leave
        # the row untouched.
        config, metadata = deepcopy(config), deepcopy(metadata)
        row["updated_at"] = utcnow()
        if status_value is not None:
            row["status"] = status_value
        if config is not None:
            row["config"] = config
        if metadata is not None:
            row["metadata"] = metadata
        if mark_state_updated:
            row["state_updated_at"] = utcnow()

    async def release_busy_thread(
        self,
        thread_id: str,
        status_value: ThreadStatus,
        *,
        mark_state_updated: bool = False,
    ) -> bool:
        """Set a busy thread's status if no run is in flight on it.

        Atomic: nothing here awaits, so no other coroutine interleaves.
        """
        row = self._threads.get(thread_id)
        if row is None or row["status"] != "busy":
            return False
        if any(
            str(run["thread_id"]) == thread_id
            and run["status"] in IN_FLIGHT_RUN_STATUSES
            for run in self._runs.values()
        ):
            return False
        now = utcnow()
        row["updated_at"] = now
        row["status"] = status_value
        if mark_state_updated:
            row["state_updated_at"] = now
        return True

    async def search_thread_rows(self, request: ThreadSearchRequest) -> list[ThreadRow]:
        """List thread rows respecting basic filter / pagination flags."""
        rows = list(self._threads.values())
        if request.ids:
            allowed = {str(item) for item in request.ids}
            rows = [r for r in rows if str(r["thread_id"]) in allowed]
        if request.status is not None:
            rows = [r for r in rows if r["status"] == request.status]
        sort_by = resolve_sort_by(request)
        # None (e.g. a never-written state_updated_at) sorts first, as in SQLite/Mongo.
        rows.sort(
            key=lambda r: (r[sort_by] is not None, r[sort_by]),  # type: ignore[literal-required]
            reverse=(request.sort_order != "asc"),
        )
        return deepcopy(rows[request.offset : request.offset + request.limit])

    async def delete_thread(self, thread_id: str) -> None:
        """Delete a thread and its run rows."""
        self._threads.pop(thread_id, None)
        self._runs = {
            run_id: row
            for run_id, row in self._runs.items()
            if str(row["thread_id"]) != thread_id
        }

    async def create_run(
        self,
        run_id: str,
        thread_id: str,
        assistant_id: str,
        metadata: dict[str, JsonValue],
        kwargs: dict[str, JsonValue],
        multitask_strategy: MultitaskStrategy,
    ) -> RunRow:
        """Insert a run row and return it."""
        row = new_run_row(
            run_id,
            thread_id,
            utcnow(),
            assistant_id=assistant_id,
            metadata=metadata,
            kwargs=kwargs,
            multitask_strategy=multitask_strategy,
        )
        self._runs[run_id] = deepcopy(row)
        return deepcopy(row)

    async def update_run_status(
        self,
        run_id: str,
        status_value: RunStatus,
        *,
        error: str | None = None,
    ) -> bool:
        """Update an in-flight run's status; return whether a row was updated.

        Terminal rows are left as they are.
        """
        row = self._runs.get(run_id)
        if row is None or row["status"] not in IN_FLIGHT_RUN_STATUSES:
            return False
        row["status"] = status_value
        row["updated_at"] = utcnow()
        row["error"] = error  # always written, as in the SQL/Mongo stores
        return True

    async def fetch_run_row(self, thread_id: str, run_id: str) -> RunRow | None:
        """Return a run row scoped to ``thread_id``."""
        row = self._runs.get(run_id)
        if row is None or str(row["thread_id"]) != thread_id:
            return None
        return deepcopy(row)

    async def list_run_rows(
        self,
        thread_id: str,
        *,
        limit: int,
        offset: int,
        status_value: RunStatus | None,
    ) -> list[RunRow]:
        """List runs for a thread sorted newest-first."""
        rows = [r for r in self._runs.values() if str(r["thread_id"]) == thread_id]
        if status_value is not None:
            rows = [r for r in rows if r["status"] == status_value]
        rows.sort(key=lambda r: r["created_at"], reverse=True)
        return deepcopy(rows[offset : offset + limit])

    async def delete_run(self, thread_id: str, run_id: str) -> None:
        """Delete a run row scoped to ``thread_id``."""
        row = self._runs.get(run_id)
        if row is not None and str(row["thread_id"]) == thread_id:
            del self._runs[run_id]

    async def touch_runs(self, run_ids: Sequence[str]) -> None:
        """Bump ``updated_at`` on the given in-flight runs (heartbeat)."""
        now = utcnow()
        for run_id in run_ids:
            row = self._runs.get(run_id)
            if row is not None and row["status"] in IN_FLIGHT_RUN_STATUSES:
                row["updated_at"] = now

    async def fail_stale_runs(
        self,
        *,
        stale_after_seconds: float,
        exclude_run_ids: Collection[str],
        error: str,
    ) -> list[RunRow]:
        """Mark in-flight runs not heartbeated within the window ``error``."""
        now = utcnow()
        cutoff = now - timedelta(seconds=stale_after_seconds)
        excluded = set(exclude_run_ids)
        failed: list[RunRow] = []
        for run_id, row in self._runs.items():
            if (
                row["status"] in IN_FLIGHT_RUN_STATUSES
                and row["updated_at"] < cutoff
                and run_id not in excluded
            ):
                row["status"] = "error"
                row["error"] = error
                row["updated_at"] = now
                failed.append(deepcopy(row))
        return failed
