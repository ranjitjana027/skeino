"""In-memory-specific metadata-store behaviour.

Protocol behaviour lives in the shared contract (``tests/store_contract.py``),
run against this store by ``tests/unit/test_store_contract.py``.
"""

from typing import Any
from uuid import uuid4

import pytest

from skeino.persistence import InMemoryMetadataStore


class _Uncopyable:
    def __deepcopy__(self, memo: dict[int, Any]) -> Any:
        raise RuntimeError("cannot copy")


@pytest.mark.parametrize("field", ["config", "metadata"])
async def test_update_thread_that_fails_to_copy_changes_nothing(field: str) -> None:
    # The database stores write an update whole or not at all; so must this one.
    store = InMemoryMetadataStore()
    tid = str(uuid4())
    await store.create_thread(
        tid, metadata={"a": 1}, config={"c": 1}, ttl=None, if_exists="raise"
    )
    before = await store.fetch_thread_row(tid)
    values: dict[str, Any] = {"config": {"c": 2}, "metadata": {"a": 2}}
    values[field] = {"bad": _Uncopyable()}

    with pytest.raises(RuntimeError, match="cannot copy"):
        await store.update_thread(
            tid, status_value="busy", mark_state_updated=True, **values
        )

    assert await store.fetch_thread_row(tid) == before
