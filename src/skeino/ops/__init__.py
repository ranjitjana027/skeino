"""Pure business-logic operations: threads, runs, assistants.

Ops classes have no HTTP/FastAPI awareness: client-visible failures are raised
as :mod:`skeino.errors` exceptions, which the api edge maps to HTTP responses.
They are composed inside ``skeino.app.create_app``, stored on
``app.state.skeino``, and handed to route handlers as dependencies by
``skeino.api._request``.
"""

from skeino.ops.assistants import AssistantOps
from skeino.ops.runs import RunOps
from skeino.ops.threads import ThreadOps

__all__ = ["AssistantOps", "RunOps", "ThreadOps"]
