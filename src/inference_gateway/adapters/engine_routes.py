"""A place in the gateway's routes for the embedded engine's own HTTP app.

The engine exists only while the gateway runs, and routes are declared before that, so the mount
is a slot: empty until the engine's app is put in, and empty again when it is taken out.
"""

import json
from typing import Any

from starlette.types import ASGIApp, Receive, Scope, Send

UNAVAILABLE = json.dumps(
    {"error": {"message": "Engine routes are unavailable", "type": "api_error"}}
).encode()


class EngineRoutes:
    def __init__(self) -> None:
        self.app: ASGIApp | None = None

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if self.app is None:
            await _unavailable(scope, send)
            return
        # The engine's app compares request paths with the paths it defines, so it is shown them
        # as a proxy that strips a prefix would: the path without the mount, and the mount as
        # `root_path`, which is where its links and its schema say they are served.
        prefix = scope.get("root_path", "")
        child: dict[str, Any] = dict(scope)
        if prefix and scope["path"].startswith(prefix):
            child["path"] = scope["path"][len(prefix) :] or "/"
            if raw := scope.get("raw_path"):
                child["raw_path"] = raw[len(prefix.encode()) :] or b"/"
            # Starlette's note of the root outside its mounts; with it the prefix would count twice.
            child.pop("app_root_path", None)
        await self.app(child, receive, send)


async def _unavailable(scope: Scope, send: Send) -> None:
    if scope["type"] == "websocket":
        await send({"type": "websocket.close", "code": 1013})
        return
    await send(
        {
            "type": "http.response.start",
            "status": 503,
            "headers": [(b"content-type", b"application/json")],
        }
    )
    await send({"type": "http.response.body", "body": UNAVAILABLE})
