"""The client's side of a realtime session: admission, the relay, its limits, and the charge.

Frames pass both ways as they are. The gateway reads two kinds: the runner's `response.done`, for
token counts, and a client's event that carries MCP tools, which it may hold back
(docs/product-specs/sdk-alterations.md).
"""

import asyncio
import json
import logging
import math
import time
from collections import Counter
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from typing import Any
from uuid import uuid4

import anyio
from starlette.responses import Response
from starlette.websockets import WebSocket, WebSocketDisconnect

from inference_gateway.adapters.ledger import SQLiteLedger
from inference_gateway.adapters.ledger_writer import LedgerWriter
from inference_gateway.core.admission import Caller
from inference_gateway.core.backend import (
    BackendError,
    BackendUnavailable,
    NotPermitted,
    QuotaExhausted,
)
from inference_gateway.core.models import Finished
from inference_gateway.core.payer import Payer
from inference_gateway.core.realtime import (
    Dialect,
    Frame,
    RealtimeBackend,
    RealtimeRequest,
    RealtimeSession,
)

PROTOCOL = "realtime"
# A runner that takes no frame for this long has stopped reading. Waiting longer would hide that the
# client has left.
SEND_SECONDS = 10
# No session has this many tokens, and the ledger can't store much larger numbers.
TOKEN_LIMIT = 1_000_000_000
EXPIRED, LOST = (1008, "session_expired"), (1011, "session_lost")
MCP_REFUSED = "This gateway doesn't pass MCP tools to runners. Use function tools instead."
# Codes an endpoint may put in a close frame (RFC 6455 7.4); 3000 and above are applications' own.
SENDABLE = frozenset({1000, 1001, 1002, 1003, 1007, 1008, 1009, 1010, 1011, 1012, 1013, 1014})


class Refused(Exception):
    """A session that won't start. The message is fixed text, safe to show the client."""

    def __init__(self, message: str, status: int, retry_after: int | None = None) -> None:
        super().__init__(message)
        self.status, self.retry_after = status, retry_after


class SessionSlots:
    """Sessions open in this process, which is the only one that serves this ledger and engine."""

    def __init__(self, per_user: int, total: int) -> None:
        self.per_user, self.total = per_user, total
        self._users: Counter[str] = Counter()
        self.open = 0

    @contextmanager
    def hold(self, user_id: str | None) -> Iterator[None]:
        """`None` is a caller the gateway can't tell from others: only the total applies."""
        if user_id is not None and self._users[user_id] >= self.per_user:
            raise Refused(
                f"You have {self.per_user} realtime session(s) open, the most allowed. "
                "Close one first.",
                429,
            )
        if self.open >= self.total:
            raise Refused("Every realtime session is in use. Try again shortly.", 503, 30)
        self.open += 1
        if user_id is not None:
            self._users[user_id] += 1
        try:
            yield
        finally:
            self.open -= 1
            if user_id is not None:
                self._users[user_id] -= 1
                if not self._users[user_id]:
                    del self._users[user_id]


def dialect_of(socket: WebSocket) -> Dialect:
    values = ",".join(socket.headers.getlist("openai-beta"))
    offered = ",".join(socket.headers.getlist("sec-websocket-protocol"))
    beta = "realtime=v1" in {v.strip() for v in values.split(",")}
    return "beta" if beta or "openai-beta.realtime-v1" in offered else "current"


async def serve_realtime(
    socket: WebSocket,
    backend: RealtimeBackend | None,
    slots: SessionSlots,
    caller: Caller,
    *,
    request_id: str,
    ledger: SQLiteLedger | None,
    writer: LedgerWriter | None,
    ledger_backend: str,
    failure: Callable[[str, int, str | None], Response],
) -> None:
    """Runs one session from its handshake to its charge. The caller has authenticated the key.

    The runner is reserved before the client's socket is accepted, so a session that can't start is
    an HTTP error with a reason.
    """
    started = False
    try:
        request = _request(socket, backend, request_id, caller.payer)
        assert backend is not None
        principal = caller.principal
        with slots.hold(caller.user_id):
            if ledger and writer and principal:
                try:
                    await writer.write(
                        ledger.begin,
                        request_id,
                        principal,
                        request.model,
                        ledger_backend,
                        PROTOCOL,
                        "minute",
                    )
                except ValueError:
                    raise Refused("Model has no configured retail price", 400) from None
            call = _Call(socket)
            outcome = "failed"
            try:
                session = await backend.open(request)
                try:
                    if writer and ledger:
                        writer.send(ledger.bind_job, request_id, session.job_id)
                    wanted = socket.scope.get("subprotocols") or ()
                    await socket.accept(
                        "realtime" if "realtime" in wanted else None,
                        headers=[(b"x-request-id", request_id.encode())],
                    )
                    started = True
                    outcome = await call.run(session)
                finally:
                    call.stop()
                    await session.aclose()
            except asyncio.CancelledError:
                outcome = "disconnected"
                raise
            finally:
                with anyio.CancelScope(shield=True):
                    if ledger and writer:
                        if call.seconds is not None:
                            writer.send(ledger.record_session, request_id, call.seconds, call.usage)
                        writer.send(ledger.outcome, request_id, outcome)
                        await writer.flush()
                # Times, counts and how it ended: never what was said.
                logging.getLogger("inference_gateway").info(
                    json.dumps(
                        {
                            "event": "realtime_session_finished",
                            "request_id": request_id,
                            "model": request.model,
                            "dialect": request.dialect,
                            "outcome": outcome,
                            "seconds": call.seconds,
                            "close_code": call.code,
                        }
                    )
                )
    except (Refused, BackendError) as exc:
        if started:
            raise
        await socket.send_denial_response(_denial(exc, failure))


def _request(
    socket: WebSocket, backend: RealtimeBackend | None, request_id: str, payer: Payer | None
) -> RealtimeRequest:
    query = socket.query_params
    for name, meaning in (("intent", "transcription sessions"), ("call_id", "joining a call")):
        if name in query:
            raise Refused(f"This gateway doesn't offer {meaning}", 400)
    model = query.get("model", "")
    if not model:
        raise Refused("Name a model: /v1/realtime?model=...", 400)
    if backend is None or not backend.accepts(model):
        raise Refused("Model is not available for realtime sessions", 400)
    dialect = dialect_of(socket)
    if dialect not in backend.dialects(model):
        older, newer = "the beta Realtime API", "the current Realtime API"
        asked, other = (older, newer) if dialect == "beta" else (newer, older)
        raise Refused(f"This model doesn't speak {asked}. Use {other}.", 400)
    return RealtimeRequest(request_id, model, dialect, payer)


def _denial(
    exc: Refused | BackendError, failure: Callable[[str, int, str | None], Response]
) -> Response:
    if isinstance(exc, Refused):
        code = "rate_limit_exceeded" if exc.status == 429 else None
        response, retry_after = failure(str(exc), exc.status, code), exc.retry_after
    else:
        busy = isinstance(exc, BackendUnavailable)
        message = (
            "Every realtime runner is busy or away. Try again shortly."
            if busy
            else exc.public_message
            if isinstance(exc, QuotaExhausted | NotPermitted)
            else "Realtime session could not start"
        )
        response = failure(message, exc.status_code, exc.error_code)
        retry_after = 30 if busy else None
    if retry_after is not None:
        response.headers["retry-after"] = str(retry_after)
    return response


class _Call:
    """One accepted socket and its runner, until either ends it or its time is up."""

    def __init__(self, socket: WebSocket) -> None:
        self.socket, self.limit = socket, 0
        self.code: int | None = None
        self.seconds: int | None = None
        self.usage: Finished | None = None
        self._since: float | None = None

    def stop(self) -> None:
        """Ends the charged time, once: before anything slow is closed."""
        if self._since is not None and self.seconds is None:
            # The timer fires just after the limit, and that isn't the client's to pay for.
            self.seconds = min(self.limit, max(1, math.ceil(time.monotonic() - self._since)))

    async def run(self, session: RealtimeSession) -> str:
        self.limit, self._since = session.max_seconds, time.monotonic()
        client = asyncio.create_task(self._from_client(session))
        runner = asyncio.create_task(self._from_runner(session))
        try:
            done, _ = await asyncio.wait(
                {client, runner}, timeout=self.limit, return_when=asyncio.FIRST_COMPLETED
            )
            self.stop()
            if client in done:
                self.code = client.result()
                if self.code is not None:
                    return "succeeded" if self.code in {1000, 1001} else "disconnected"
                ending = LOST
            elif runner in done:
                runner.result()
                theirs = session.close_code
                ending = (
                    LOST
                    if session.lost
                    else (theirs, "")
                    if theirs is not None and (theirs in SENDABLE or 3000 <= theirs < 5000)
                    else (1000, "")
                )
            else:
                ending = EXPIRED
            self.code = ending[0]
            try:
                await self.socket.close(*ending)
            except (RuntimeError, WebSocketDisconnect):
                return "disconnected"  # The client left in the same moment.
            return "failed" if ending == LOST else "succeeded"
        finally:
            for task in (client, runner):
                task.cancel()
            await asyncio.gather(client, runner, return_exceptions=True)

    async def _from_client(self, session: RealtimeSession) -> int | None:
        """Relays until the client leaves, and answers with its close code.

        None means that the runner stopped reading.
        """
        while True:
            message = await self.socket.receive()
            if message["type"] == "websocket.disconnect":
                return int(message.get("code") or 1005)
            text = message.get("text")
            frame: Frame = text if text is not None else message["bytes"]
            if not session.allows_mcp and (event := _with_mcp(frame)):
                await self.socket.send_text(_mcp_error(event))
                continue
            try:
                async with asyncio.timeout(SEND_SECONDS):
                    await session.send(frame)
            except TimeoutError:
                return None

    async def _from_runner(self, session: RealtimeSession) -> None:
        while (frame := await session.receive()) is not None:
            if isinstance(frame, bytes):
                await self._deliver(self.socket.send_bytes, frame)
                continue
            # Most frames are audio, so only the one that counts tokens is parsed.
            if '"response.done"' in frame:
                self._count(frame)
            await self._deliver(self.socket.send_text, frame)

    async def _deliver(self, send: Callable[[Any], Any], frame: Frame) -> None:
        try:
            await send(frame)
        except (RuntimeError, WebSocketDisconnect):
            await asyncio.Event().wait()  # The client has gone; `_from_client` says how.

    def _count(self, frame: str) -> None:
        """Adds up tokens, kept beside the charge. A bad count is no reason to hang up."""
        try:
            event = json.loads(frame)
            usage = event["response"]["usage"]
            read, written = usage["input_tokens"], usage["output_tokens"]
            cached = (usage.get("input_token_details") or {}).get("cached_tokens") or 0
        except (ValueError, KeyError, TypeError, AttributeError, RecursionError):
            return
        counts = (read, written, cached)
        if event.get("type") != "response.done" or any(
            type(n) is not int or not 0 <= n <= TOKEN_LIMIT for n in counts
        ):
            return
        last = self.usage or Finished("stop", 0, 0, 0)
        self.usage = Finished(
            "stop",
            last.input_tokens + read,
            last.output_tokens + written,
            min(last.cached_input_tokens + cached, last.input_tokens + read),
        )


def _with_mcp(frame: Frame) -> dict[str, Any] | None:
    """The client's event when it gives the runner an MCP tool, and otherwise None."""
    # Most frames are audio, so only one that can hold the word is parsed. JSON may spell it with
    # escapes (\u006d is an m), which base64 never contains.
    if isinstance(frame, str):
        possible = "mcp" in frame or "\\u" in frame
    else:
        possible = b"mcp" in frame or b"\\u" in frame
    if not possible:
        return None
    try:
        event = json.loads(frame)
    except (ValueError, RecursionError):
        return None  # Not an event; the runner says so.
    if not isinstance(event, dict):
        return None
    for holder in (event.get("session"), event.get("response")):
        tools = holder.get("tools") if isinstance(holder, dict) else None
        if isinstance(tools, list) and any(
            isinstance(tool, dict) and tool.get("type") == "mcp" for tool in tools
        ):
            return event
    return None


def _mcp_error(event: dict[str, Any]) -> str:
    return json.dumps(
        {
            "type": "error",
            "event_id": "event_" + uuid4().hex,
            "error": {
                "type": "invalid_request_error",
                "code": "mcp_not_allowed",
                "message": MCP_REFUSED,
                "param": "tools",
                "event_id": event.get("event_id"),
            },
        }
    )
