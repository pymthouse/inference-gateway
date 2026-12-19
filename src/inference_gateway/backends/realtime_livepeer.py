"""Realtime sessions on persistent runners, through Builder Core's paid sessions."""

import json
from dataclasses import dataclass
from urllib.parse import urlencode

import anyio
from livepeer_builder import (
    ActorApi,
    ActorContext,
    EngineError,
    JobFailed,
    NoCapacity,
    OperationConflict,
    OperationExists,
    ProxiedRequest,
    Session,
    SessionRequest,
)
from livepeer_builder.api import SessionSocket

from inference_gateway.backends.actors import EngineActors
from inference_gateway.backends.discovery import from_approved, origin
from inference_gateway.config import GRACE_SECONDS, LivepeerSettings, ModelRoute, RealtimeOptions
from inference_gateway.core.backend import BackendConflict, BackendError, BackendUnavailable
from inference_gateway.core.realtime import Dialect, Frame, RealtimeRequest

IDLE_SECONDS = 30
# The runner is paid from its reservation, so one that then goes silent is given up.
SETUP_SECONDS = 10
SECRET_LIMIT = 256 * 1024
# The session ended for a reason that neither side asked for.
LOST = frozenset({"funding_stopped", "interrupted", "released", "open_failed"})


def _options(route: ModelRoute) -> RealtimeOptions:
    return route.realtime or RealtimeOptions()


class LivepeerRealtimeBackend:
    def __init__(self, engine: ActorApi, settings: LivepeerSettings) -> None:
        self.engine = engine
        self.routes = tuple(r for r in settings.routes if r.mode == "realtime")
        self.approved = frozenset(origin(url) for url in settings.approved_orchestrators)
        self.actors = EngineActors(settings)

    def accepts(self, model: str) -> bool:
        return any(r.name == model for r in self.routes)

    def dialects(self, model: str) -> frozenset[Dialect]:
        """What any of the model's apps speaks; `open` picks one that speaks the client's."""
        served = (_options(r).connect.serves for r in self.routes if r.name == model)
        return frozenset[Dialect]().union(*served)

    def _free(self, route: ModelRoute) -> bool:
        health = self.engine.health()
        return (
            health.ready
            and health.discovery_fresh
            and any(
                runner.mode == "persistent"
                and (runner.capacity_available is None or runner.capacity_available > 0)
                and from_approved(runner, self.approved)
                for runner in self.engine.discovery.candidates(route.app)
            )
        )

    def models(self) -> tuple[str, ...]:
        return tuple(sorted({r.name for r in self.routes if self._free(r)}))

    def _route(self, request: RealtimeRequest) -> ModelRoute:
        """The first configured app with a free runner. With none free, the first, so the engine
        says why it can't be had. A failed session isn't tried on another app, as for jobs."""
        able = [
            r
            for r in self.routes
            if r.name == request.model and request.dialect in _options(r).connect.serves
        ]
        if not able:
            raise BackendUnavailable("No app serves this model in this dialect")
        return next((r for r in able if self._free(r)), able[0])

    async def open(self, request: RealtimeRequest) -> "LivepeerRealtimeSession":
        route = self._route(request)
        options = _options(route)
        actor = self.actors.paying(request.payer)
        try:
            session = await self.engine.sessions.open(
                actor,
                SessionRequest(
                    app=route.app,
                    operation_ref=request.request_id,
                    max_duration_s=options.max_session_seconds + GRACE_SECONDS,
                    idle_timeout_s=IDLE_SECONDS,
                    keepalive_path=options.keepalive_path,
                    relay="verbatim",
                ),
            )
        except JobFailed as exc:
            raise self.actors.job_error(exc.job) from None
        except NoCapacity:
            raise BackendUnavailable("Every realtime runner is busy") from None
        except (OperationConflict, OperationExists):
            raise BackendConflict("Session already opened") from None
        except EngineError as exc:
            raise (
                self.actors.refusal(exc) or BackendUnavailable("Realtime session could not start")
            ) from None
        paid = _PaidSession(self.engine, actor, session)
        try:
            with anyio.fail_after(SETUP_SECONDS):
                socket = await self._connect(paid, route, options, request.dialect)
        except BaseException as exc:
            await paid.close()
            if isinstance(exc, EngineError | TimeoutError):
                raise BackendError("Realtime runner could not be reached") from None
            raise
        return LivepeerRealtimeSession(paid, socket, options)

    async def _connect(
        self, paid: "_PaidSession", route: ModelRoute, options: RealtimeOptions, dialect: Dialect
    ) -> SessionSocket:
        connect = options.connect
        headers: tuple[tuple[str, str], ...]
        if connect.style == "client_secret":
            secret = await self._secret(paid, connect.secret_paths[dialect], dialect)
            headers = (("sec-websocket-protocol", f"realtime, openai-insecure-api-key.{secret}"),)
        else:
            headers = (("openai-beta", "realtime=v1"),) if dialect == "beta" else ()
        return await self.engine.sessions.connect(
            paid.actor,
            paid.session.id,
            ProxiedRequest(
                method="GET",
                path=connect.path,
                query=urlencode({"model": route.name}),
                headers=headers,
            ),
        )

    async def _secret(self, paid: "_PaidSession", path: str, dialect: Dialect) -> str:
        """A secret that opens the session's one socket. It never leaves this process."""
        body = b"{}" if dialect == "beta" else b'{"session":{"type":"realtime"}}'
        reply = await self.engine.sessions.forward(
            paid.actor,
            paid.session.id,
            ProxiedRequest(
                method="POST",
                path=path,
                headers=(("content-type", "application/json"),),
                body=body,
            ),
        )
        raw = bytearray()
        try:
            async for chunk in reply.chunks():
                raw.extend(chunk)
                if len(raw) > SECRET_LIMIT:
                    raise BackendError("Realtime runner's answer is too long")
        finally:
            await reply.aclose()
        if reply.status_code == 503:
            raise BackendUnavailable("Realtime runner is busy")
        if not 200 <= reply.status_code < 300:
            raise BackendError("Realtime runner refused the session")
        try:
            answer = json.loads(raw)
            secret = answer["client_secret"]["value"] if dialect == "beta" else answer["value"]
        except (ValueError, KeyError, TypeError):
            secret = None
        # It goes into a header, as one subprotocol among others.
        if not isinstance(secret, str) or not secret.isascii() or not secret.isprintable():
            raise BackendError("Realtime runner gave no usable secret")
        if not secret or set(secret) & set(' ,;"'):
            raise BackendError("Realtime runner gave no usable secret")
        return secret


@dataclass(frozen=True)
class _PaidSession:
    """An engine session and the actor that opened it, who is the only one who may use it."""

    engine: ActorApi
    actor: ActorContext
    session: Session

    async def close(self) -> None:
        """An open session keeps paying, so a cancelled caller doesn't stop this."""
        with anyio.CancelScope(shield=True):
            await self.engine.sessions.close(self.actor, self.session.id)


class LivepeerRealtimeSession:
    def __init__(self, paid: _PaidSession, socket: SessionSocket, options: RealtimeOptions) -> None:
        self.max_seconds, self.allows_mcp = options.max_session_seconds, options.allow_mcp
        self._paid, self._socket = paid, socket

    @property
    def job_id(self) -> str:
        return str(self._paid.session.job_id)

    @property
    def close_code(self) -> int | None:
        return self._socket.close_code

    @property
    def lost(self) -> bool:
        return self._socket.ending in LOST

    async def receive(self) -> Frame | None:
        return await self._socket.receive()

    async def send(self, frame: Frame) -> None:
        await self._socket.send(frame)

    async def aclose(self) -> None:
        with anyio.CancelScope(shield=True):
            try:
                await self._socket.close()
            finally:
                await self._paid.close()
