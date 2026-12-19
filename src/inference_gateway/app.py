"""Application composition root. Own configuration and backend selection here."""

import asyncio
import json
import logging
import time
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable
from contextlib import aclosing, asynccontextmanager, nullcontext, suppress
from dataclasses import replace
from functools import partial
from typing import Any
from uuid import uuid4

from fastapi import FastAPI, Request, WebSocket
from fastapi.responses import JSONResponse, Response
from pydantic import ValidationError

from inference_gateway.accounting import MeteredBackend, reconciliation_loop
from inference_gateway.adapters import response_api
from inference_gateway.adapters.admission import (
    OpenAdmission,
    RegistryAdmission,
    SharedKeyAdmission,
    UnavailableAdmission,
    presented,
)
from inference_gateway.adapters.alterations import RefusedRequest, refuse_stored_state
from inference_gateway.adapters.engine_routes import EngineRoutes
from inference_gateway.adapters.http_stream import ManagedStreamingResponse
from inference_gateway.adapters.ledger import SQLiteLedger
from inference_gateway.adapters.ledger_writer import LedgerWriter
from inference_gateway.adapters.model_catalog import (
    FAMILY_ENDPOINTS,
    TRANSLATED_ENDPOINTS,
    UNKNOWN_DATE,
    Listing,
    caller_family,
    render,
)
from inference_gateway.adapters.native_http import NativeHTTPResponse
from inference_gateway.adapters.native_request import envelope
from inference_gateway.adapters.realtime_socket import SessionSlots, serve_realtime
from inference_gateway.adapters.reports import attach_reports
from inference_gateway.adapters.responses import (
    Protocol,
    ResponseIdentity,
    anthropic_stream,
    openai_stream,
    response,
    sse,
)
from inference_gateway.adapters.schemas import AnthropicRequest, OpenAIRequest
from inference_gateway.adapters.translate import anthropic_request, openai_request
from inference_gateway.backends.accounting import FakeAccounting, UnavailableAccounting
from inference_gateway.backends.livepeer import LivepeerBackend
from inference_gateway.catalog import CatalogError
from inference_gateway.config import LivepeerSettings, ModelRoute, Settings
from inference_gateway.core.accounting import AccountingSource
from inference_gateway.core.admission import Admission, NotAdmitted
from inference_gateway.core.backend import Backend, BackendError
from inference_gateway.core.models import Event
from inference_gateway.core.native import NativeBackend
from inference_gateway.core.realtime import RealtimeBackend
from inference_gateway.core.service import GenerationService
from inference_gateway.runtime import (
    EngineFactory,
    build_engine,
    engine_admission,
    engine_routes,
    livepeer_backend,
    load_livepeer_settings,
    load_settings,
)
from inference_gateway.testing import FakeBackend, FakeRealtimeBackend

UNAVAILABLE_ON_ENDPOINT = "Model is not available on this endpoint"
# Anthropic's model list pages; this one is always complete, so a cursor would be meaningless.
UNSUPPORTED_LIST_QUERY = frozenset({"limit", "after_id", "before_id"})
# Both the list and its error envelope depend on the caller's SDK headers.
LIST_VARY = "anthropic-version, x-typesafe-sdk"


class ClientDisconnected(Exception):
    pass


async def while_connected[T](request: Request, work: Awaitable[T]) -> T:
    """Cancel generation even when a nonstream client or pre-header client leaves."""

    async def run() -> T:
        return await work

    async def watch() -> None:
        while True:
            if (await request.receive())["type"] == "http.disconnect":
                return

    task = asyncio.create_task(run())
    watcher = asyncio.create_task(watch())
    try:
        await asyncio.wait({task, watcher}, return_when=asyncio.FIRST_COMPLETED)
        if task.done():
            return await task
        raise ClientDisconnected()
    finally:
        watcher.cancel()
        if not task.done():
            task.cancel()
        await asyncio.gather(task, watcher, return_exceptions=True)


def error_payload(
    protocol: Protocol, message: str, kind: str, code: str | None = None
) -> dict[str, Any]:
    error = {"message": message, "type": kind}
    if code is not None:
        error["code"] = code
    if protocol == "anthropic":
        return {"type": "error", "error": error}
    return {"error": {**error, "param": None, "code": code or kind}}


def failure(
    protocol: Protocol, message: str, status: int, request_id: str, code: str | None = None
) -> JSONResponse:
    kinds = {
        400: "invalid_request_error",
        401: "authentication_error",
        403: "permission_error",
        409: "invalid_request_error",
        # OpenAI's quota error; Anthropic has no quota type at 429. x-should-retry stops either SDK.
        429: "insufficient_quota" if protocol != "anthropic" else "rate_limit_error",
        499: "api_error",
        502: "api_error",
        503: "api_error",
        504: "timeout_error",
    }
    return JSONResponse(
        error_payload(
            protocol,
            message,
            "rate_limit_error" if code == "rate_limit_exceeded" else kinds[status],
            code,
        ),
        status_code=status,
        headers={
            "x-request-id": request_id,
            "request-id": request_id,
            "x-should-retry": "false",
        },
    )


def not_admitted(protocol: Protocol, refused: NotAdmitted, request_id: str) -> JSONResponse:
    """A refusal as the caller's protocol words it, with the scheme's challenge when it has one."""
    response = failure(protocol, refused.message, refused.status, request_id)
    if refused.challenge:
        response.headers["WWW-Authenticate"] = refused.challenge
    if refused.status == 503:
        # Nothing was learned about the credential, so the caller may try it again.
        del response.headers["x-should-retry"]
    return response


def model_listing(name: str, routes: tuple[ModelRoute, ...]) -> Listing:
    """Several routes can serve one model; each field takes the first value configured."""
    named = [r for r in routes if r.name == name]
    released = next((r.release_date for r in named if r.release_date), None)
    return Listing(
        name,
        next((r.display_name for r in named if r.display_name), name),
        next((r.description for r in named if r.description), ""),
        released.isoformat() if released else UNKNOWN_DATE,
    )


async def deadline_stream(
    events: AsyncGenerator[Event, None], deadline: float
) -> AsyncGenerator[Event, None]:
    async with aclosing(events):
        while True:
            try:
                remaining = max(0, deadline - asyncio.get_running_loop().time())
                item = await asyncio.wait_for(anext(events), timeout=remaining)
            except StopAsyncIteration:
                return
            yield item


def create_app(
    backend: Backend | None = None,
    settings: Settings | None = None,
    *,
    livepeer_settings: LivepeerSettings | None = None,
    engine_factory: EngineFactory | None = None,
    accounting_source: AccountingSource | None = None,
    native_backend: NativeBackend | None = None,
    realtime_backend: RealtimeBackend | None = None,
) -> FastAPI:
    """Borrow injected backends; own configured Builder Core through ASGI lifespan."""
    config = settings if settings is not None else load_settings()
    owns_engine = backend is None and config.backend == "livepeer"
    ledger = SQLiteLedger(config.accounting_db) if config.accounting_db else None
    # Request-path writes wait on the disk, so they run on one thread instead of the event loop.
    writer = LedgerWriter() if ledger else None
    native = native_backend
    realtime = realtime_backend or (
        FakeRealtimeBackend() if backend is None and not owns_engine else None
    )
    slots = SessionSlots(config.realtime_sessions_per_user, config.realtime_max_sessions)
    # One rule for every route. The engine's rule exists only while the engine runs.
    admission: Admission = (
        UnavailableAdmission()
        if config.auth == "engine"
        else RegistryAdmission(ledger)
        if ledger
        else SharedKeyAdmission(config.api_key)
        if config.api_key is not None
        else OpenAdmission()
    )
    engine_slot = EngineRoutes() if config.engine_routes_prefix is not None else None
    if (config.auth == "engine" or engine_slot) and not owns_engine:
        raise ValueError("Engine authentication and engine routes need the gateway's own engine")
    selected_backend = backend if backend is not None else FakeBackend()

    def compose(selected: Backend) -> GenerationService:
        return GenerationService(MeteredBackend(selected, ledger, writer) if ledger else selected)

    service = None if owns_engine else compose(selected_backend)
    # Models the gateway translates. Native supply is listed separately, per endpoint.
    catalog: Callable[[], tuple[str, ...]] = (
        selected_backend.validated_models
        if isinstance(selected_backend, LivepeerBackend)
        else lambda: ("fake-model",)
    )
    routes: tuple[ModelRoute, ...] = (
        selected_backend.routes if isinstance(selected_backend, LivepeerBackend) else ()
    )
    source: AccountingSource = accounting_source or (
        FakeAccounting() if backend is None and not owns_engine else UnavailableAccounting()
    )

    def service_ready() -> bool:
        return service is not None

    ready: Callable[[], bool] = service_ready
    logger = logging.getLogger("inference_gateway")

    @asynccontextmanager
    async def resources(app: FastAPI) -> AsyncIterator[None]:
        nonlocal service, ready, source, catalog, native, realtime, routes, admission
        if ledger:
            ledger.use_prices(config.catalog_prices)
            priced = {(p["model"], p["unit"]) for p in ledger.prices() if p["active"]}
            for route in config.catalog_routes:
                if (route.name, "minute" if route.mode == "realtime" else "token") not in priced:
                    raise CatalogError(
                        f"GATEWAY_CATALOG_FILE gives model {route.name!r} no price, and customers "
                        "are billed (GATEWAY_ACCOUNTING_DB)"
                    )
            ledger.recover()

        @asynccontextmanager
        async def accounting_worker() -> AsyncIterator[None]:
            worker = (
                asyncio.create_task(reconciliation_loop(ledger, config.backend, source, writer))
                if ledger
                else None
            )
            try:
                yield
            finally:
                if worker:
                    worker.cancel()
                    with suppress(asyncio.CancelledError):
                        await worker

        if owns_engine:
            options = livepeer_settings or load_livepeer_settings(config)
            async with livepeer_backend(
                options,
                engine_factory or build_engine,
                partial(writer.send, ledger.record_usage) if ledger and writer else None,
                partial(writer.send, ledger.bind_job) if ledger and writer else None,
            ) as running:
                live = running.backend
                service = compose(live)
                native = live.native_backend
                realtime = live.realtime_backend
                source = accounting_source or live.accounting
                ready = live.ready
                catalog = live.validated_models
                routes = live.routes
                if config.auth == "engine":
                    admission = engine_admission(running.engine)
                if engine_slot:
                    engine_slot.app = engine_routes(running.engine)
                try:
                    async with accounting_worker():
                        yield
                finally:
                    native = None
                    realtime = None
                    service = None
                    ready = service_ready
                    catalog = tuple
                    routes = ()
                    if config.auth == "engine":
                        admission = UnavailableAdmission()
                    if engine_slot:
                        engine_slot.app = None
        else:
            async with accounting_worker():
                yield

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        with ledger.server_lock() if ledger else nullcontext():
            try:
                async with resources(app):
                    yield
            finally:
                if writer:
                    # Apply every queued write before another server may own the database.
                    await asyncio.to_thread(writer.close)

    app = FastAPI(title="Agent-compatible endpoint gateway", version="0.3.0", lifespan=lifespan)

    if ledger:
        attach_reports(app, ledger)

    @app.get("/readyz")
    async def readiness() -> JSONResponse:
        ok = ready()
        return JSONResponse(
            {"status": "ready" if ok else "unavailable"}, status_code=200 if ok else 503
        )

    @app.get("/healthz")
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    async def generate(
        request: Request,
        protocol: Protocol,
        *,
        responses_api: bool = False,
        native_only: bool = False,
    ) -> Response:
        request_id = "req_" + uuid4().hex
        started = time.monotonic()
        headers = {"x-request-id": request_id, "request-id": request_id}
        credential = presented(request, "x-api-key" if protocol == "anthropic" else "bearer")
        try:
            caller = await admission.admit(credential)
        except NotAdmitted as refused:
            return not_admitted(protocol, refused, request_id)
        principal = caller.principal

        async def begin(model: str, recorded_protocol: str) -> None:
            assert ledger is not None and writer is not None and principal is not None
            try:
                await writer.write(
                    ledger.begin, request_id, principal, model, config.backend, recorded_protocol
                )
            except asyncio.CancelledError:
                # If the begin committed, close it rather than leave it running until restart.
                writer.send(ledger.outcome, request_id, "disconnected")
                raise

        try:
            data = await request.json()
            if (
                native is not None
                and isinstance(data, dict)
                and native.accepts(data.get("model", ""))
            ):
                raw = envelope(
                    await request.body(),
                    path=request.url.path,
                    request_id=request_id,
                    headers=request.headers.items(),
                    query=request.scope.get("query_string", b""),
                    alterations=config.alterations,
                    metered=ledger is not None,
                    payer=caller.payer,
                )
                if not native.supports(raw.model, raw.endpoint):
                    # Permanent until configuration changes, so unlike 503 it invites no retry.
                    return failure(protocol, UNAVAILABLE_ON_ENDPOINT, 400, request_id)
                if ledger and principal:
                    await begin(raw.model, "systemone" if native_only else protocol)
                return NativeHTTPResponse(
                    native,
                    raw,
                    ledger=ledger,
                    writer=writer,
                    started=started,
                    deadline_seconds=config.timeout_seconds,
                    failure=lambda message, status: failure(protocol, message, status, request_id),
                )
            if native_only:
                # Never fall through: a chat body posted here must not run as chat.
                return failure(protocol, UNAVAILABLE_ON_ENDPOINT, 400, request_id)
            if protocol == "anthropic" and request.headers.get("anthropic-version") != "2023-06-01":
                return failure(protocol, "Use anthropic-version: 2023-06-01", 400, request_id)
            include_usage = False
            if protocol == "openai" and isinstance(data, dict):
                if responses_api:
                    refuse_stored_state(data)
                if config.alterations.force_store_false and type(data.get("store")) is bool:
                    del data["store"]  # A translated request never asks a runner to store.
            if responses_api:
                response_body = response_api.ResponsesRequest.model_validate(data)
                command, streaming = response_api.command(response_body), response_body.stream
            elif protocol == "openai":
                body = OpenAIRequest.model_validate(data)
                command, streaming = openai_request(body), body.stream
                include_usage = (
                    body.stream_options is not None and body.stream_options.include_usage
                )
            else:
                anthropic_body = AnthropicRequest.model_validate(data)
                command, streaming = anthropic_request(anthropic_body), anthropic_body.stream
        except RefusedRequest as refused:
            return failure(protocol, str(refused), 400, request_id)
        except (ValueError, ValidationError, KeyError, TypeError, RecursionError):
            # Do not reflect potentially sensitive prompt/tool values in errors.
            return failure(
                protocol, "Invalid or unsupported request; see compatibility docs", 400, request_id
            )
        command = replace(command, request_id=request_id, payer=caller.payer)
        if service is None:
            return failure(protocol, "Generation backend unavailable", 503, request_id)
        if ledger and principal:
            try:
                await begin(command.model, protocol)
            except ValueError:
                return failure(protocol, "Model has no configured retail price", 400, request_id)
        identity = ResponseIdentity(
            ("resp_" if responses_api else "chatcmpl_" if protocol == "openai" else "msg_")
            + uuid4().hex,
            command.model,
            int(time.time()),
        )
        try:
            if not streaming:
                result = await while_connected(
                    request, asyncio.wait_for(service.complete(command), config.timeout_seconds)
                )
                logger.info(
                    json.dumps(
                        {
                            "event": "generation_finished",
                            "request_id": request_id,
                            "protocol": protocol,
                            "elapsed_s": time.monotonic() - started,
                        }
                    )
                )
                return JSONResponse(
                    response_api.response(result, identity)
                    if responses_api
                    else response(result, identity, protocol),
                    headers=headers,
                )
            deadline = asyncio.get_running_loop().time() + config.timeout_seconds
            events = deadline_stream(service.stream(command), deadline)
            # Fail before committing HTTP 200 if the backend cannot start.
            first = await while_connected(request, anext(events))
        except ClientDisconnected:
            return failure(protocol, "Client disconnected", 499, request_id)
        except BackendError as exc:
            return failure(
                protocol, exc.public_message, exc.status_code, request_id, exc.error_code
            )
        except TimeoutError:
            return failure(protocol, "Generation deadline exceeded", 504, request_id)
        except Exception:
            logger.error(json.dumps({"event": "backend_failed", "request_id": request_id}))
            return failure(protocol, "Backend generation failed", 502, request_id)

        async def replay() -> AsyncGenerator[Event, None]:
            async with aclosing(events):
                yield first
                async for event in events:
                    yield event

        async def render() -> AsyncGenerator[str, None]:
            wire = (
                response_api.stream(replay(), identity)
                if responses_api
                else openai_stream(replay(), identity, include_usage)
                if protocol == "openai"
                else anthropic_stream(replay(), identity)
            )
            outcome = "cancelled"
            wire_sequence = 0
            try:
                async with aclosing(wire):
                    async for frame in wire:
                        wire_sequence += 1
                        yield frame
                outcome = "finished"
            except Exception as exc:
                outcome = "failed"
                payload = error_payload(
                    protocol,
                    exc.public_message
                    if isinstance(exc, BackendError)
                    else "Backend stream failed",
                    "api_error",
                    exc.error_code if isinstance(exc, BackendError) else None,
                )
                yield sse(
                    {
                        "type": "error",
                        "sequence_number": wire_sequence,
                        "code": payload["error"].get("code", "api_error"),
                        "message": payload["error"]["message"],
                        "param": None,
                    }
                    if responses_api
                    else payload,
                    "error" if responses_api or protocol == "anthropic" else None,
                )
            finally:
                await events.aclose()
                logger.info(
                    json.dumps(
                        {
                            "event": "stream_" + outcome,
                            "request_id": request_id,
                            "protocol": protocol,
                            "elapsed_s": time.monotonic() - started,
                        }
                    )
                )

        return ManagedStreamingResponse(
            render(),
            events.aclose,
            headers={**headers, "Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
        )

    @app.get("/v1/models")
    async def models(request: Request) -> JSONResponse:
        request_id = "req_" + uuid4().hex
        family = caller_family(request.headers)
        protocol: Protocol = "anthropic" if family == "anthropic" else "openai"

        def refuse(message: str, status: int) -> JSONResponse:
            refused = failure(protocol, message, status, request_id)
            refused.headers["Vary"] = LIST_VARY
            return refused

        try:
            await admission.admit(
                presented(request, "either" if family == "anthropic" else "bearer")
            )
        except NotAdmitted as refused:
            denied = not_admitted(protocol, refused, request_id)
            denied.headers["Vary"] = LIST_VARY
            return denied
        if family == "anthropic" and UNSUPPORTED_LIST_QUERY & request.query_params.keys():
            return refuse("Model list pagination is not supported", 400)
        endpoints = FAMILY_ENDPOINTS[family]
        names: set[str] = set()
        if service is not None:
            if TRANSLATED_ENDPOINTS.issuperset(endpoints):
                names.update(catalog())
            if native:
                names.update(native.models_for(endpoints))
        sessions = set(realtime.models()) if realtime and family == "openai" else set()
        if ledger:
            active = [p for p in ledger.prices() if p["active"]]
            names &= {p["model"] for p in active if p["unit"] == "token"}
            sessions &= {p["model"] for p in active if p["unit"] == "minute"}
        names |= sessions
        return JSONResponse(
            render(
                family,
                (model_listing(name, routes) for name in sorted(names)),
                "livepeer" if config.backend == "livepeer" else "gateway",
            ),
            headers={"x-request-id": request_id, "Vary": LIST_VARY},
        )

    @app.post("/v1/responses", response_model=None)
    async def responses(request: Request) -> Response:
        return await generate(request, "openai", responses_api=True)

    @app.post("/v1/chat/completions", response_model=None)
    async def chat_completions(request: Request) -> Response:
        return await generate(request, "openai")

    @app.post("/v1/messages", response_model=None)
    async def messages(request: Request) -> Response:
        return await generate(request, "anthropic")

    @app.websocket("/v1/realtime")
    async def realtime_session(socket: WebSocket) -> None:
        request_id = "req_" + uuid4().hex

        def refuse(message: str, status: int, code: str | None = None) -> JSONResponse:
            return failure("openai", message, status, request_id, code)

        try:
            caller = await admission.admit(presented(socket))
        except NotAdmitted as refused:
            await socket.send_denial_response(not_admitted("openai", refused, request_id))
            return
        await serve_realtime(
            socket,
            realtime,
            slots,
            caller,
            request_id=request_id,
            ledger=ledger,
            writer=writer,
            ledger_backend=config.backend,
            failure=refuse,
        )

    @app.post("/v1/systemone", response_model=None)
    async def systemone(request: Request) -> Response:
        # System One clients send Bearer keys and parse this error envelope.
        return await generate(request, "openai", native_only=True)

    if engine_slot and config.engine_routes_prefix:
        app.mount(config.engine_routes_prefix, engine_slot)
        if config.engine_routes_fallback:
            # Declared last: only a path no gateway route answers reaches the engine's app.
            app.mount("", engine_slot)

    return app
