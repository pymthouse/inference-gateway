"""Opaque native requests through Builder Core's paid streaming API."""

from collections.abc import AsyncGenerator
from uuid import UUID

from livepeer_builder import (
    ActorApi,
    EngineError,
    JobFailed,
    JobRequest,
    JobStreamApi,
    OperationConflict,
    OperationExists,
)

from inference_gateway.adapters.runner_metadata import PROFILES
from inference_gateway.backends.actors import EngineActors
from inference_gateway.backends.discovery import NATIVE
from inference_gateway.backends.job_usage import quantities
from inference_gateway.backends.native_selection import NativeEligibility
from inference_gateway.config import LivepeerSettings, ModelRoute
from inference_gateway.core.backend import (
    BackendConflict,
    BackendError,
    BackendUnavailable,
)
from inference_gateway.core.models import Finished
from inference_gateway.core.native import NativeRequest


class LivepeerNativeBackend:
    def __init__(self, engine: ActorApi, settings: LivepeerSettings) -> None:
        self.engine = engine
        self.settings = settings
        self.routes = tuple(r for r in settings.routes if r.mode == "native")
        self.eligibility = NativeEligibility(settings.approved_orchestrators)
        self.actors = EngineActors(settings)

    def accepts(self, model: str) -> bool:
        return any(r.name == model for r in self.routes)

    def eligible(self, route: ModelRoute, endpoint: str) -> bool:
        """Whether a runner with free capacity serves the route on this endpoint now."""
        health = self.engine.health()
        if not health.ready or not health.discovery_fresh:
            return False
        return any(
            self.eligibility.admits(runner, route.app, route.name, endpoint)
            for runner in self.engine.discovery.candidates(route.app)
        )

    def supports(self, model: str, endpoint: str) -> bool:
        """False only when runners for the model are known and none declares the endpoint, busy ones
        included. With none known the shortage may pass, so the request goes on to its 503."""
        declared = [
            endpoints
            for route in self.routes
            if route.name == model
            for runner in self.engine.discovery.candidates(route.app)
            if (endpoints := self.eligibility.endpoints(runner, route.app, model))
        ]
        return not declared or any(endpoint in endpoints for endpoints in declared)

    def models_for(self, endpoints: tuple[str, ...]) -> tuple[str, ...]:
        def serves(name: str, endpoint: str) -> bool:
            return any(self.eligible(r, endpoint) for r in self.routes if r.name == name)

        names = {r.name for r in self.routes}
        return tuple(sorted(n for n in names if all(serves(n, e) for e in endpoints)))

    def models(self) -> tuple[str, ...]:
        return tuple(
            sorted({r.name for r in self.routes if any(self.eligible(r, e) for e in PROFILES)})
        )

    async def report_usage(self, request: NativeRequest, job_id: str, usage: Finished) -> None:
        await self.engine.jobs.report_usage(
            self.actors.paying(request.payer), UUID(job_id), quantities(usage)
        )

    async def open(self, request: NativeRequest) -> "LivepeerNativeStream":
        route = next(
            (
                r
                for r in self.routes
                if r.name == request.model and self.eligible(r, request.endpoint)
            ),
            None,
        )
        streaming = self.engine.jobs.streaming
        if route is None or streaming is None:
            raise BackendUnavailable("No admitted native model/endpoint")
        headers = dict(request.headers)
        content_type = headers.pop("content-type", "application/json")
        job = JobRequest(
            app=route.app,
            path=request.path,
            model=request.model,
            capability=NATIVE,
            raw_body=request.body,
            content_type=content_type,
            headers=tuple(headers.items()),
            return_http_errors=True,
            operation_ref=request.request_id,
            max_attempts=self.settings.max_attempts,
            timeout_s=self.settings.timeout_seconds,
            first_byte_timeout_s=min(
                self.settings.first_byte_timeout_seconds, self.settings.timeout_seconds
            ),
            idle_timeout_s=self.settings.idle_timeout_seconds,
        )
        actor = self.actors.paying(request.payer)
        try:
            stream = await streaming.stream(actor, job)
        except (OperationConflict, OperationExists):
            raise BackendConflict("Generation operation already dispatched") from None
        except JobFailed as exc:
            raise self.actors.job_error(exc.job) from None
        except EngineError as exc:
            # Raised before any job exists, so nothing ran and nothing was paid.
            raise (
                self.actors.refusal(exc) or BackendUnavailable("Native job could not start")
            ) from None
        return LivepeerNativeStream(stream)


class LivepeerNativeStream:
    def __init__(self, stream: JobStreamApi) -> None:
        self.stream = stream

    @property
    def status_code(self) -> int:
        return self.stream.status_code

    @property
    def headers(self) -> tuple[tuple[str, str], ...]:
        headers = self.stream.headers
        return (
            headers
            if any(k.lower() == "content-type" for k, _ in headers)
            else (*headers, ("content-type", self.stream.content_type))
        )

    @property
    def job_id(self) -> str:
        return str(self.stream.job.id)

    def __aiter__(self) -> AsyncGenerator[bytes, None]:
        return self.chunks()

    async def chunks(self) -> AsyncGenerator[bytes, None]:
        iterator = self.stream.__aiter__()
        try:
            async for chunk in iterator:
                yield chunk
        except EngineError:
            raise BackendError("Native backend stream failed") from None
        finally:
            await iterator.aclose()

    async def complete(self) -> None:
        await self.stream.complete()

    async def disconnected(self) -> None:
        await self.stream.disconnected()

    async def aclose(self) -> None:
        await self.stream.aclose()
