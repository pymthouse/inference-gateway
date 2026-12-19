"""Opaque HTTP transport boundary; independent of generation DTOs and frameworks."""

from collections.abc import AsyncGenerator
from dataclasses import dataclass
from typing import Literal, Protocol

from inference_gateway.core.models import Finished
from inference_gateway.core.payer import Payer

# What a streamed chat's answer holds: usage the client asked for, usage only the gateway asked for,
# or none. Every other answer carries usage in its own format.
StreamUsage = Literal["deliver", "hide", "absent"]


@dataclass(frozen=True)
class NativeRequest:
    request_id: str
    model: str
    endpoint: str
    path: str
    query: bytes
    headers: tuple[tuple[str, str], ...]
    body: bytes
    streaming: bool
    stream_usage: StreamUsage = "deliver"
    payer: Payer | None = None  # Who pays, when callers pay for themselves.


class NativeStream(Protocol):
    """Borrowed response. Owner must close even if no body bytes are consumed.

    Transport retains paid job correlation and disconnect/settlement semantics.
    EOF alone does not imply a valid provider terminal event or measured usage.
    """

    @property
    def status_code(self) -> int: ...
    @property
    def headers(self) -> tuple[tuple[str, str], ...]: ...
    @property
    def job_id(self) -> str: ...
    def __aiter__(self) -> AsyncGenerator[bytes, None]: ...
    async def complete(self) -> None: ...
    async def disconnected(self) -> None: ...
    async def aclose(self) -> None: ...


class NativeBackend(Protocol):
    def accepts(self, model: str) -> bool: ...
    def models(self) -> tuple[str, ...]: ...

    def supports(self, model: str, endpoint: str) -> bool:
        """Whether the model may be served on this endpoint, now or once capacity returns.

        False means its known runners don't offer the endpoint, so callers must not suggest a retry.
        """
        ...

    def models_for(self, endpoints: tuple[str, ...]) -> tuple[str, ...]:
        """Models with eligible supply right now for every one of these endpoints."""
        ...

    async def report_usage(self, request: NativeRequest, job_id: str, usage: Finished) -> None:
        """Record what the request's job measured, as whoever paid for it."""
        ...

    async def open(self, request: NativeRequest) -> NativeStream:
        """Admit before payment; forward original bytes without generation translation."""
        ...
