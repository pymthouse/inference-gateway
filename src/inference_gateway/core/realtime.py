"""A live session on a runner that speaks OpenAI's Realtime protocol, whatever carries it."""

from dataclasses import dataclass
from typing import Literal, Protocol

from inference_gateway.core.payer import Payer

# A client asks for `beta` with `OpenAI-Beta: realtime=v1`. The two name their events differently,
# and a runner speaks one of them for a whole session.
Dialect = Literal["current", "beta"]
Frame = str | bytes


@dataclass(frozen=True)
class RealtimeRequest:
    request_id: str
    model: str
    dialect: Dialect
    payer: Payer | None = None  # Who pays, when callers pay for themselves.


class RealtimeSession(Protocol):
    """Borrowed until `aclose`, which must always be called: an open session holds a paid runner."""

    @property
    def job_id(self) -> str: ...

    @property
    def close_code(self) -> int | None:
        """The runner's own close code, once `receive` has answered None."""
        ...

    @property
    def lost(self) -> bool:
        """Whether the session ended because its runner or its funding went away."""
        ...

    @property
    def max_seconds(self) -> int:
        """How long this session may last. Apps that serve one model may differ."""
        ...

    @property
    def allows_mcp(self) -> bool: ...

    async def receive(self) -> Frame | None:
        """The runner's next frame, or None once the session is over."""
        ...

    async def send(self, frame: Frame) -> None: ...
    async def aclose(self) -> None: ...


class RealtimeBackend(Protocol):
    def accepts(self, model: str) -> bool: ...

    def dialects(self, model: str) -> frozenset[Dialect]: ...

    def models(self) -> tuple[str, ...]:
        """Models with a free runner right now."""
        ...

    async def open(self, request: RealtimeRequest) -> RealtimeSession:
        """Reserve a runner and connect. Raises BackendError with nothing left open."""
        ...
