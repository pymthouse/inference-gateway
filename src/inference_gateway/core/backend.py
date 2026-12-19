from collections.abc import AsyncGenerator
from typing import Protocol

from inference_gateway.core.models import Event, Finished, Generate


class BackendError(Exception):
    """A backend failure whose details must not leak to clients.

    `usage` is what the backend reported for output that was then refused: it is still billed.
    """

    error_code: str | None = None
    status_code = 502
    public_message = "Backend generation failed"

    def __init__(self, message: str = "", *, usage: Finished | None = None) -> None:
        super().__init__(message)
        self.usage = usage


class UnsupportedFeature(BackendError):
    status_code = 400
    error_code = "unsupported_feature"
    public_message = "Unsupported feature for selected backend"


class UnsupportedResponse(BackendError):
    error_code = "unsupported_response"
    public_message = "Unsupported Response"


class UnknownModel(BackendError):
    status_code = 400
    public_message = "Unknown configured model"


class RequestRejected(BackendError):
    """The backend refused the request itself; sending the same request again cannot succeed."""

    status_code = 400
    public_message = "Backend rejected the request"


class BackendUnavailable(BackendError):
    status_code = 503
    public_message = "Generation backend unavailable"


class QuotaExhausted(BackendError):
    """The allowance that pays for generation is spent; no retry succeeds until it is funded."""

    status_code = 429
    error_code = "insufficient_quota"
    public_message = "Generation allowance exhausted"


class NotPermitted(BackendError):
    """The caller who pays for generation is not allowed to run it."""

    status_code = 403
    public_message = "Not permitted to run inference"


class BackendConflict(BackendError):
    status_code = 409
    public_message = "Generation operation already dispatched"


class BackendDeadline(BackendError):
    status_code = 504
    public_message = "Generation deadline exceeded"


class Backend(Protocol):
    def stream(self, request: Generate) -> AsyncGenerator[Event, None]:
        """Yield ordered blocks then exactly one Finished; release resources on close.

        Block starts are indexed consecutively from zero; client tool blocks may overlap.
        Tool starts contain an empty
        arguments string; deltas form a JSON object. Never yield after Finished.
        The application borrows this backend; its creator owns its lifetime.
        """
        ...
