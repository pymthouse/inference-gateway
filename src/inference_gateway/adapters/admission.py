"""The gateway's own ways to admit a caller, and reading a credential from a request."""

import hmac
from typing import Literal

from starlette.requests import HTTPConnection

from inference_gateway.adapters.ledger import SQLiteLedger
from inference_gateway.core.admission import Caller, NotAdmitted, Presented

INVALID_KEY = "Invalid API key"


# Where a client's protocol carries its key: OpenAI's as a Bearer token, Anthropic's in
# `x-api-key`. A route that serves both families reads that header first.
Carrier = Literal["bearer", "x-api-key", "either"]


def presented(connection: HTTPConnection, carrier: Carrier = "bearer") -> Presented:
    headers = {name.lower(): value for name, value in connection.headers.items()}
    bearer = headers.get("authorization", "").removeprefix("Bearer ")
    key = {
        "bearer": bearer,
        "x-api-key": headers.get("x-api-key", ""),
        "either": headers.get("x-api-key", bearer),
    }[carrier]
    return Presented(
        key=key,
        # A WebSocket's scope names no method; its handshake is a GET.
        method=connection.scope.get("method", "GET"),
        path=connection.url.path,
        headers=headers,
        client=connection.client.host if connection.client else None,
    )


class OpenAdmission:
    """No key is configured: anyone who can reach the gateway may call it."""

    async def admit(self, presented: Presented) -> Caller:
        return Caller()


class SharedKeyAdmission:
    """One key for every caller, who are then indistinguishable."""

    def __init__(self, key: str) -> None:
        self._key = key.encode()

    async def admit(self, presented: Presented) -> Caller:
        if not hmac.compare_digest(presented.key.encode(), self._key):
            raise NotAdmitted(INVALID_KEY, 401)
        return Caller()


class RegistryAdmission:
    """Keys the gateway issued, each a user of its ledger."""

    def __init__(self, ledger: SQLiteLedger) -> None:
        self._ledger = ledger

    async def admit(self, presented: Presented) -> Caller:
        principal = self._ledger.authenticate(presented.key)
        if principal is None:
            raise NotAdmitted(INVALID_KEY, 401)
        if not principal.permits("inference"):
            raise NotAdmitted("Insufficient inference permission", 403)
        return Caller(principal=principal)


class UnavailableAdmission:
    """Stands in while the backend that checks credentials isn't running."""

    async def admit(self, presented: Presented) -> Caller:
        raise NotAdmitted("Authentication is unavailable", 503)
