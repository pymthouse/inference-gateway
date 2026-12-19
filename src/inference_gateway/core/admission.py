"""Deciding who may run inference: one port, asked by every route."""

from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Protocol

from inference_gateway.core.accounting import Principal
from inference_gateway.core.payer import Payer


@dataclass(frozen=True)
class Presented:
    """What a caller sent to say who they are. `key` is the credential, without its scheme."""

    key: str = field(repr=False)
    method: str
    path: str
    # Lower-cased names. A scheme that reads more than the key finds it here.
    headers: Mapping[str, str] = field(default_factory=dict, repr=False)
    client: str | None = None


@dataclass(frozen=True)
class Caller:
    """An admitted caller: the registry's user when the gateway issued the key, and the payer when
    callers pay for themselves. An open gateway knows neither."""

    principal: Principal | None = None
    payer: Payer | None = None

    @property
    def user_id(self) -> str | None:
        if self.principal is not None:
            return self.principal.user_id
        return self.payer.id if self.payer is not None else None


class NotAdmitted(Exception):
    """The caller may not run inference. `message` is safe to show them.

    401 asks for a credential, with `challenge` as its `WWW-Authenticate` when the scheme has one.
    403 is a valid credential without the permission. 503 is a credential that could not be
    checked, which says nothing about it: the caller may try again.
    """

    def __init__(self, message: str, status: int, challenge: str | None = None) -> None:
        super().__init__(message)
        self.message, self.status, self.challenge = message, status, challenge


class Admission(Protocol):
    async def admit(self, presented: Presented) -> Caller:
        """The caller, who may run inference. Raises NotAdmitted, and nothing else."""
        ...
