"""Admission by the embedded engine's authenticators: the same credentials its own routes take."""

from livepeer_builder import (
    AuthRequest,
    EngineError,
    NotAuthenticated,
    ProviderUnavailable,
    WorkApi,
)

from inference_gateway.backends.actors import payer_of
from inference_gateway.core.admission import Caller, NotAdmitted, Presented


class EngineAdmission:
    """Admits whoever the engine authenticates, as the actor the engine makes of them.

    What that actor may do is the engine's policy to decide, when it runs a job. Nothing here
    reads a token: a credential is valid only when the engine's verifier says so.
    """

    def __init__(self, engine: WorkApi) -> None:
        self._authenticator = engine.authenticator

    async def admit(self, presented: Presented) -> Caller:
        headers = dict(presented.headers)
        if presented.key:
            # The engine reads a Bearer credential, wherever the client's protocol carried it.
            headers["authorization"] = "Bearer " + presented.key
        request = AuthRequest(
            method=presented.method,
            path=presented.path,
            headers=headers,
            client_address=presented.client,
        )
        try:
            actor = await self._authenticator.authenticate(request)
        except NotAuthenticated:
            raise self._unauthenticated() from None
        except ProviderUnavailable:
            # The verifier's keys couldn't be read. The credential may be good: not a 401.
            raise NotAdmitted("Authentication is unavailable", 503) from None
        except EngineError:
            raise NotAdmitted("Authentication failed", 503) from None
        if actor is None:
            raise self._unauthenticated()
        return Caller(payer=payer_of(actor))

    def _unauthenticated(self) -> NotAdmitted:
        return NotAdmitted("Invalid or missing credential", 401, self._authenticator.challenge())
