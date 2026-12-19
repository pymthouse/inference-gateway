"""Which engine actor a request runs as, and so whose allocation pays for it."""

from livepeer_builder import AccessDenied, ActorContext, EngineError, Job, NotProvisioned

from inference_gateway.backends.recovery import job_error
from inference_gateway.config import LivepeerSettings
from inference_gateway.core.backend import BackendError, NotPermitted, QuotaExhausted
from inference_gateway.core.payer import Payer


def payer_of(actor: ActorContext) -> Payer:
    """The payer an engine actor is. The actor is kept whole: its permissions, its kind and the
    attributes the engine copies onto every record of a job."""
    return Payer(id=f"{actor.tenant_id}/{actor.actor_id}", account=actor)


class EngineActors:
    """Builder Core pays each actor from its own allocation (its D82). `shared` runs every request
    as the one actor the gateway allots. `per_actor` runs each as the actor the engine made of the
    caller's credential, so the caller's allocation pays and the caller's permissions apply."""

    def __init__(self, settings: LivepeerSettings) -> None:
        self.shared = (
            ActorContext(
                actor_id=settings.actor_id,
                tenant_id=settings.tenant_id,
                permissions=frozenset({"discover", "jobs.run", "jobs.read", "costs.read"}),
            )
            if settings.allocation == "shared"
            else None
        )

    def paying(self, payer: Payer | None) -> ActorContext:
        if self.shared is not None:
            return self.shared
        if payer is None or not isinstance(payer.account, ActorContext):
            # Configuration pairs per_actor with engine authentication, which names a payer.
            raise BackendError("Request has no payer")
        return payer.account

    def refusal(self, error: EngineError) -> BackendError | None:
        """What the engine's refusal says about the caller who pays, or None when it's about the
        gateway: the shared actor's permissions and allocation are the operator's to fix."""
        if self.shared is not None:
            return None
        if isinstance(error, AccessDenied):
            return NotPermitted("Payer may not run jobs")
        if isinstance(error, NotProvisioned):
            return QuotaExhausted("Payer has no allocation")
        return None

    def job_error(self, job: Job) -> BackendError:
        """As `recovery.job_error`, but a payer without an allocation is told to fund it."""
        failure = job.failure
        if self.shared is None and failure is not None and failure.kind == "not_provisioned":
            return QuotaExhausted("Payer has no allocation")
        return job_error(job)
