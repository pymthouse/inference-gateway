"""Application composition: configuration loading and ownership of the embedded engine."""

import json
import os
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass, replace
from typing import Literal, cast

import anyio
from livepeer_builder import (
    ActorContext,
    AllotRequest,
    AlreadyAllotted,
    BuilderEngine,
    ClearinghouseApi,
    EngineApi,
    EngineError,
    EngineParts,
    EngineSettings,
    EngineSupply,
    JobRequest,
    JobStreamApi,
    Money,
)
from livepeer_builder.http import create_app as engine_http_app
from starlette.types import ASGIApp

from inference_gateway.adapters.alterations import Alterations
from inference_gateway.backends.discovery import (
    FilteredDiscovery,
    ModelSelection,
    ProtocolSelection,
    ScopedSelection,
    origin,
)
from inference_gateway.backends.engine_admission import EngineAdmission
from inference_gateway.backends.livepeer import LivepeerBackend
from inference_gateway.backends.native_livepeer import LivepeerNativeBackend
from inference_gateway.backends.native_selection import NativeEligibility, NativeSelection
from inference_gateway.backends.realtime_livepeer import LivepeerRealtimeBackend
from inference_gateway.catalog import Catalog, load_catalog
from inference_gateway.config import (
    GRACE_SECONDS,
    LivepeerSettings,
    ModelRoute,
    RealtimeOptions,
    Settings,
)
from inference_gateway.core.admission import Admission
from inference_gateway.core.models import Finished

ALLOW_UNAUTHENTICATED = "GATEWAY_ALLOW_UNAUTHENTICATED"
UNAUTHENTICATED_REFUSED = (
    "GATEWAY_BACKEND=livepeer pays for every request, so it needs authentication: set "
    "GATEWAY_ACCOUNTING_DB for issued keys, GATEWAY_API_KEY for one shared key, or "
    "GATEWAY_AUTH=engine for the engine's own credentials. For local use only, "
    f"{ALLOW_UNAUTHENTICATED}=true starts without any"
)
PER_ACTOR_NEEDS_ENGINE_AUTH = (
    "GATEWAY_ALLOCATION_MODE=per_actor pays for each request from its caller's allocation, so the "
    "engine must say who the caller is: set GATEWAY_AUTH=engine"
)

EngineFactory = Callable[[LivepeerSettings], Awaitable[EngineApi]]
# The in-process tenant admin that divides the grant; never the actor that runs jobs.
ALLOTTER_ID = "gateway-allotter"
ALLOTMENT_REQUIRED = "Livepeer requires GATEWAY_ALLOTMENT_USD for the gateway actor's allocation"


def _flag(values: Mapping[str, str], name: str, *, default: bool) -> bool:
    given = values.get(name, "").strip().lower()
    if given not in {"", "true", "false"}:
        raise ValueError(f"{name} must be true or false")
    return given == "true" if given else default


def _count(values: Mapping[str, str], name: str, default: int) -> int:
    given = values.get(name, "").strip()
    if given and not (given.isascii() and given.isdigit() and int(given) > 0):
        raise ValueError(f"{name} must be a whole number above 0")
    return int(given) if given else default


def _choice(values: Mapping[str, str], name: str, choices: tuple[str, ...]) -> str:
    """One of the named values, the first when unset."""
    given = values.get(name, "").strip() or choices[0]
    if given not in choices:
        raise ValueError(f"{name} must be one of: {', '.join(choices)}")
    return given


def load_settings(env: Mapping[str, str] | None = None) -> Settings:
    values = os.environ if env is None else env
    backend = values.get("GATEWAY_BACKEND", "fake")
    allowed = _flag(values, ALLOW_UNAUTHENTICATED, default=False)
    auth = _choice(values, "GATEWAY_AUTH", ("gateway", "engine"))
    authenticated = (
        values.get("GATEWAY_ACCOUNTING_DB") or values.get("GATEWAY_API_KEY") or auth == "engine"
    )
    if backend == "livepeer" and not authenticated and not allowed:
        raise ValueError(UNAUTHENTICATED_REFUSED)
    path = values.get("GATEWAY_CATALOG_FILE", "").strip()
    if path and values.get("GATEWAY_MODEL_ROUTES", "").strip():
        raise ValueError("Set GATEWAY_CATALOG_FILE or GATEWAY_MODEL_ROUTES, not both")
    catalog = load_catalog(path) if path else Catalog((), ())
    return Settings(
        catalog_routes=catalog.routes,
        catalog_prices=catalog.prices,
        realtime_sessions_per_user=_count(values, "GATEWAY_REALTIME_SESSIONS_PER_USER", 1),
        realtime_max_sessions=_count(values, "GATEWAY_REALTIME_MAX_SESSIONS", 16),
        api_key=values.get("GATEWAY_API_KEY"),
        accounting_db=values.get("GATEWAY_ACCOUNTING_DB") or None,
        timeout_seconds=float(values.get("GATEWAY_TIMEOUT_SECONDS", "300")),
        backend=cast(Literal["fake", "livepeer"], backend),
        alterations=Alterations(
            add_stream_usage=_flag(values, "GATEWAY_ADD_STREAM_USAGE", default=True),
            force_store_false=_flag(values, "GATEWAY_FORCE_STORE_FALSE", default=True),
        ),
        auth=cast(Literal["gateway", "engine"], auth),
        engine_routes_prefix=values.get("GATEWAY_ENGINE_ROUTES_PREFIX", "").strip() or None,
        engine_routes_fallback=_flag(values, "GATEWAY_ENGINE_ROUTES_FALLBACK", default=False),
    )


def load_livepeer_settings(
    config: Settings, env: Mapping[str, str] | None = None
) -> LivepeerSettings:
    values = os.environ if env is None else env
    allocation = _choice(values, "GATEWAY_ALLOCATION_MODE", ("shared", "per_actor"))
    if allocation == "per_actor" and config.auth != "engine":
        raise ValueError(PER_ACTOR_NEEDS_ENGINE_AUTH)
    try:
        raw_routes = values.get("GATEWAY_MODEL_ROUTES")
        routes = config.catalog_routes or (
            tuple(ModelRoute.model_validate(r) for r in json.loads(raw_routes))
            if raw_routes
            else (
                ModelRoute(
                    name=values.get("GATEWAY_MODEL_NAME", "qwen3.8-27b"),
                    app=values.get("GATEWAY_CHAT_APP", "blueclaw/chat/qwen3.8-27b"),
                    upstream_model=values.get("GATEWAY_UPSTREAM_MODEL") or None,
                ),
            )
        )
        options: dict[str, object] = {
            "routes": routes,
            "allocation": allocation,
            "engine_routes": config.engine_routes_prefix is not None,
            "timeout_seconds": config.timeout_seconds,
            "realtime_max_sessions": config.realtime_max_sessions,
            "approved_orchestrators": tuple(
                x.strip()
                for x in values.get("GATEWAY_APPROVED_ORCHESTRATORS", "").split(",")
                if x.strip()
            ),
        }
        # Left empty in a copied .env until the grant exists: unset, and refused at engine start.
        for field in ["tenant_id", "allotment_usd"]:
            if given := values.get("GATEWAY_" + field.upper(), "").strip():
                options[field] = given
        for field in [
            "actor_id",
            "first_byte_timeout_seconds",
            "idle_timeout_seconds",
            "max_attempts",
            "max_event_bytes",
            "max_output_bytes",
        ]:
            if (raw := values.get("GATEWAY_" + field.upper())) is not None:
                options[field] = raw
        settings = LivepeerSettings.model_validate(options)
        for url in settings.approved_orchestrators:
            origin(url)
        return settings
    except (ValueError, TypeError):
        raise ValueError(
            "Invalid gateway Livepeer configuration; check model routes, limits and allotment "
            "(GATEWAY_ALLOTMENT_USD is for GATEWAY_ALLOCATION_MODE=shared only). "
            "disable_thinking, capabilities, upstream_api, reasoning_efforts and input_media need "
            'a route with "mode":"validated"'
        ) from None


async def allot_actor(engine: ClearinghouseApi, settings: LivepeerSettings) -> None:
    """Gives the gateway's one engine actor its allocation from the tenant's grant.

    Builder Core pays each actor from its own allocation and has no shared key (its D82), so the
    gateway runs every job as one actor and allots that actor once. The amount is part of the
    reference: a restart repeats the command, which the engine answers from its own record without
    reaching the payment provider, and a changed amount finds the actor already allotted. Neither
    moves money again. Errors name settings, never values.
    """
    if settings.allotment_usd is None:
        raise ValueError(ALLOTMENT_REQUIRED)
    admin = ActorContext(
        actor_id=ALLOTTER_ID,
        tenant_id=settings.tenant_id,
        credential_kind="tenant_admin",
        permissions=frozenset({"admin.allocations"}),
    )
    try:
        request = AllotRequest(
            tenant_id=settings.tenant_id,
            actor_id=settings.actor_id,
            amount=Money(amount=settings.allotment_usd, currency="USD"),
            label="inference-gateway",
            operation_ref=f"gateway-allot-{settings.actor_id}-{settings.allotment_usd}",
        )
        await engine.payments.allot(admin, request)
    except AlreadyAllotted:
        return
    except (EngineError, ValueError):
        # Engine and provider error text can quote identifiers; keep it out of the startup error.
        raise ValueError(
            "Livepeer could not allot the gateway actor's allocation; check that GATEWAY_TENANT_ID "
            "is the grant's id (with LPB_ROLE=work, the same as LPB_CLEARINGHOUSE_TENANT_ID), that "
            "the grant has GATEWAY_ALLOTMENT_USD unallocated, that the payment provider is "
            "reachable, and that the engine database is the one the gateway first started with "
            "(docs/OPERATIONS.md)"
        ) from None


async def build_engine(
    settings: LivepeerSettings,
    *,
    supply: EngineSupply | None = None,
    engine_settings: EngineSettings | None = None,
) -> BuilderEngine:
    """The embedded engine, with the gateway's discovery and selection rules.

    A host that embeds the gateway may give what it has already resolved. `supply` holds engine
    parts, such as the authenticators that check its callers' credentials (Builder Core's
    docs/design-docs/extending-the-engine.md). `engine_settings` replaces the engine's settings
    from the environment (`LPB_*`), and is held to the same requirements.
    """
    if any(route.mode == "native" for route in settings.routes):
        required_fields = {"raw_body", "content_type", "headers", "return_http_errors"}
        if not required_fields <= JobRequest.model_fields.keys() or not hasattr(
            JobStreamApi, "headers"
        ):
            raise ValueError(
                "Installed Builder Core lacks the native HTTP contract; "
                "restore this gateway's locked dependencies with uv sync --locked"
            )
    shared = settings.allocation == "shared"
    if shared and settings.allotment_usd is None:
        raise ValueError(ALLOTMENT_REQUIRED)
    try:
        engine_settings = engine_settings or EngineSettings.from_env()
        if (
            ":memory:" in engine_settings.database_url
            or "mode=memory" in engine_settings.database_url
        ):
            raise ValueError("Livepeer requires a durable engine database")
        # The gateway runs jobs and allots its one actor at startup, which the `both` and `work`
        # roles both allow; `clearinghouse` runs no jobs, so it is refused here too.
        required: tuple[object | None, ...]
        if engine_settings.role == "work":
            required = (
                engine_settings.signer_url,
                engine_settings.discovery_url,
                engine_settings.clearinghouse_url,
                engine_settings.clearinghouse_token,
                engine_settings.clearinghouse_tenant_id,
                engine_settings.secret_key,
            )
        elif engine_settings.role == "both":
            required = (
                engine_settings.signer_url,
                engine_settings.discovery_url,
                engine_settings.batteries_url,
                engine_settings.batteries_token,
                engine_settings.secret_key,
            )
        else:
            # The gateway runs jobs; a payment clearinghouse runs none.
            raise ValueError("Unsupported engine role")
        if not all(required):
            raise ValueError("Missing payment or discovery configuration")
    except ValueError:
        # Pydantic error strings can contain input values; never expose configuration secrets.
        raise ValueError(
            "Livepeer requires LPB_DISCOVERY_URL, valid LPB_* payment settings (signer, a secret "
            "key, and either Batteries with LPB_ROLE unset or both, or a clearinghouse with "
            "LPB_ROLE=work), and a durable engine database"
        ) from None

    realtime = [r.realtime or RealtimeOptions() for r in settings.routes if r.mode == "realtime"]
    if realtime:
        needed = max(options.max_session_seconds for options in realtime) + GRACE_SECONDS
        if engine_settings.session_max_duration_s < needed:
            raise ValueError(
                f"LPB_SESSION_MAX_DURATION_S must be at least {needed}: the longest "
                f"max_session_seconds of a realtime route, and {GRACE_SECONDS} more"
            )
        # With one shared actor every session is that actor's, and Core allows an actor two unless
        # told otherwise. Callers who pay for themselves keep the engine's own limit for an actor.
        most = settings.realtime_max_sessions
        limits = ("max_sessions", "max_sessions_per_actor") if shared else ("max_sessions",)
        engine_settings = engine_settings.model_copy(
            update={name: max(getattr(engine_settings, name), most) for name in limits}
        )

    apps = frozenset(route.app for route in settings.routes)

    def decorate(parts: EngineParts) -> EngineParts:
        return replace(
            parts,
            selection=ScopedSelection(
                apps,
                ProtocolSelection(
                    ModelSelection(parts.selection),
                    NativeSelection(
                        parts.selection, NativeEligibility(settings.approved_orchestrators)
                    ),
                    parts.selection,
                ),
                parts.selection,
            ),
            discovery_source=FilteredDiscovery(
                parts.discovery_source,
                apps,
                settings.approved_orchestrators,
                versions=settings.runner_versions,
                # The engine's own routes take any app their caller names.
                others="keep" if settings.engine_routes else "drop",
            ),
        )

    engine = await BuilderEngine.create(engine_settings, supply=supply, decorate=decorate)
    if shared:
        # Callers who pay for themselves are allotted by whoever provisions them, never here.
        try:
            await allot_actor(engine, settings)
        except BaseException:
            with anyio.CancelScope(shield=True):
                await engine.stop()
            raise
    return engine


def engine_admission(engine: EngineApi) -> Admission:
    """Admission by the engine's own authenticators, for GATEWAY_AUTH=engine."""
    return EngineAdmission(engine)


def engine_routes(engine: EngineApi) -> ASGIApp:
    """The engine's own HTTP app over the engine the gateway owns, for the routes' prefix.

    The gateway is the listener and starts and stops the engine, so this app does neither, and the
    engine's listener settings (`LPB_HTTP_*`) configure nothing.
    """
    return engine_http_app(engine, manage_lifecycle=False)


@dataclass(frozen=True)
class Live:
    """The running engine as the application uses it."""

    backend: LivepeerBackend
    engine: EngineApi


@asynccontextmanager
async def livepeer_backend(
    settings: LivepeerSettings,
    factory: EngineFactory,
    usage_recorder: Callable[[str, Finished], None] | None = None,
    job_recorder: Callable[[str, str], None] | None = None,
) -> AsyncIterator[Live]:
    engine = await factory(settings)
    try:
        backend = LivepeerBackend(
            engine,
            settings,
            usage_recorder,
            job_recorder,
            native_backend=LivepeerNativeBackend(engine, settings),
            realtime_backend=LivepeerRealtimeBackend(engine, settings),
        )
        await engine.start()
        yield Live(backend, engine)
    finally:
        with anyio.CancelScope(shield=True):
            await engine.stop()
