"""Configuration values. Only the application composition root loads the environment."""

import math
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import date
from decimal import Decimal
from typing import Annotated, Literal

from pydantic import AfterValidator, BaseModel, ConfigDict, Field, model_validator

from inference_gateway.adapters.alterations import DEFAULTS, Alterations
from inference_gateway.core.accounting import Price
from inference_gateway.core.realtime import Dialect


@dataclass(frozen=True)
class Settings:
    api_key: str | None = field(default=None, repr=False)
    timeout_seconds: float = 300
    backend: Literal["fake", "livepeer"] = "fake"
    accounting_db: str | None = None
    alterations: Alterations = DEFAULTS
    # Realtime sessions open at once: for one user of the registry, and for the whole gateway.
    realtime_sessions_per_user: int = 1
    realtime_max_sessions: int = 16
    # What GATEWAY_CATALOG_FILE says, when it is set.
    catalog_routes: tuple["ModelRoute", ...] = ()
    catalog_prices: tuple[Price, ...] = ()
    # Who checks a caller's credential: the gateway's own keys, or the embedded engine's
    # authenticators, whose actor then pays for the request when callers pay for themselves.
    auth: Literal["gateway", "engine"] = "gateway"
    # Where the embedded engine's own HTTP routes are served, beside the gateway's.
    engine_routes_prefix: str | None = None
    # Also answer, at the root, the engine's paths that the gateway doesn't define.
    engine_routes_fallback: bool = False

    def __post_init__(self) -> None:
        if not math.isfinite(self.timeout_seconds) or self.timeout_seconds <= 0:
            raise ValueError("timeout_seconds must be positive and finite")
        if self.accounting_db and self.api_key:
            raise ValueError("Registry mode cannot also use a legacy shared key")
        if self.api_key == "":
            raise ValueError("api_key cannot be empty")
        if min(self.realtime_sessions_per_user, self.realtime_max_sessions) < 1:
            raise ValueError("Realtime session limits must be at least 1")
        if self.backend not in {"fake", "livepeer"}:
            raise ValueError("backend must be fake or livepeer")
        if self.auth not in {"gateway", "engine"}:
            raise ValueError("auth must be gateway or engine")
        if self.auth == "engine" and (self.backend != "livepeer" or self.accounting_db):
            # The registry bills the users it issued keys to; the engine's actors aren't among them.
            raise ValueError("Engine authentication needs the livepeer backend and no registry")
        if self.auth == "engine" and self.api_key:
            raise ValueError("Engine authentication cannot also use a shared key")
        prefix = self.engine_routes_prefix
        if prefix is not None and (
            self.backend != "livepeer" or not ENGINE_PREFIX.fullmatch(prefix)
        ):
            raise ValueError("Engine routes need the livepeer backend and a prefix such as /v2")
        if self.engine_routes_fallback and prefix is None:
            raise ValueError("The engine routes fallback needs an engine routes prefix")


# A mount point: whole path segments, with nothing to escape. It can't begin like a path the
# gateway or the engine serves, or a path under it would be read as the path itself.
ENGINE_PREFIX = re.compile(
    r"(?!/(v1|livez|readyz|healthz|docs|redoc|openapi\.json|mcp)(/|$))(/[A-Za-z0-9_.~-]+)+"
)

# Route settings that shape a translated request.
TRANSLATION_ONLY = frozenset(
    {"upstream_api", "disable_thinking", "capabilities", "reasoning_efforts", "input_media"}
)


def _runner_path(value: str) -> str:
    if not value.startswith("/") or "?" in value or "#" in value:
        raise ValueError("a runner's path starts with / and carries no query")
    return value


RunnerPath = Annotated[str, AfterValidator(_runner_path)]


class RealtimeConnect(BaseModel):
    """How a runner's socket is opened. Configured, because discovery doesn't say it reliably."""

    model_config = ConfigDict(extra="forbid", frozen=True)
    # `direct` opens the socket. `client_secret` first asks for a secret that works once; where it
    # asks is also what sets a call's dialect.
    style: Literal["direct", "client_secret"] = "direct"
    path: RunnerPath = "/v1/realtime"
    dialects: tuple[Dialect, ...] = ("current",)
    secret_paths: Mapping[Dialect, RunnerPath] = Field(default_factory=dict)

    @model_validator(mode="after")
    def coherent(self) -> "RealtimeConnect":
        if self.style == "client_secret":
            if not self.secret_paths or "dialects" in self.model_fields_set:
                raise ValueError("client_secret needs secret_paths, which name the dialects")
        elif self.secret_paths or not self.dialects:
            raise ValueError("direct takes dialects, at least one, and no secret_paths")
        return self

    @property
    def serves(self) -> frozenset[Dialect]:
        return frozenset(self.secret_paths if self.style == "client_secret" else self.dialects)


# Builder Core's own limit on a session sits this far behind the gateway's, for a gateway that lost
# track of one. Core allows a day unless told otherwise.
GRACE_SECONDS = 30


class RealtimeOptions(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    connect: RealtimeConnect = RealtimeConnect()
    max_session_seconds: int = Field(default=3600, gt=0, le=86400 - GRACE_SECONDS)
    keepalive_path: RunnerPath | None = None
    # An MCP tool gives the runner an address and often the customer's credential for it.
    allow_mcp: bool = False


class ModelRoute(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    name: str = Field(min_length=1)
    app: str = Field(min_length=1)
    upstream_model: str | None = Field(default=None, min_length=1)
    # `native` forwards the client's message; `validated` translates it for a chat-only runner;
    # `realtime` holds a live session.
    mode: Literal["validated", "native", "realtime"] = "native"
    realtime: RealtimeOptions | None = None
    upstream_api: Literal["chat_completions", "responses"] = "chat_completions"
    # The initial Qwen runner supports this vLLM extension. Other routes can omit it.
    disable_thinking: bool = True
    capabilities: frozenset[
        Literal[
            "structured_output",
            "reasoning",
            "stop",
            "parallel_tools",
            "sampling",
            "reasoning_budget",
            "media_input",
        ]
    ] = frozenset()

    reasoning_efforts: frozenset[Literal["minimal", "low", "medium", "high", "xhigh", "max"]] = (
        frozenset()
    )
    input_media: frozenset[Literal["image", "audio"]] = frozenset()
    # Shown in model lists. Runners self-report metadata, so these stay operator-owned.
    display_name: str | None = Field(default=None, min_length=1)
    description: str | None = Field(default=None, min_length=1)
    release_date: date | None = None
    # Serve the model only from runners of the app that advertise this version.
    runner_version: str | None = Field(default=None, min_length=1)

    @model_validator(mode="after")
    def coherent_capabilities(self) -> "ModelRoute":
        if self.realtime is not None and self.mode != "realtime":
            raise ValueError("realtime settings need a route with mode realtime")
        if self.mode != "validated" and (given := TRANSLATION_ONLY & self.model_fields_set):
            # They would do nothing: the runner reads the client's own message.
            raise ValueError(f"{', '.join(sorted(given))} need a route with mode validated")
        if self.upstream_model is not None and self.upstream_model != self.name:
            raise ValueError("Model name must match metadata and upstream identity")
        if (self.reasoning_efforts or "reasoning_budget" in self.capabilities) and (
            "reasoning" not in self.capabilities
        ):
            raise ValueError("Reasoning controls require the reasoning capability")
        if bool(self.input_media) != ("media_input" in self.capabilities):
            raise ValueError("Media input requires explicit supported media kinds")
        return self


class LivepeerSettings(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, allow_inf_nan=False)
    # Who pays: one engine actor the gateway allots (`shared`), or each admitted caller from their
    # own allocation, which whoever provisions callers allots (`per_actor`).
    allocation: Literal["shared", "per_actor"] = "shared"
    # The engine tenant the gateway's actor belongs to: the id of the grant that pays for it.
    tenant_id: str = Field(default="default", min_length=1)
    # The one engine actor every job runs as; gateway users are attributed in the gateway's ledger.
    actor_id: str = Field(default="shared-application", min_length=1)
    # What the live composition root allots to that actor from the grant when it has no allocation.
    allotment_usd: Decimal | None = Field(default=None, ge=0, max_digits=18, decimal_places=6)
    # The engine's own routes are served too, so apps outside the routes stay discoverable.
    engine_routes: bool = False
    routes: tuple[ModelRoute, ...] = (
        ModelRoute(name="qwen3.8-27b", app="blueclaw/chat/qwen3.8-27b"),
    )
    approved_orchestrators: tuple[str, ...] = ()
    timeout_seconds: float = Field(default=300, gt=0, le=3600)
    first_byte_timeout_seconds: float = Field(default=60, gt=0, le=3600)
    idle_timeout_seconds: float = Field(default=60, gt=0, le=3600)
    max_attempts: int = Field(default=3, ge=1, le=10)
    max_event_bytes: int = Field(default=1048576, gt=0)
    max_output_bytes: int = Field(default=8388608, gt=0)
    realtime_max_sessions: int = Field(default=16, ge=1)

    @model_validator(mode="after")
    def unique_routes(self) -> "LivepeerSettings":
        for name in {r.name for r in self.routes}:
            if len({r.mode for r in self.routes if r.name == name}) != 1:
                raise ValueError("A model must have one route mode")
        if not self.routes or len({(r.name, r.app) for r in self.routes}) != len(self.routes):
            raise ValueError("Configure at least one route with unique model/app pairs")
        for app in {r.app for r in self.routes}:
            if len({r.runner_version for r in self.routes if r.app == app}) != 1:
                raise ValueError("An app's routes must name one runner version")
        if self.allocation == "per_actor" and self.allotment_usd is not None:
            raise ValueError("An allotment is for the shared actor; per_actor has none")
        return self

    @property
    def runner_versions(self) -> dict[str, str]:
        """The version each app's runners must advertise, for the apps that pin one."""
        return {r.app: r.runner_version for r in self.routes if r.runner_version is not None}
