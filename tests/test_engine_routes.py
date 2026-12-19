"""The embedded engine's own routes beside the gateway's, and what keeps each to its apps."""

import httpx
import pytest
from livepeer_builder import (
    ActorContext,
    BuilderEngine,
    EngineSettings,
    EngineSupply,
    JobRequest,
)
from livepeer_builder.testing import ScriptedTransport, make_engine, runner
from runner_helpers import CHAT, runner_metadata
from test_livepeer_runtime import engine_env

from inference_gateway.adapters.engine_routes import EngineRoutes
from inference_gateway.app import create_app
from inference_gateway.backends.discovery import (
    FilteredDiscovery,
    ModelSelection,
    ProtocolSelection,
    ScopedSelection,
)
from inference_gateway.config import LivepeerSettings, ModelRoute, Settings
from inference_gateway.runtime import (
    PER_ACTOR_NEEDS_ENGINE_AUTH,
    build_engine,
    load_livepeer_settings,
    load_settings,
)

ROUTES = (ModelRoute(name="qwen", app="chat/qwen", mode="validated"),)
SERVED = Settings(
    backend="livepeer",
    api_key="gateway-key",
    engine_routes_prefix="/v2",
    engine_routes_fallback=True,
)


def gateway(engine, settings=SERVED):
    async def factory(_settings):
        return engine

    return create_app(
        settings=settings,
        livepeer_settings=LivepeerSettings(routes=ROUTES, engine_routes=True),
        engine_factory=factory,
    )


async def test_the_engines_routes_are_served_under_the_prefix_as_at_their_own_root():
    listed = [runner("chat/qwen", metadata=runner_metadata("qwen", CHAT))]
    async with make_engine(runners=listed, openai_models={"Qwen": "chat/qwen-tokens"}) as engine:
        app = gateway(engine)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://t"
        ) as c:
            # The slot is empty until the engine runs.
            assert (await c.get("/v2/livez")).status_code == 503
            async with app.router.lifespan_context(app):
                assert (await c.get("/v2/livez")).json() == {"status": "ok"}
                # The engine's health, in the engine's words; the gateway's own is at the root.
                assert "discovery_fresh" in (await c.get("/v2/readyz")).json()
                assert (await c.get("/readyz")).json().keys() == {"status"}

                # The engine authenticates its own routes, with its own problem format.
                anonymous = await c.get("/v2/v1/me")
                assert anonymous.status_code == 401
                assert anonymous.headers["content-type"].startswith("application/problem+json")
                # Its OpenAI routes answer errors in OpenAI's shape too, which the engine decides
                # from the path: it must see its own path, without the prefix.
                refused = await c.post("/v2/v1/chat/completions", json={"model": "Qwen"})
                assert refused.status_code == 401 and "error" in refused.json()
                # Its schema says where it is served.
                assert "/v2/openapi.json" in (await c.get("/v2/docs")).text

                # A path both define is the gateway's at the root: its key, its error format.
                own = await c.post("/v1/chat/completions", json={"model": "qwen"})
                assert own.status_code == 401
                assert own.json()["error"]["type"] == "authentication_error"
                # A path only the engine defines also answers at the root, for callers that
                # addressed the engine before the gateway stood in front of it.
                assert (await c.get("/livez")).json() == {"status": "ok"}
                assert (await c.get("/v1/me")).status_code == 401
            assert (await c.get("/v2/livez")).status_code == 503
            assert (await c.get("/livez")).status_code == 503


class Callers:
    """An authenticator a host supplies: one credential, for one actor."""

    async def authenticate(self, request):
        if request.header("authorization") != "Bearer caller-token":
            return None
        return ActorContext(
            actor_id="alice", permissions=frozenset({"discover", "jobs.run", "jobs.read"})
        )

    def challenge(self):
        return "Bearer"


async def test_any_engine_route_and_method_is_reached_under_the_prefix_and_at_the_root():
    """The slot forwards by path alone, so a route needs no entry here.

    The engine's job routes stand for the ones only a work engine has, such as the served tenants
    a control plane allots through.
    """
    token = {"authorization": "Bearer caller-token"}
    async with make_engine(supply=EngineSupply(authenticators=(Callers(),))) as engine:
        app = gateway(engine)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://t"
        ) as c:
            async with app.router.lifespan_context(app):
                for root in ("/v2", ""):
                    listed = await c.get(f"{root}/v1/jobs", headers=token)
                    assert listed.status_code == 200, (root, listed.text)
                    assert (await c.get(f"{root}/v1/jobs")).status_code == 401
                    # A body the engine refuses, in the engine's own problem format.
                    refused = await c.post(f"{root}/v1/jobs", headers=token, json={"app": 7})
                    assert refused.status_code == 422, (root, refused.text)
                    assert refused.headers["content-type"].startswith("application/problem+json")
                    missing = await c.get(
                        f"{root}/v1/jobs/00000000-0000-4000-8000-000000000000", headers=token
                    )
                    assert missing.status_code == 404 and "code" in missing.json()


async def test_without_the_fallback_only_the_prefix_reaches_the_engine():
    async with make_engine() as engine:
        app = gateway(engine, Settings(backend="livepeer", api_key="k", engine_routes_prefix="/v2"))
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://t"
        ) as c:
            async with app.router.lifespan_context(app):
                assert (await c.get("/v2/livez")).status_code == 200
                assert (await c.get("/livez")).status_code == 404


async def test_the_slot_shows_the_engine_app_its_own_paths():
    seen = []

    async def engine_app(scope, receive, send):
        seen.append(scope)

    slot = EngineRoutes()
    slot.app = engine_app
    mounted = {
        "type": "http",
        "path": "/v2/v1/jobs",
        "raw_path": b"/v2/v1/jobs",
        "root_path": "/v2",
        "app_root_path": "",
    }
    await slot(mounted, None, None)
    await slot({"type": "http", "path": "/v1/jobs", "raw_path": b"/v1/jobs", "root_path": ""}, 0, 0)
    assert [(s["path"], s["raw_path"], s["root_path"]) for s in seen] == [
        ("/v1/jobs", b"/v1/jobs", "/v2"),
        ("/v1/jobs", b"/v1/jobs", ""),
    ]
    # Left in, the engine's paging links would name the prefix twice or not at all.
    assert "app_root_path" not in seen[0] and mounted["path"] == "/v2/v1/jobs"


@pytest.mark.parametrize("prefix", ["v2", "/v2/", "/v1", "/v1/engine", "/readyz", "/a b", ""])
def test_a_prefix_is_whole_segments_that_no_served_path_begins_with(prefix):
    with pytest.raises(ValueError):
        Settings(backend="livepeer", api_key="k", engine_routes_prefix=prefix)


def test_engine_routes_need_the_livepeer_backend_and_a_prefix_for_the_fallback():
    with pytest.raises(ValueError):
        Settings(backend="fake", engine_routes_prefix="/v2")
    with pytest.raises(ValueError):
        Settings(backend="livepeer", api_key="k", engine_routes_fallback=True)


def test_settings_load_the_engine_modes():
    env = {
        "GATEWAY_BACKEND": "livepeer",
        "GATEWAY_AUTH": "engine",
        "GATEWAY_ALLOCATION_MODE": "per_actor",
        "GATEWAY_ENGINE_ROUTES_PREFIX": "/v2",
        "GATEWAY_ENGINE_ROUTES_FALLBACK": "true",
    }
    config = load_settings(env)
    assert (config.auth, config.engine_routes_prefix, config.engine_routes_fallback) == (
        "engine",
        "/v2",
        True,
    )
    live = load_livepeer_settings(config, env)
    assert live.allocation == "per_actor" and live.engine_routes
    # The defaults are the gateway as it was: its own keys, one shared actor, its routes only.
    plain = load_livepeer_settings(Settings(), {})
    assert (Settings().auth, plain.allocation, plain.engine_routes) == ("gateway", "shared", False)


def test_per_actor_allocation_needs_the_engine_to_name_the_caller():
    env = {"GATEWAY_ALLOCATION_MODE": "per_actor", "GATEWAY_API_KEY": "shared"}
    with pytest.raises(ValueError) as refused:
        load_livepeer_settings(load_settings(env), env)
    assert str(refused.value) == PER_ACTOR_NEEDS_ENGINE_AUTH
    with pytest.raises(ValueError, match="GATEWAY_AUTH"):
        load_settings({"GATEWAY_AUTH": "jwt"})
    with pytest.raises(ValueError, match="GATEWAY_ALLOCATION_MODE"):
        load_livepeer_settings(Settings(), {"GATEWAY_ALLOCATION_MODE": "per_user"})
    # The shared actor's allotment has no meaning when callers pay for themselves.
    env = {
        "GATEWAY_BACKEND": "livepeer",
        "GATEWAY_AUTH": "engine",
        "GATEWAY_ALLOCATION_MODE": "per_actor",
        "GATEWAY_ALLOTMENT_USD": "5",
    }
    with pytest.raises(ValueError, match="GATEWAY_ALLOTMENT_USD"):
        load_livepeer_settings(load_settings(env), env)


async def test_a_per_actor_engine_is_built_with_the_hosts_parts_and_allots_nobody(
    monkeypatch, tmp_path
):
    engine_env(monkeypatch, tmp_path)
    supplied = EngineSupply(transport=ScriptedTransport())
    given = {}
    async with make_engine() as engine:

        async def create(settings, **kwargs):
            given.update(kwargs)
            return engine

        monkeypatch.setattr(BuilderEngine, "create", create)
        settings = LivepeerSettings(allocation="per_actor", routes=ROUTES)
        assert await build_engine(settings, supply=supplied) is engine
        assert given["supply"] is supplied
        admin = ActorContext(actor_id="operator", credential_kind="clearinghouse_admin")
        assert list(await engine.payments.list_actors(admin, tenant_id="default")) == []


async def test_a_host_may_give_the_engine_settings_it_resolved(monkeypatch, tmp_path):
    engine_env(monkeypatch, tmp_path, LPB_DATABASE_URL=None, LPB_OPENAI_MODELS=None)
    resolved = EngineSettings.from_env().model_copy(
        update={
            "database_url": f"sqlite+aiosqlite:///{tmp_path}/resolved.db",
            "openai_models": {"Qwen": "chat/qwen-tokens"},
        }
    )
    given = []
    async with make_engine() as engine:

        async def create(settings, **kwargs):
            given.append(settings)
            return engine

        monkeypatch.setattr(BuilderEngine, "create", create)
        settings = LivepeerSettings(allocation="per_actor", routes=ROUTES)
        await build_engine(settings, engine_settings=resolved)
    assert given == [resolved]
    # Given settings meet the same requirements as the environment's.
    with pytest.raises(ValueError, match="LPB_"):
        await build_engine(
            settings, engine_settings=resolved.model_copy(update={"role": "clearinghouse"})
        )


class Source:
    def __init__(self, *runners):
        self.runners = runners

    async def fetch(self):
        return self.runners


async def test_discovery_keeps_other_apps_only_for_the_engines_own_routes():
    meta = runner_metadata("qwen", CHAT)
    ours = runner("chat/qwen", orchestrator_url="https://stock.example", metadata=meta)
    unapproved = runner("chat/qwen", orchestrator_url="https://other.example", metadata=meta)
    theirs = runner("chat/qwen-tokens", orchestrator_url="https://other.example", metadata=meta)
    source = Source(ours, unapproved, theirs)
    apps, approved = frozenset({"chat/qwen"}), ("https://stock.example",)
    assert await FilteredDiscovery(source, apps, approved).fetch() == (ours,)
    # Kept as they are: the allowlist is the gateway's rule for the gateway's apps.
    kept = await FilteredDiscovery(source, apps, approved, others="keep").fetch()
    assert kept == (ours, theirs)


async def test_an_app_can_pin_the_version_its_runners_advertise():
    meta = runner_metadata("qwen", CHAT)
    stock = runner("chat/qwen", metadata=meta).model_copy(update={"version": "v1"})
    fork = runner("chat/qwen", metadata=meta).model_copy(update={"version": "v2"})
    unversioned = runner("chat/qwen", metadata=meta)
    source = Source(stock, fork, unversioned)
    pinned = LivepeerSettings(
        routes=(ModelRoute(name="qwen", app="chat/qwen", runner_version="v1"),)
    )
    assert pinned.runner_versions == {"chat/qwen": "v1"}
    found = await FilteredDiscovery(
        source, frozenset({"chat/qwen"}), (), versions=pinned.runner_versions
    ).fetch()
    assert found == (stock,)
    assert len(await FilteredDiscovery(source, frozenset({"chat/qwen"}), ()).fetch()) == 3
    with pytest.raises(ValueError, match="one runner version"):
        LivepeerSettings(
            routes=(
                ModelRoute(name="a", app="chat/qwen", runner_version="v1"),
                ModelRoute(name="b", app="chat/qwen"),
            )
        )


def test_selection_applies_the_gateways_rules_to_the_gateways_apps_only():
    class Engine:
        def order(self, candidates, request):
            return list(candidates)

    meta = runner_metadata("qwen", CHAT)
    ours = runner("chat/qwen", metadata=meta)
    wrong_model = runner("chat/qwen", metadata=runner_metadata("other", CHAT))
    theirs = runner("chat/qwen-tokens", metadata="anything")
    policy = ScopedSelection(
        frozenset({"chat/qwen"}),
        ProtocolSelection(ModelSelection(Engine()), Engine(), Engine()),
        Engine(),
    )
    job = JobRequest(app="chat/qwen", path="/v1/chat/completions", model="qwen", payload={})
    assert policy.order([ours, wrong_model], job) == [ours]
    # The engine's own routes name no model the gateway knows; its own selection stands.
    other = JobRequest(app="chat/qwen-tokens", path="/v1/chat/completions", payload={})
    assert policy.order([theirs], other) == [theirs]
