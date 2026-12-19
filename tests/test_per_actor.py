"""Callers who pay for themselves: the engine admits them, and their own actor runs the job."""

import json
from uuid import UUID

import httpx
import pytest
from livepeer_builder import (
    ActorContext,
    IdentityUnavailable,
    NotAuthenticated,
    NotProvisioned,
)
from livepeer_builder.testing import Fails, FakeEngine, Raises, Reply, runner
from runner_helpers import CHAT, runner_metadata

from inference_gateway.adapters.native_request import envelope
from inference_gateway.app import create_app
from inference_gateway.backends.actors import EngineActors, payer_of
from inference_gateway.backends.engine_admission import EngineAdmission
from inference_gateway.backends.livepeer import LivepeerBackend
from inference_gateway.backends.native_livepeer import LivepeerNativeBackend
from inference_gateway.backends.realtime_livepeer import LivepeerRealtimeBackend
from inference_gateway.config import LivepeerSettings, ModelRoute, Settings
from inference_gateway.core.admission import NotAdmitted, Presented
from inference_gateway.core.backend import BackendError, NotPermitted, QuotaExhausted
from inference_gateway.core.models import Finished, Generate, Message, Text
from inference_gateway.core.realtime import RealtimeRequest
from inference_gateway.core.service import GenerationService

APP = "chat"
PATH = "/v1/chat/completions"
CHALLENGE = 'Bearer realm="issuer"'
PER_ACTOR = LivepeerSettings(
    allocation="per_actor", routes=(ModelRoute(name="qwen", app=APP, mode="validated"),)
)
ENGINE_AUTH = Settings(backend="livepeer", auth="engine")


def actor(name, permissions=("discover", "jobs.run", "jobs.read")):
    """An actor as the engine's verifier makes one of a PymtHouse router token."""
    return ActorContext(
        actor_id=name,
        tenant_id="app-tenant",
        permissions=frozenset(permissions),
        attributes={"client_id": "app_1", "external_user_id": name},
    )


ALICE, BOB = actor("alice"), actor("bob")
READ_ONLY = actor("carol", permissions=("discover",))


class Verifier:
    """The engine's authenticators: tokens they know, one they reject, and keys they can't read."""

    def __init__(self):
        self.seen = []

    async def authenticate(self, request):
        self.seen.append(request)
        token = (request.header("authorization") or "").removeprefix("Bearer ")
        if not token:
            return None
        if token == "keys-down":
            raise IdentityUnavailable("signing keys unreadable")
        known = {"alice-token": ALICE, "bob-token": BOB, "read-only-token": READ_ONLY}
        if token not in known:
            raise NotAuthenticated("wrong audience")
        return known[token]

    def challenge(self):
        return CHALLENGE


def frame(delta=None, finish=None, usage=None):
    payload = {
        "choices": [] if delta is None else [{"index": 0, "delta": delta, "finish_reason": finish}]
    }
    if usage is not None:
        payload["usage"] = usage
    return ("data: " + json.dumps(payload) + "\n\n").encode()


ANSWER = Reply(
    content_type="text/event-stream",
    chunks=(
        frame({"content": "hi"}),
        frame({}, "stop"),
        frame(usage={"prompt_tokens": 7, "completion_tokens": 3}),
        b"data: [DONE]\n\n",
    ),
)


def engine_with(reply=ANSWER):
    engine = FakeEngine(
        streaming=True,
        runners=[runner(APP, metadata=runner_metadata("qwen", CHAT))],
        replies={(APP, PATH): reply},
    )
    engine.authenticator = Verifier()
    return engine


def generate(payer, request_id="req_a"):
    return Generate(
        "qwen", (Message("user", (Text("hello"),)),), request_id=request_id, payer=payer
    )


async def test_each_request_runs_and_reports_usage_as_the_actor_the_engine_admitted():
    engine = engine_with()
    service = GenerationService(LivepeerBackend(engine, PER_ACTOR))
    await service.complete(generate(payer_of(ALICE), "req_a"))
    await service.complete(generate(payer_of(BOB), "req_b"))
    # The actor itself, not a copy: its kind, its permissions and the attributes that the engine
    # writes onto the job and its events are the ones the credential carried.
    assert [ran for ran, _ in engine.jobs.requests] == [ALICE, BOB]
    assert engine.jobs.requests[0][0].attributes == {
        "client_id": "app_1",
        "external_user_id": "alice",
    }
    # Only a job's own actor may report its usage, under the names the engine's meter uses.
    reported = {"input_tokens": 7, "output_tokens": 3, "cached_input_tokens": 0}
    assert [quantities for _, quantities in engine.jobs.usage_reports] == [reported, reported]
    for owner in (ALICE, BOB):
        (job,) = await engine.jobs.list_jobs(owner)
        assert job.actor_id == owner.actor_id and job.usage.quantities == reported


async def test_a_request_without_a_payer_is_never_paid_by_anyone_else():
    engine = engine_with()
    with pytest.raises(BackendError):
        await GenerationService(LivepeerBackend(engine, PER_ACTOR)).complete(generate(None))
    assert engine.jobs.requests == []
    assert EngineActors(PER_ACTOR).shared is None


@pytest.mark.parametrize(
    ("payer", "reply", "expected"),
    [
        # The engine's own policy decides what a credential may do.
        (READ_ONLY, ANSWER, NotPermitted),
        (ALICE, Raises(NotProvisioned("no allocation")), QuotaExhausted),
        (ALICE, Fails(kind="not_provisioned", status_code=None), QuotaExhausted),
    ],
)
async def test_the_engines_refusal_of_a_payer_is_the_payers_error(payer, reply, expected):
    engine = engine_with(reply)
    with pytest.raises(expected):
        await GenerationService(LivepeerBackend(engine, PER_ACTOR)).complete(
            generate(payer_of(payer))
        )


async def test_the_shared_actors_refusals_stay_the_operators_problem():
    """Nothing a customer can fix: it is the gateway's own actor that lacks an allocation."""
    shared = LivepeerSettings(routes=PER_ACTOR.routes)
    engine = engine_with(Raises(NotProvisioned("no allocation")))
    with pytest.raises(BackendError) as refused:
        await GenerationService(LivepeerBackend(engine, shared)).complete(generate(None))
    assert refused.value.status_code == 503
    assert EngineActors(shared).paying(payer_of(ALICE)).actor_id == shared.actor_id


async def test_native_jobs_run_and_report_usage_as_the_payer():
    settings = LivepeerSettings(
        allocation="per_actor", routes=(ModelRoute(name="qwen", app=APP, mode="native"),)
    )
    candidate = runner(APP, metadata=runner_metadata("qwen", CHAT), capacity_available=1)
    engine = FakeEngine(streaming=True, runners=[candidate], replies={(APP, PATH): Reply()})
    backend = LivepeerNativeBackend(engine, settings)
    request = envelope(
        b'{"model":"qwen","messages":[]}', path=PATH, request_id="req_n", payer=payer_of(BOB)
    )
    stream = await backend.open(request)
    await stream.complete()
    await backend.report_usage(request, stream.job_id, Finished("stop", 4, 2))
    assert engine.jobs.requests[0][0] is BOB
    (job,) = await engine.jobs.list_jobs(BOB)
    assert job.usage.quantities["input_tokens"] == 4
    await stream.aclose()


async def test_a_realtime_session_is_opened_and_closed_by_its_payer():
    voice = runner(APP, metadata="voice", capacity_available=1).model_copy(
        update={"mode": "persistent"}
    )
    engine = FakeEngine(streaming=True, runners=[voice])
    settings = LivepeerSettings(
        allocation="per_actor", routes=(ModelRoute(name="voice", app=APP, mode="realtime"),)
    )
    backend = LivepeerRealtimeBackend(engine, settings)
    session = await backend.open(RealtimeRequest("req_r", "voice", "current", payer_of(ALICE)))
    held = await engine.sessions.get(ALICE, UUID(session.job_id))
    assert held.state == "open" and held.actor_id == "alice"
    await session.aclose()
    assert (await engine.sessions.get(ALICE, UUID(session.job_id))).state == "closed"
    with pytest.raises(BackendError):
        await backend.open(RealtimeRequest("req_s", "voice", "current"))


async def test_engine_admission_takes_the_key_wherever_the_protocol_carried_it():
    verifier = Verifier()
    engine = FakeEngine()
    engine.authenticator = verifier
    admission = EngineAdmission(engine)
    # Anthropic's clients send x-api-key; the engine's verifier reads a Bearer credential.
    caller = await admission.admit(
        Presented(
            key="alice-token",
            method="POST",
            path="/v1/messages",
            headers={"x-api-key": "alice-token", "anthropic-version": "2023-06-01"},
            client="203.0.113.7",
        )
    )
    assert caller.payer.account is ALICE and caller.principal is None
    assert caller.user_id == "app-tenant/alice"
    seen = verifier.seen[0]
    assert seen.header("authorization") == "Bearer alice-token"
    assert (seen.method, seen.path, seen.client_address) == ("POST", "/v1/messages", "203.0.113.7")


@pytest.mark.parametrize(
    ("key", "status", "challenge"),
    [("", 401, CHALLENGE), ("forged", 401, CHALLENGE), ("keys-down", 503, None)],
)
async def test_engine_admission_refusals(key, status, challenge):
    engine = FakeEngine()
    engine.authenticator = Verifier()
    with pytest.raises(NotAdmitted) as refused:
        await EngineAdmission(engine).admit(Presented(key=key, method="GET", path="/v1/models"))
    assert (refused.value.status, refused.value.challenge) == (status, challenge)
    assert key not in refused.value.message or not key


def gateway(engine, settings=PER_ACTOR):
    async def factory(_settings):
        return engine

    return create_app(settings=ENGINE_AUTH, livepeer_settings=settings, engine_factory=factory)


BODY = {"model": "qwen", "messages": [{"role": "user", "content": "hello"}]}


async def test_the_gateway_admits_engine_credentials_on_every_route():
    engine = engine_with()
    app = gateway(engine)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as c:
        # Before the engine runs, nothing can be said about a credential.
        early = await c.post(PATH, json=BODY, headers={"authorization": "Bearer alice-token"})
        assert early.status_code == 503 and "x-should-retry" not in early.headers
        async with app.router.lifespan_context(app):
            for path, send in (
                (PATH, lambda h: c.post(PATH, json=BODY, headers=h)),
                ("/v1/models", lambda h: c.get("/v1/models", headers=h)),
            ):
                missing = await send({})
                assert missing.status_code == 401, path
                assert missing.headers["www-authenticate"] == CHALLENGE
                forged = await send({"authorization": "Bearer forged"})
                assert forged.status_code == 401 and "forged" not in forged.text
                down = await send({"authorization": "Bearer keys-down"})
                assert down.status_code == 503 and "www-authenticate" not in down.headers
            listed = await c.get("/v1/models", headers={"authorization": "Bearer bob-token"})
            assert [m["id"] for m in listed.json()["data"]] == ["qwen"]

            ran = await c.post(PATH, json=BODY, headers={"authorization": "Bearer alice-token"})
            assert ran.status_code == 200
            assert ran.json()["choices"][0]["message"]["content"] == "hi"
            again = await c.post(
                "/v1/messages",
                json={**BODY, "max_tokens": 16},
                headers={"x-api-key": "bob-token", "anthropic-version": "2023-06-01"},
            )
            assert again.status_code == 200
            assert [who.actor_id for who, _ in engine.jobs.requests] == ["alice", "bob"]

            denied = await c.post(
                PATH, json=BODY, headers={"authorization": "Bearer read-only-token"}
            )
            assert denied.status_code == 403
            assert denied.json()["error"]["type"] == "permission_error"
        after = await c.get("/v1/models", headers={"authorization": "Bearer alice-token"})
        assert after.status_code == 503


async def test_a_payer_without_an_allocation_is_told_to_fund_it():
    app = gateway(engine_with(Fails(kind="not_provisioned", status_code=None)))
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as c:
        async with app.router.lifespan_context(app):
            unfunded = await c.post(
                PATH, json=BODY, headers={"authorization": "Bearer alice-token"}
            )
    assert unfunded.status_code == 429
    assert unfunded.json()["error"]["code"] == "insufficient_quota"
    assert unfunded.headers["x-should-retry"] == "false"


@pytest.mark.parametrize(
    "options",
    [
        {"backend": "fake", "auth": "engine"},
        {"backend": "livepeer", "auth": "engine", "accounting_db": "retail.db"},
        {"backend": "livepeer", "auth": "engine", "api_key": "shared"},
    ],
)
def test_engine_authentication_excludes_the_gateways_own_keys(options):
    with pytest.raises(ValueError):
        Settings(**options)


def test_an_injected_backend_cannot_use_the_engines_authentication():
    with pytest.raises(ValueError, match="own engine"):
        create_app(LivepeerBackend(engine_with(), PER_ACTOR), ENGINE_AUTH)
