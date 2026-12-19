# PymtHouse router migration

Status on 18 December 2026: built on the branch `pymthouse/per-actor-engine` and checked with
fakes and Builder Core's test engine. Nothing is deployed, and no paid job has run.

## Problem

PymtHouse's router is a bare Builder Core work engine, built from PymtHouse's fork. Its callers
sign in with tokens PymtHouse mints, each pays from an allocation PymtHouse allots, and PymtHouse
bills from the engine's job events. PymtHouse wants this gateway in front of that engine without
losing any of it:

- **V1**, the gateway's routes at `/v1/...`: the Qwen app on a stock livepeer/node orchestrator,
  priced per second, which any stock signer can pay.
- **V2**, the engine's own routes at `/v2/v1/...`: the token-priced app on the forked orchestrator,
  metered by the engine.
- One engine and one database for both. A clearinghouse hands a payer's key to one engine once, so
  two engines would give every payer two balances.

The gateway could not do this. It checked its own keys, ran every job as one actor it allotted at
startup, and filtered the engine's discovery down to its own routes' apps.

## Acceptance

1. With `GATEWAY_AUTH=engine`, every gateway route admits what the engine's authenticators admit,
   and answers 401 with a challenge, 403, or 503 as [the guide](../../design-docs/livepeer.md#engine-credentials-callers-who-pay-and-the-engines-routes) says.
2. With `GATEWAY_ALLOCATION_MODE=per_actor`, a job runs and reports usage as the caller's own engine
   actor, unchanged, and the gateway allots nobody.
3. With `GATEWAY_ENGINE_ROUTES_PREFIX`, the engine's REST app answers under the prefix in its own
   formats, and its apps stay discoverable and selected by its own rules.
4. With none of the three set, the gateway behaves as before: every earlier test passes unchanged,
   apart from the names a job's token counts are recorded under.

## Decisions

Recorded in [design decisions](../../design-docs/decisions.md#callers-who-pay-for-themselves):
admission through the engine rather than a second verifier; the engine's actor carried whole;
usage under the engine's names; the engine's app shown un-prefixed paths; gateway rules scoped to
the gateway's apps, with separate app names for offers that must not mix.

## Work

- [x] Pin the fork engine from git; images install `git`.
- [x] `core/payer.py`, and a payer on `Generate`, `NativeRequest` and `RealtimeRequest`.
- [x] `backends/actors.py`: the one place that names the paying actor, for all three backends.
- [x] `core/admission.py` with the gateway's adapters and `backends/engine_admission.py`; `app.py`
      asks it on every route and reads no credential itself.
- [x] `adapters/engine_routes.py`, mounted under the prefix and, on request, at the root.
- [x] `FilteredDiscovery` keeps other apps for the engine's routes and honours `runner_version`;
      `ScopedSelection` leaves other apps to the engine.
- [x] `build_engine(settings, supply=..., engine_settings=...)` for a host's own authenticators
      and the engine settings it resolved.
- [ ] PymtHouse's image, deploy tooling and control-plane changes (in the PymtHouse repository).
- [ ] A stock orchestrator for V1, and the forked one re-registered under its own app name.
- [ ] Paid runs on preview: V1 and V2 for one payer, with OpenMeter showing both.

## Verification

`make check`. The new behaviour is in `tests/test_per_actor.py` and `tests/test_engine_routes.py`,
and `tests/test_architecture.py` keeps credential checks out of `app.py`.

## Open

- The delivered event can leave before the gateway's usage report
  ([debt](../tech-debt-tracker.md)). V1 token counts in billing depend on Core fixing that order.
- V1 is priced per second, with a ten-second minimum a request: the stock signer's opening payment.
- Nothing here has run against a real clearinghouse, signer or orchestrator.
- The served-tenant routes exist only on a work engine with a real clearinghouse client, which the
  test engine cannot build. The mount forwards by path alone and the job routes are tested through
  it; a control plane's allotment through `/v2/v1/served-tenants/...` is first run on preview.
- The engine pays a runner priced in wei per second (payment type `live`; checked against its rate
  rule) and no other time unit. That a stock orchestrator configured in USD per hour advertises wei
  per second, and a paid single-shot job at that price, are first seen on preview.
