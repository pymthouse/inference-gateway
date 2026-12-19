# Run and diagnose

Run `uv sync --locked`, then `uv run python -m inference_gateway`. The process binds to
loopback by default. Set `--host` and `--port` explicitly when another listener is needed.
Use a different port per worktree. Stop with Ctrl-C; requests and generator resources
are closed by the server's shutdown and cancellation paths. On SIGTERM, open responses get 30 seconds
to finish; the rest are cancelled, and the engine then records how their jobs ended. Realtime sessions are
closed at once and charged for their time. All of it can take up to
95 seconds, so Compose waits 120 (`stop_grace_period`) before it kills the container. Killed sooner, a
paid job stays `uncertain`. Railway's default wait is 0 seconds: set `RAILWAY_DEPLOYMENT_DRAINING_SECONDS=120`.

| Setting | Default | Behavior |
| --- | --- | --- |
| `GATEWAY_API_KEY` | Unset | Legacy shared key; incompatible with registry mode |
| `GATEWAY_ACCOUNTING_DB` | Unset locally; `/data/gateway.db` in Compose | Registry authentication and durable accounting |
| `GATEWAY_ALLOW_UNAUTHENTICATED` | `false` | `true` lets `GATEWAY_BACKEND=livepeer` start with neither setting above |
| `GATEWAY_ADD_STREAM_USAGE` | `true` | Ask for token usage on every streamed chat; see [how the gateway changes SDK requests](product-specs/sdk-alterations.md). With `false` and billing on, a streamed chat that doesn't ask for usage gets a 400 |
| `GATEWAY_FORCE_STORE_FALSE` | `true` | Send `store: false` whatever the client asks; see the same page |
| `GATEWAY_CATALOG_FILE` | Unset | The models to sell, with their runner apps and prices; see [the catalog](product-specs/catalog.md) |
| `GATEWAY_REALTIME_SESSIONS_PER_USER` | `1` | [Realtime sessions](product-specs/realtime.md) one customer may hold at once |
| `GATEWAY_REALTIME_MAX_SESSIONS` | `16` | Realtime sessions the gateway holds at once |
| `GATEWAY_TIMEOUT_SECONDS` | `300` | Positive finite generation deadline; at most 3600 with the Livepeer backend |
| CLI `--host` | `127.0.0.1` | Listen address |
| CLI `--port` | `8000` | Listen port |

Authentication is disabled only when both identity settings are unset. The `livepeer` backend pays for
every request, so it refuses to start that way unless `GATEWAY_ALLOW_UNAUTHENTICATED=true`, which is
for local use: anyone who reaches the port can spend the allotment. Registry mode
enforces user/key isolation. TLS termination, rate limiting and request-size caps remain
deployment concerns. Do not put real secrets in committed files.

The process entry point enables application logs with JSON payloads. Validated-route records contain
a request ID, outcome, protocol where available, and elapsed time for completed work.
They exclude prompt bodies, tool arguments/results, keys, and raw upstream errors.
HTTP headers return the ID for correlation. Logs are ephemeral unless the operator
collects them. Metrics, traces, and validation-error counters are not yet implemented.

For HTTP 400, compare the request with the [compatibility contract](product-specs/compatibility.md).
On translated routes, unknown fields fail deliberately and Anthropic needs its version header. For 401,
check the key, its expiry/revocation, user status and the protocol's authentication header.
A 403 means the key lacks the required scope. A 429 `insufficient_quota` means the gateway's own allocation is spent
and needs funds; `rate_limit_exceeded` means the customer has as many realtime sessions as they may. On a
pass-through route a 429 can also be the runner's own. For 502,
check the backend implementation and its event contract. For 504, inspect backend latency
before changing the deadline. A stream error after HTTP 200 means the generation failed;
clients must not treat partial content as a completed response.

Run `make check` to exercise SDK contracts, network streaming, fault handling, and
architecture rules. `GET /healthz` proves process liveness only; it does not probe upstream availability. Livepeer mode has an engine-owned database that migrates on startup and must be retained.
`GET /readyz` reports ready when discovery is fresh and at least one model can serve at least one
endpoint, so one healthy route can hide another with no supply. It does not check payment balance. Run one engine process per database.

Use the [Livepeer guide](design-docs/livepeer.md) for backend selection and configuration,
and the [deployment guide](../deploy/README.md) for Compose, certificate trust, and reusing
the standalone payment stack. The CLI does not implicitly load `deploy/livepeer/gateway/.env`; Compose
loads it. For host execution, supply environment variables with signer/Batteries URLs that
are reachable from the host.

On validated routes, gateway logs connect `request_id` to `job_id` through `livepeer_job_started`
and `livepeer_job_closed`. Native routes, including System One, log one `native_request_finished`
record per request, with `request_id`, `endpoint`, the HTTP `status`, the `outcome` and `elapsed_s`
from admission, and never a body. A delivered and charged stream can still show `disconnected`; see
the [debt tracker](exec-plans/tech-debt-tracker.md). Correlate native requests with Builder Core
through the `x-request-id` header, the registry's request record and Core's matching operation
reference. A `ledger_write_failed` record names the write and request ID of a ledger write that
failed after being queued; reconciliation repairs usage from the engine where it can. `livepeer_usage_report_failed` retains counts for reconciliation, while
the native `native_usage_report_failed` records only the request ID;
network cost stays in the engine and may arrive later. On a validated route a 503 means nothing ran and nothing was
paid: no capacity, a refused payment, or an actor the operator must allot. On a pass-through route the
runner's own errors reach the client too, so a 503 may follow a paid attempt, and a realtime 503 can come
after the runner was reserved. Check the job's cost. A 502 or 504 on a
Livepeer route can be a job that ran or was charged. On a validated route the
`livepeer_job_failed` record carries the engine's `category` and `recovery` with the `job_id`;
`recovery: check` means read that job and its cost before repeating the request. A 409 means the operation was already dispatched. The gateway
does not retry inference. Registry mode retries accounting work separately; inspect
`reconcile_failures` in admin request reports and use `gateway accounting retry REQUEST_ID`
after repairing the cause. Reconciliation also stops by itself: after eight failures in a row, about 20 minutes;
a day after a request settles; or a
week after an unresolved one began. Its `next_reconcile` then reads `253402300799`, and the same
command checks it again, so run it for each affected request after an outage. See the Livepeer guide for cancellation during stream opening.

See [accounting](design-docs/accounting.md) for exact monetary semantics and the CLI runbook.

On its first start, v0.2.3 builds two report indexes in the accounting database and records schema
version 4. v0.2.2 and earlier refuse a version 4 database, so back up the database before upgrading. To roll back, follow the
[ledger plan](exec-plans/completed/ledger-event-loop.md#rollback).

v0.3.0 reads only the live runner standard's metadata (runner contract v1) and routes by capability.
The next release doesn't; see below. v0.3.0's own settings are in its tag's documentation.

## Unreleased changes since v0.3.0

`main` is ahead of the `v0.3.0` tag, though the package still says 0.3.0. Don't mix the two: the
published v0.3.0 images need the shared-allocation settings that these files no longer have, and their
discovery runs from the gateway image. Use v0.3.0 images only with the files at that tag.

This branch pins PymtHouse's Builder Core fork from git instead of the PyPI release, so images
need `git` at build time. It adds four settings, all off by default
([what they do](design-docs/livepeer.md#engine-credentials-callers-who-pay-and-the-engines-routes)):
`GATEWAY_AUTH=engine`, `GATEWAY_ALLOCATION_MODE=per_actor`, `GATEWAY_ENGINE_ROUTES_PREFIX` and
`GATEWAY_ENGINE_ROUTES_FALLBACK`. A catalog entry may name a `runner_version`. Jobs now record
measured tokens as `input_tokens`, `output_tokens` and `cached_input_tokens`.

Before upgrading:

- **Routes and runners.** v0.3.0's runner contract v1 is gone
  ([decision](design-docs/decisions.md#the-live-runner-standard-removed)). The gateway reads
  `inference_contract: 1` metadata again, as v0.2.3 did, and ignores runners that publish only
  `runner_contract: 1`.
  - Give each route in `GATEWAY_MODEL_ROUTES` the `app` its runners register under, such as
    `"app":"blueclaw/chat/qwen3.8-27b"`, and remove `capability`. A route without `app`, or with
    `capability`, stops the gateway from starting.
  - For a single model, `GATEWAY_CHAT_APP` is back and defaults to `blueclaw/chat/qwen3.8-27b`. It always passes
    messages through: for a translated model, use `GATEWAY_MODEL_ROUTES` or the [catalog](product-specs/catalog.md).
  - Remove `GATEWAY_APPROVALS_FILE`, and from v0.2.3 `GATEWAY_NATIVE_APPROVALS`. Neither is read. A
    native route now uses any runner of its app that declares the endpoint, so set
    `GATEWAY_APPROVED_ORCHESTRATORS` to the operators you trust.
- **Pass-through by default.** A route without `mode` now forwards the client's message instead of
  translating it ([decision](design-docs/decisions.md#pass-through-by-default)).
  - The runner's metadata must declare each API your clients use. For a runner that speaks only OpenAI chat,
    or declares only `model_name`, add `"mode":"validated"`.
  - A route that sets `disable_thinking`, `capabilities`, `upstream_api`, `reasoning_efforts` or
    `input_media` needs `"mode":"validated"` too, or the gateway doesn't start.
  - A reasoning model now reasons unless the client turns that off. Translated routes turned it off.
  - The gateway [changes two fields](product-specs/sdk-alterations.md) of some requests. Tell your clients.
- **Payment.** Set `GATEWAY_TENANT_ID` and `GATEWAY_ALLOTMENT_USD`, and remove the `LPB_SHARED_*`
  settings, `LPB_ALLOCATION_MODE` and `GATEWAY_APPLICATION_ID`. The gateway allots one engine actor at its first start;
  see [moving a deployment](../deploy/livepeer/README.md#moving-a-deployment-from-the-shared-allocation).
- **Databases.** The engine migrates its database at startup. Back up the engine and accounting
  databases first. The accounting database moves to schema 5, for prices by the minute. Earlier gateways
  refuse it, so going back means restoring the backup.
- **Discovery.** Compose runs livepeer/node's `livepeer-discovery`, a fourth image. Copy your own list from
  `config/orchestrators.txt`, which is no longer read, to `Nodes` in `config/discovery.toml`. A private address also
  needs a `Grants` entry.
- **Authentication.** `GATEWAY_BACKEND=livepeer` with neither `GATEWAY_ACCOUNTING_DB` nor
  `GATEWAY_API_KEY` no longer starts.
- **Railway.** The image listens on 8080 and now defaults `GATEWAY_ACCOUNTING_DB` to
  `/data/gateway.db`. A deployment that uses `GATEWAY_API_KEY` must set `GATEWAY_ACCOUNTING_DB` to an
  empty value, or it doesn't start.
- **Compose.** An empty `GATEWAY_ACCOUNTING_DB` or `LPB_DISCOVERY_URL` in `.env` now means empty. It
  used to mean the default; delete the line to get the default. In `.env`, move any comment that
  follows an empty value to its own line, because Compose reads it as the value.

New, and needing nothing from you: a [catalog file](product-specs/catalog.md) can hold models and prices together, and
[realtime sessions](product-specs/realtime.md) work once a realtime model is configured.

What clients and reports show:

- Requests are no longer checked against a published schema before payment. The gateway's own checks
  stay, but a native request the runner refuses has been paid for. System One forwards top-level
  fields it doesn't know.
- A failed job is answered from the engine's `recovery`, which changes some 503s to 502 or 400; see the
  [compatibility contract](product-specs/compatibility.md#livepeer-backend).
- `LPB_ROLE=work` pays through a payment clearinghouse.
- A validated answer refused at its end, such as a tool call cut off by the token limit, is now
  charged for the tokens the runner reported. The request still fails.
- A native chat stream that reports usage on every chunk is charged its last total, not its first, and
  no longer breaks. `/v1/messages?beta=true` is accepted on native routes.
- Report amounts are plain decimals, never `0E-9`. Stored rows keep their value.

## Running on Railway

`deploy/railway/gateway/Dockerfile` builds the gateway alone, from this repository's root, listening on
8080. Attach a volume at `/data` before the first start: it holds both databases. Set
`GATEWAY_BACKEND=livepeer` and the settings in the [Livepeer guide](design-docs/livepeer.md#configuration-and-ownership),
and reach the signer and payment services by URL. The image uses issued keys unless
`GATEWAY_ACCOUNTING_DB` is set empty.

## The engine database with a payment clearinghouse

With `LPB_ROLE=work`, the clearinghouse hands the gateway actor's payment key over once, at the first
start. The engine keeps it in its database, encrypted with `LPB_SECRET_KEY`, and the clearinghouse
keeps no copy. **Put the database on durable storage before the first start.** On Railway, attach the
volume at `/data` first. Back up the database and `LPB_SECRET_KEY` together.

If the database is lost, the gateway doesn't start, and no money moves. To recover:

1. Revoke the actor's allocation at the clearinghouse, with the tenant admin key:
   `POST /v1/clearinghouse/actors/{GATEWAY_ACTOR_ID}/allocation/revoke`. What it has not spent returns
   to the grant.
2. **Change `GATEWAY_ALLOTMENT_USD`**, if only by a cent. The amount is part of the allotment's
   reference, and the clearinghouse answers a reference it has finished without a key, also after the
   revoke.
3. Start the gateway. It allots a new allocation and stores the new key. Keep the new amount from then on.

Usage recorded before the loss stays at the clearinghouse. The engine's own job records are gone.

These steps were run on 16 December 2026 against a Builder Core `v0.3.0rc3` clearinghouse over test
funds. Either step alone is refused, and nothing is allotted.

## The engine database with Batteries

With `LPB_ROLE` unset or `both`, do the opposite: **keep `GATEWAY_ALLOTMENT_USD` as it was**, along with
`LPB_ENGINE_ID`, `GATEWAY_TENANT_ID` and `GATEWAY_ACTOR_ID`, and start the gateway on an empty database. The
allotment's idempotency key comes from those three, and Batteries is documented to answer a repeat with the
original allocation and its key. With another amount it refuses (409), the gateway doesn't start, and no
money moves. Don't revoke the allocation first: a replay doesn't restore a revoked key's access.

This has been checked only against Builder Core's fake payment provider, not against a real Batteries.
Restoring a backup of the database and `LPB_SECRET_KEY` stays the safer recovery.

## Capability probes

`scripts/probe-livepeer-capabilities.py` bypasses the gateway's extended-feature guard and sends
bounded runner requests through the public Builder Core API. Use it in an environment with the
same `LPB_*` payment/discovery settings and `GATEWAY_MODEL_ROUTES` as the intended deployment. It doesn't read
`GATEWAY_CATALOG_FILE`, so set `GATEWAY_MODEL_ROUTES` for the probe.
It never opens the production engine database or changes the running gateway. Requests are paid,
sequential and use one attempt.

Probes pay as their own engine actor, `capability-probe`, from their own allocation. An engine finds
an allocation again only in its own database, so the probes cannot share the gateway actor's. The
first run allots `--allotment-usd` to that actor from the grant in `GATEWAY_TENANT_ID`, which must
hold that much unallocated: keep some back when the grant is created (`first-run.sh GRANT_USD
GATEWAY_ALLOTMENT_USD`) or top the grant up at Batteries. The probes' engine database is kept in
`--state-dir` (default `capability-probe-state`). Use the same directory on every run: later runs
find the allocation there and allot nothing. If it is lost, repeat the same `--allotment-usd`: that
should find the same allocation again, as [above](#the-engine-database-with-batteries), but has been
checked only against a fake provider.

```sh
uv run python scripts/probe-livepeer-capabilities.py --run --allotment-usd 1 \
  --state-dir capability-probe-state --output capability-probes.json | tee capability-probes.jsonl
```

Use `--model NAME` to select a configured route or repeat `--feature NAME` to limit cases. A
baseline runs first; failure leaves remaining features unverified without dispatch. To reuse a
successful same-route baseline less than one hour old, pass `--baseline-report PATH`. This starts
new feature operations, never retries the failed operation. Keep the output report and the state
directory for payment/job evidence. In a container, put the state directory on durable storage.

Reports contain operation/job IDs and structural signals, never raw prompts, tool arguments,
responses, credentials or exceptions. `observed` means the probe saw the requested wire shape,
not full feature certification. Accepted sampling, effort/budget controls and audio input remain
`inconclusive` without semantic evidence. The image-input probe uses a valid 128px blue PNG and
checks the color answer; the audio-input probe uses one second of valid WAV silence and tests only
acceptance. Reports are saved after every case, so interrupted runs retain completed evidence. `Unsupported Response` means a completed response failed the probe's
output contract; an outage or timeout must not be recorded as an unsupported capability.
The script never enables a feature in the gateway automatically. Record results in the
[gap register](exec-plans/livepeer-capability-gaps.md).


## Extended Livepeer acceptance

Enable the intended route's capabilities as described in the
[contract](product-specs/extended-generation.md#livepeer-route-capabilities), and validate an
isolated gateway before changing shared traffic. `scripts/test-live-extended.py` sends paid
requests through the public gateway and both official SDKs in JSON/SSE modes. It disables SDK
retries and writes sanitized results after every case; use a durable host output path.

```sh
uv run python scripts/test-live-extended.py --run --url http://127.0.0.1:8001 \
  --key-file /path/to/private-test-key --output live-extended-acceptance.json
```

The key file must contain only the secret. Alternatively use `GATEWAY_API_KEY` in the test
process. `--feature`, `--protocol`, and `--mode` limit the cases; `--model` selects a route.
Reports retain request IDs, token counts and structural assertions, never model output or tool
arguments. A 503 or timeout is operational evidence, not proof of an unsupported capability.
Check engine attempt records for payment state before deciding whether another test is appropriate.

If a runner fails TLS verification, keep verification enabled. Restore existing public trust
pins with `scripts/prepare-runner-trust.py` when needed, or select another already trusted,
approved orchestrator with `GATEWAY_APPROVED_ORCHESTRATORS`. Do not replace trust pins solely
because an endpoint presents a different certificate.

## Live test with each SDK

This sends paid requests with the official SDKs and prints no prompts, answers or keys. Leave a model out to
skip its SDK:

```sh
uv run python scripts/test-live-sdks.py --run --url http://127.0.0.1:8000 --key-file /private/gateway-key \
  --openai qwen3.8-27b --anthropic qwen3.8-27b --typesafe Cloudflare/clef-flash
```

Each model needs a route and, in registry mode, a retail price whose version name no other price uses.
[The 17 December run](../live-runner/tests/sdk-live-2026-12-17.md) cost less than a cent.

For a realtime model, with a recording of someone speaking:

```sh
uv run python scripts/test-live-realtime.py --run --url http://127.0.0.1:8000 --key-file /private/gateway-key \
  --model voice-agent --audio speech.wav --hears country
```

Each realtime session logs one `realtime_session_finished`, with its seconds and close code and nothing that was said.
Uvicorn also logs `ASGI callable returned without completing handshake` for each session that was refused. It's harmless:
the client got its answer.

## Models and Responses rollout

Each runner must register JSON metadata containing the exact
served model name, for example `{"model_name":"gemma4:26b"}`. Do not replace missing metadata with the app name. Configure the gateway's approved orchestrators,
existing signer/payment settings and retail prices as before, then configure the model route:

```sh
# Replace your-team/gemma-app with the actual registered application ID.
GATEWAY_MODEL_ROUTES='[{"name":"gemma4:26b","app":"your-team/gemma-app","mode":"validated","upstream_api":"responses","capabilities":["parallel_tools","media_input"],"input_media":["image"]}]'
```

Declare only capabilities verified on every matching runner in that model/app route. Use
`upstream_api:"chat_completions"` to expose the stateless Responses subset through a chat runner;
use `responses` when the runner implements the native endpoint. Duplicate names on different
apps add alternative offerings, selected before paid dispatch. Names must match `model_name`;
legacy aliases and different `upstream_model` values are no longer accepted.

Build a candidate without replacing a published image:

```sh
IMAGE_TAG=models-responses scripts/build-images.sh gateway
```

Set the same `IMAGE_TAG` in a separate Compose project, which gets its own volumes (`docker compose -p NAME …`), with
another `GATEWAY_PORT` and the same approved TLS trust. Compose fixes `LPB_ENGINE_ID`; edit `compose.yaml` to change it. Readiness requires eligible model metadata. A 200 empty `/v1/models` list can
mean no approved available supply or no retail price; 401/403 indicates authentication/scope issues.
Bearer authentication works for every caller; Anthropic clients can also use `x-api-key`. The
contents depend on the caller: see [model lists](product-specs/models-and-responses.md#model-lists).
To serve decision models, follow the [System One deployment steps](product-specs/system-one.md#deploy).

After configuring an inference key, save it in a private key file and run the opt-in acceptance:

```sh
uv run python scripts/test-live-responses.py --run --url http://127.0.0.1:8001 \
  --model gemma4:26b --key-file /private/gateway-key \
  --output /private/responses-acceptance.json
```

The script checks model visibility and SDK text generation in JSON and SSE modes, preserving only
structural results and token counts. It does not certify tool/image behavior or reconcile the
retail ledger. Also run the client's tool/image workflow and correlate each response request ID
with one engine job and one retail usage charge. Verify timeout/disconnect behavior before rollout.
Do not call raw runner endpoints directly as a substitute for gateway payment/accounting acceptance.
