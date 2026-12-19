# Livepeer backend

`GATEWAY_BACKEND=livepeer` embeds Builder Core in this process. On validated routes, the gateway
translates OpenAI and Anthropic requests into a runner's OpenAI contract. Both interfaces therefore
serve the configured Livepeer model; an Anthropic interface does not imply that the model is Claude.
[Native routes](../product-specs/native-inference.md), including System One, forward the original
request instead. The rest of this page describes validated routes unless it says otherwise.

Builder Core is pinned to `v0.3.0rc3` from PyPI (`livepeer-builder==0.3.0rc3`), the tag at
`releases/m4`'s `c180610f8ca7d3bfbe6ff21b97c874b8e767dcfa` (14 December 2026). It includes the native HTTP merge `2134e29`. A job that never reached a runner, such as one
whose payment the signer refused, is dispatched again by a repeat of its request id (Core D57); both
jobs carry the id, and accounting reads the newer one. Core takes the Python gateway SDK from PyPI
as `livepeer-gateway`, recorded in `uv.lock`; no fork is pinned.
Only the backend and application composition import Livepeer packages.

## Configuration and ownership

Local development defaults to `fake`. Compose defaults to `livepeer`. The application
loads settings at startup, creates the engine, validates streaming capability, starts
it, and closes it through FastAPI lifespan. Startup failure also closes acquired resources.
An explicitly injected backend is borrowed; its creator remains responsible for its engine.

The deployed engine requires `LPB_SIGNER_URL` (payments only), `LPB_DISCOVERY_URL` (runners, from
livepeer/node's `livepeer-discovery`, builder-core D63; the signer is not a discovery source) and
`LPB_SECRET_KEY`. With `LPB_ROLE` unset or `both` it also requires `LPB_BATTERIES_URL` and
`LPB_BATTERIES_TOKEN`: the gateway allots from Batteries itself. With `LPB_ROLE=work` it instead
requires `LPB_CLEARINGHOUSE_URL`, `LPB_CLEARINGHOUSE_TOKEN` and `LPB_CLEARINGHOUSE_TENANT_ID`, and
holds no Batteries setting: allotment, the allowance and usage reach the clearinghouse, and the
gateway still signs at `LPB_SIGNER_URL` with each actor's own key. `GATEWAY_TENANT_ID` must be the
same id as `LPB_CLEARINGHOUSE_TENANT_ID`: with another, startup is refused and nothing is allotted.
`LPB_DISCOVERY_URL` may be left unset in the `work` role, where the engine defaults it to the
clearinghouse's runner list; Compose sets it, so there set it to an empty value. The gateway refuses the `clearinghouse` role, which runs no jobs.
Settings errors omit secret values.

Builder Core pays each actor from its own allocation and has no shared key (its D82).
`LPB_ALLOCATION_MODE`, `LPB_SHARED_PAYMENT_KEY` and `LPB_SHARED_ALLOCATION_ID` are no longer read. The
gateway runs every job as one engine actor, `GATEWAY_ACTOR_ID`, in the tenant `GATEWAY_TENANT_ID`. A
tenant's id is the id of its Batteries grant (Core D83). At startup, before the engine starts, the
gateway allots that actor `GATEWAY_ALLOTMENT_USD` from the grant, as an in-process tenant admin; the
engine keeps the payment key in its encrypted secret store, and no setting holds one. The amount is
part of the command's reference, so a restart is answered from the engine's own record without
reaching Batteries, and a changed amount finds the actor already allotted. Neither moves money
again. A failed allotment stops the engine and the gateway doesn't start; the error names the
settings to check and no value. Topping up or revoking the allocation has no gateway command yet.

`LPB_MAX_PAID_ATTEMPTS` (default 2, Compose sets it explicitly) bounds the paid attempts a job may
fail over from; `1` turns paid failover off and keeps unpaid failover.
With `LPB_ROLE=work` a lost engine database also loses the payment key, which the clearinghouse hands
over once: see [recovery](../OPERATIONS.md#the-engine-database-with-a-payment-clearinghouse). With Batteries,
recovery [differs](../OPERATIONS.md#the-engine-database-with-batteries).
The engine database must be durable; in-memory database URLs are rejected by the live
composition root. Engine initialization applies its migrations by default. Run one engine
process per database and keep the database volume across restarts.

| Gateway setting | Default | Meaning |
| --- | --- | --- |
| `GATEWAY_BACKEND` | `fake` locally; `livepeer` in Compose | Explicit backend selection; no silent fallback |
| `GATEWAY_TENANT_ID` | `default` | The engine tenant: the id of the grant that pays for the gateway. A deployment must set it |
| `GATEWAY_ACTOR_ID` | `shared-application` | The one server-controlled engine actor every job runs as; gateway users are attributed in its own ledger |
| `GATEWAY_ALLOTMENT_USD` | Unset | Required: what the gateway allots to the actor from the grant when it has no allocation |
| `GATEWAY_MODEL_NAME` | `qwen3.8-27b` | Model name clients send, and the runner metadata's `model_name` |
| `GATEWAY_CHAT_APP` | `blueclaw/chat/qwen3.8-27b` | Runner app selected by discovery |
| `GATEWAY_UPSTREAM_MODEL` | Omitted | Legacy explicit name; must equal route name and metadata `model_name` |
| `GATEWAY_MODEL_ROUTES` | Unset | JSON route array overriding the single-model settings |
| `GATEWAY_CATALOG_FILE` | Unset | [One file](../product-specs/catalog.md) with models, apps and prices; replaces the four settings above, and can't be combined with `GATEWAY_MODEL_ROUTES` |
| `GATEWAY_ADD_STREAM_USAGE` | `true` | Ask for token usage on every streamed chat, and [hide it from a client that didn't](../product-specs/sdk-alterations.md) |
| `GATEWAY_FORCE_STORE_FALSE` | `true` | Send `store: false` [whatever the client asks](../product-specs/sdk-alterations.md) |
| `GATEWAY_APPROVED_ORCHESTRATORS` | Empty | Comma-separated HTTP(S) origins; empty trusts the configured discovery source |
| `GATEWAY_TIMEOUT_SECONDS` | `300` | Total generation limit; live backend maximum 3600 seconds |
| `GATEWAY_FIRST_BYTE_TIMEOUT_SECONDS` | `60` | Engine opening/first-byte budget, capped by total |
| `GATEWAY_IDLE_TIMEOUT_SECONDS` | `60` | Maximum upstream idle interval |
| `GATEWAY_MAX_ATTEMPTS` | `3` | Runners Builder Core may try for one job, maximum 10; paid ones are also capped by `LPB_MAX_PAID_ATTEMPTS` |
| `GATEWAY_MAX_EVENT_BYTES` | `1048576` | Maximum buffered SSE frame bytes, on validated routes; pass-through routes have a fixed 8 MiB |
| `GATEWAY_MAX_OUTPUT_BYTES` | `8388608` | Output text and tool data limit per generation, on validated routes |

For multiple routes, configure:

```sh
GATEWAY_MODEL_ROUTES='[{"name":"qwen3.8-27b","app":"blueclaw/chat/qwen3.8-27b"},{"name":"served-name","app":"team/chat-only","mode":"validated","disable_thinking":false}]'
```

A route passes the SDK's message through, apart from the [documented alterations](../product-specs/sdk-alterations.md),
unless it sets `"mode":"validated"`. The rest of this section's `disable_thinking` and the translation below
apply to validated routes only.

Unknown model names fail with 400 before engine dispatch, as does a native model whose
runners don't declare the requested endpoint. Routes can also set `display_name`, `description` and `release_date`
for [model lists](../product-specs/models-and-responses.md#model-lists). Routes must have unique
model/app pairs, and a route's name must equal the runner metadata's `model_name`; a runner that names
no model, or another one, is ignored. See [model routing and Responses](../product-specs/models-and-responses.md)
for capacity selection, the injected selection policy and native Responses transport. Discovery is filtered to the routes'
apps and, when supplied, approved origins including scheme and port. Builder Core keeps a
runner's `orchestrator_url` only when the runner URL is on that orchestrator's origin (its D63), so a
runner served from another host matches no origin. A validated route sends `chat_template_kwargs.enable_thinking=false`
by default. Routes for other runners can omit that extension with `disable_thinking=false`.

## Engine credentials, callers who pay, and the engine's routes

Three settings let the gateway stand in front of an engine that other parties already use. Each
works alone; a control plane that allots its own payers sets all three.

- `GATEWAY_AUTH=engine` asks the engine's authenticators who a caller is, on every gateway route:
  the same credentials the engine's own routes take (`LPB_AUTH`, or authenticators the host supplies
  to `build_engine(settings, supply=...)`, which also takes `engine_settings` in place of `LPB_*`).
  A missing or rejected credential is 401 with the
  scheme's `WWW-Authenticate`. A credential that could not be checked, because the verifier's keys
  were unreadable or the engine isn't running, is 503 and may be sent again. Anthropic clients'
  `x-api-key` is shown to the engine as a Bearer credential. It excludes `GATEWAY_ACCOUNTING_DB` and
  `GATEWAY_API_KEY`.
- `GATEWAY_ALLOCATION_MODE=per_actor` runs each request as the actor the engine made of the
  caller's credential, so the caller's allocation pays, the caller's permissions apply, and the
  caller's attributes are on the job and its events. The gateway allots nobody. A caller the
  engine's policy refuses gets 403; one with no allocation gets 429 `insufficient_quota`. It needs
  `GATEWAY_AUTH=engine`. `shared`, the default, is the one actor described above.
- `GATEWAY_ENGINE_ROUTES_PREFIX=/v2` serves the engine's own REST app under that prefix:
  `/v2/v1/jobs`, `/v2/v1/chat/completions`, `/v2/readyz` and the rest, authenticated by the engine
  and answered in the engine's formats. `GATEWAY_ENGINE_ROUTES_FALLBACK=true` also answers, at the
  root, engine paths that the gateway doesn't define. A path both define, such as
  `/v1/chat/completions`, is the gateway's at the root. The engine's `LPB_HTTP_*` listener settings
  and `LPB_MCP` configure nothing here: the gateway is the listener.

With the engine's routes served, discovery keeps the runners of apps outside the gateway's routes,
unfiltered, and jobs for those apps keep the engine's selection. The allowlist, the model identity
rule and `runner_version` apply to the routes' apps only
([decision](decisions.md#the-engines-routes-beside-the-gateways)).

## Realtime routes

A route with `"mode":"realtime"` holds [live sessions](../product-specs/realtime.md) instead of sending jobs. It
needs a runner registered in `persistent` mode on an approved orchestrator with a free slot, and doesn't read its
metadata. When several routes share a name, the first that speaks the client's dialect and has a
free runner is used, with its own limits and settings. A failed session isn't tried on another app. The gateway raises Builder Core's
`LPB_MAX_SESSIONS` and `LPB_MAX_SESSIONS_PER_ACTOR` to `GATEWAY_REALTIME_MAX_SESSIONS` when they are lower, and
doesn't start if `LPB_SESSION_MAX_DURATION_S` is too short for a route.

## Request and response path

The backend borrows the public `ActorApi`. Each generation becomes one `JobRequest`
to `/v1/chat/completions`, or `/v1/responses` with `upstream_api: responses`, with a server-generated request ID as `operation_ref`.
That ID joins the public request header to the engine job in gateway logs. It is not
client idempotency: another HTTP request receives another operation reference.

Messages, system/developer instructions, tool definitions, selection, temperature, and
output limit are forwarded. Anthropic tool results become individual OpenAI tool messages;
`is_error` is represented by a `Tool error: ` prefix because that runner format has no
matching boolean field. Tool execution remains with the caller.

The backend always requests SSE and token usage, including for nonstream clients. It
parses fragmented UTF-8, CR/LF variants, multiline SSE data, content, and function arguments.
The first tool call streams its arguments as they arrive. On explicitly enabled/requested
parallel routes, every identified call streams independently. Otherwise later interleaved calls
buffer within the output limit and emit sequentially when the upstream terminates. At most 128
tool calls are accepted. Text arriving after tool output is currently rejected.

A successful response requires a supported finish reason, usage, a valid `[DONE]` marker,
and complete JSON-object tool arguments. It calls `JobStream.complete()` at the terminal
marker, so a server that holds its HTTP connection open cannot keep the paid stream alive.
It does not drain arbitrary trailing traffic after that marker. Unexpected JSON responses,
malformed chunks, missing usage/termination, unenabled or out-of-order reasoning content, invalid arguments, and
limit breaches fail explicitly. The adapter does not invent token counts or repair tool JSON.

The engine records successful byte delivery independently from gateway protocol validation.
For example, a runner that closes cleanly with malformed JSON may have an engine job marked
succeeded while the gateway returns an error. Gateway logs and HTTP/SSE errors describe that
application-level failure; the gateway does not rewrite the engine's financial evidence.

## Cancellation, errors, and usage

The HTTP boundary observes disconnects while opening, streaming, and collecting nonstream
responses. Once a `JobStream` exists, cancellation or generator closure invokes
`disconnected()` before closing its iterator. Builder Core applies its bounded settlement
window, then records the outcome and releases resources. A paid job can end `uncertain`;
a runner finishing during that window can end `succeeded`. The gateway preserves that result.
Before a `JobStream` is returned, cancellation propagates to the engine's opening path;
its recorded failure can be `runner_error` with an uncertain paid outcome.

The network tests use file-backed SQLite, matching deployment. An interrupted SQL operation
can invalidate the single connection of an in-memory SQLite database and erase that database;
in-memory engines are suitable only for controlled offline tests, not this runtime.

Only Builder Core retries. It fails a job over to another runner when the runner refused it
(503, 404, 409, or a refused payment), also after payment, but then only to another orchestrator
and at most `LPB_MAX_PAID_ATTEMPTS` times (Core D52, D55). The gateway never retries a paid or
partial job itself.

Before headers, an unknown model is a 400 and an operation conflict a 409. For a job that failed,
the gateway reads Builder Core's `recovery`, the engine's own statement of what is safe to do next
(Core D71), and keeps no list of failure kinds. Validated and native routes follow one rule:

| Engine `recovery` | Meaning | Client gets |
| --- | --- | --- |
| `retry` | Nothing reached a runner and nothing was paid | 503 |
| `admin`, reason `allowance_exhausted` | The allowance is spent (the signer's 402, Core D58) | 429 `insufficient_quota`, whatever was paid |
| `admin`, otherwise | The operator must allot or re-authorize first | 503 when nothing was paid, else 502 |
| `check` | It may have run or been charged | 504 for a timeout, else 502; never 503 |
| `fix_request` | The runner refused the request itself, with its own 4xx | 400 |
| `final`, or a value this gateway doesn't know | It ran and failed, or was given up | 502 |

A 503 says nothing ran, so a repeat is safe; that is why a job that may have run is never one. The
engine decides from the job's whole record, so the same failure kind can answer differently: a
`refused` job is `retry` when every runner refused before the app ran, `check` when an earlier
unpaid attempt lost its connection after the request went out, and `final` after a paid attempt.
The kind and reason choose only between answers that give the same advice: a timeout is a 504, and
a spent allowance a 429. An engine error raised before any job exists is unchanged by the repin: on validated routes a 503
for the engine's admission limit, a missing allocation or an unavailable payment provider and a 502
otherwise; on native routes always a 503, since no job exists and nothing was paid.
After headers commit, an error frame ends the response without a success terminator.
Underlying messages and response bodies are not copied into public errors.

After completion, the gateway reports prompt, cached-input and completion counts to the engine.
A report failure preserves the completed reply and emits a correlated warning. Registry mode
persists measured usage and retries accounting reports durably. Network costs remain authoritative
in Builder Core; the gateway keeps dated reporting projections separately from its retail ledger.
See [accounting](accounting.md) for the distinct retail and wholesale contracts.

## Verification

Tests use the official SDKs, Builder Core's `FakeEngine`, and its real engine with a scripted
transport. They cover translation, byte fragmentation, interleaved tools, failure mapping,
engine-owned failover, usage, lifecycle, and real-socket disconnects with durable job records.
No funded signer or paid inference request is needed. See [deployment](../../deploy/README.md)
for the copied configuration, trust pins, and existing-stack network overlay.

HTTP errors include `x-should-retry: false`, which the tested OpenAI and Anthropic SDKs
honor and the [TypeSafe SDK does not](../product-specs/system-one.md#configure-the-typesafe-sdk). This prevents their default status-code retries from repeating a paid request.
Native routes add the header to every forwarded backend response with status 400 or above,
leaving the backend's status and body unchanged.
Other clients must disable automatic retries themselves. Connection failures can still
trigger SDK retries; use `max_retries=0` when paid uncertainty must never cause a repeat.
Request IDs provide correlation, not cross-request idempotency or result replay.

Live runner compatibility: a completed tool call may arrive with `finish_reason: stop`.
After validating its identity and JSON-object arguments, the adapter maps it to the core
`tool_calls` outcome. A `length` finish or malformed arguments still fails validation, and the usage the
runner reported is recorded and charged.

Registry mode persists measured usage before settlement/reporting awaits and retries failed
accounting reports through the [accounting workflow](accounting.md). It still uses one upstream
allocation, the gateway actor's. No accounting retry dispatches a new job.


## Extended capability status

Routes may opt into `structured_output`, `reasoning`, `stop`, and `parallel_tools` using their
`capabilities` array, along with the guarded `sampling`, `reasoning_budget` and `media_input`. Of those
three, only images through `media_input` have been verified live. The array defaults to empty. The [extended contract](../product-specs/extended-generation.md#livepeer-route-capabilities)
defines the precise supported controls, signatures, stop evidence, and streaming behavior.
Requirements are checked against the selected route before paid dispatch, including history.
Features a route has not enabled fail before dispatch. Unexpected/invalid output returns `unsupported_response`
with the public message `Unsupported Response`; operational failures retain their classifications.

Reasoning on/off uses the Qwen/vLLM chat-template switch. Effort and token budgets reach the runner
only on routes that enable them.
The adapter accepts both reasoning delta names, emits empty Anthropic signatures, and forwards
unsigned reasoning history. Stop handling requests the marker, strips it across chunk boundaries,
and preserves actual runner usage. Structured output is independently checked by the core service
before a success finish. Parallel calls preserve identity while allowing incremental arguments.

[Route-specific evidence](../exec-plans/livepeer-capability-gaps.md) separates observed runner
support, adapter checks and live acceptance. Enable only the verified subset for the intended
runner. Public API behavior is tested through both SDKs; this does not claim native Claude semantics.

The request-field mappings follow vLLM's
[reasoning documentation](https://docs.vllm.ai/en/stable/features/reasoning_outputs/) and
[Chat Completions protocol](https://github.com/vllm-project/vllm/blob/main/vllm/entrypoints/openai/chat_completion/protocol.py).
Documentation describes possible runner features; the configured runner still needs acceptance tests.
