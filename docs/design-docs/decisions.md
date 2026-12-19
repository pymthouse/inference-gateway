# Initial design decisions

Recorded 2026-10-25. User requirements: two compatible interfaces, a pluggable fake
backend, text, streaming, tool calls, and room for additional endpoints.

## One generation context, explicit boundaries

The architecture applies Evans's Bounded Context and Anticorruption Layer ideas:
one local generation vocabulary, translated at external protocol boundaries. There
is no persistent identity or transactional invariant that warrants aggregates or
repositories. This keeps the model small; translating two protocols is the accepted
maintenance cost. Revisit the context boundaries if routing, account policy, or billing
acquires distinct rules and ownership.

> The gateway now stores users, keys, prices and charges; see [accounting](accounting.md).

## Pure dependency injection

The service receives a backend through its constructor. `create_app` is the composition
root and receives configuration values or loads them at startup. A `Protocol` expresses
the replaceable behavior; unit tests need no container. Strict typing and composition
exercises catch wiring errors. Reconsider a container if several entry points share a
large graph or request-scoped resources require substantial cleanup orchestration.

The scaffold is one application distribution with an import-isolated core. A separate
library distribution adds release overhead before there is an external consumer.
Split packaging when reuse requires independent versioning; preserve the public port.

## Request/reply with incremental translation

Hohpe and Woolf's Remote Procedure Invocation fits callers waiting for a generation.
Message Translator describes the protocol conversion, and Correlation Identifier
informs request tracing. These ideas do not require a broker. SSE preserves output
order within one request and passes backpressure through awaited sends.

A broker would add latency and operational state without improving this synchronous
path. Revisit messaging for durable jobs or asynchronous workflows, with explicit
retry, deduplication, and failure recovery requirements.

## Stateless operation and bounded generation time

> Still true of conversations. Accounting has had its own database since; see [accounting](accounting.md).

Following the data-system guidance, no storage is introduced without a durability
requirement. Clients own conversation history; request IDs are diagnostic, not an
exactly-once guarantee. There are no automatic retries: a future paid upstream call
can have an unknown outcome after a timeout. The default deadline is an operational
starting value, not a measured latency SLO. Load, throughput, and retention requirements
have not been supplied.

Deadlines use a monotonic clock. Wall time is used only for the OpenAI response timestamp.
No output is replayed after failure. Add persistence when a defined feature requires it,
and specify its consistency and recovery guarantees then.

## Agent-oriented feedback

The harness approach is implemented through a short repository map, linked local
contracts, architecture tests, strict typing, repeatable setup, CI, request correlation,
and execution records. Errors in mechanical checks point to the relevant boundary.
This introduces maintenance work for docs and checks; it makes future changes reviewable
without reconstructing decisions from chat. A full observability stack and scheduled
cleanup agents remain deferred until their operating needs are defined.

## Extended generation contracts before backend enablement

The gateway and fake define seven feature groups before Livepeer adapter enablement. Domain
values distinguish reasoning, citations, media and hosted results from client function calls.
Only client tool blocks may overlap; keyed assembly preserves their identities and arguments.
Native protocol representations are used where available; explicit gateway extensions cover
missing equivalents. This avoids inventing provider parity or losing information in translation.

Structured final output uses a small, validated JSON Schema subset rather than accepting arbitrary
keywords the fake cannot honor. The fake demonstrates wire behavior using synthetic fixtures;
it cannot prove model behavior, grounding, hosted execution or sampling effects. Extend the subset
when a concrete client needs it and tests establish generation and validation behavior.

Livepeer checks extended requests/history against per-route capabilities before dispatch.
Runner probes record observed, unsupported-response, inconclusive and operational outcomes
separately. Probe success does not automatically enable production capabilities. See the
[extended contract](../product-specs/extended-generation.md) and
[capability gaps](../exec-plans/livepeer-capability-gaps.md).


## Livepeer capability opt-in and response evidence

A route declares `structured_output`, `reasoning`, `stop` or `parallel_tools`; the default is
empty. The adapter independently rejects unsupported controls and signed reasoning history even
on enabled routes. An on/off thinking switch must not silently stand in for a token budget or
effort level. Empty Anthropic signatures identify the absence of a provider signature; no signature
is fabricated. Revisit when the runner supplies an explicit compatible control/signature contract.

The stop filter withholds possible marker prefixes and strips matched markers while the adapter
continues reading bounded runner output for actual usage/termination. It reports a stop sequence
only from observed text or matching runner metadata. It never subtracts guessed token usage.
Parallel opt-in streams independently identified calls; the old sequential normalization remains
for existing callers. Model tool selection is separate from transport support for interleaving.

The initial live matrix and follow-up are both retained rather than replacing failed evidence with
a clean report. Temporary acceptance servers use separate durable engine databases, and sanitized
reports are written to the host after every case. The accepted image can be enabled locally after
SDK, lifecycle and live checks; deployment is not equivalent to broad provider parity.


## Model metadata and stateless Responses

> `store: true` is now sent as `false` instead of rejected; see
> [pass-through by default](#pass-through-by-default). The other refusals stand.

Model identity comes only from runner JSON metadata `model_name`, matching the approved route name
and upstream model field. App identity remains the network application. The gateway embeds an
explicit model-filtering selection policy and chooses a compatible app before paid dispatch; it
does not modify Builder Core or introduce cross-app paid retries. Empty filtered selections raise
NoCapacity rather than returning an empty sequence to the pinned engine's attempt loop.

Responses is a stateless protocol adapter over generation, with an optional native Responses
runner transport. Storage, background jobs and previous-response references are rejected rather
than treated as ordinary generation. Native output is validated before successful termination and
uses the same usage recording/settlement path. Revisit with an explicit storage/lifecycle contract
if a client needs stored Responses, or with structured capability metadata if runners sharing a
model/app pair have different endpoint support.


## Native protocol forwarding as the preferred direction

> Built, and the default since 17 December 2026; see [pass-through by default](#pass-through-by-default).

Accepted 2026-10-27. Support vLLM, Ollama and SGLang as the LLM runtime families,
qualified by exact deployment and endpoint evidence. Prefer native forwarding over
normalizing every supported backend request through `Generate`. Keep auth, model/endpoint
selection, transport limits, payment and bounded usage observation in the gateway; let the
backend own generation schemas and extensions. Translation and gateway-enforced validation
remain explicit modes. Current runtime behavior is unchanged until the new mode is built.

Versioned metadata describes identity and protocol/usage profiles, not arbitrary executable
routing logic or self-certified trust. Keep livepeer-node inference-agnostic. The
[native inference design](native-inference-routing.md) supersedes the assumption that all
future inference must pass through the normalized generation contract, but does not remove
existing compatibility guarantees or authorize silent accounting/storage changes.

## System One and per-SDK model lists

Accepted 1 November 2026. Serve decision models by forwarding `POST /v1/systemone` natively, since
they generate no text and nothing can translate them to chat.

Accepted 2 November 2026. Admit `images` only when each entry carries the image itself, because SGLang
opens local paths and SGLang and vLLM fetch URLs. Accept both inline forms, a `data:` string and bare
base64, and leave the choice to the client: backends disagree about which they take, and Ollama takes
only the bare form. One rule then covers every backend, with no per-backend logic in the gateway. Check
that the bytes are an image, because llama.cpp passes audio sent through `images` to a model that can
hear it.

Keep refusing `audio`, `videos`, `files` and `assets`. SGLang, Ollama and llama.cpp answer as if
`audio` were absent, so a customer would pay for a decision that never heard it, and no check on the
request can tell. Revisit with a per-route setting once a deployment has proved its model uses them.

Do not limit System One to one runtime. The earlier rule that only SGLang serves it was wrong: all four
tested backends do.

Choose each `GET /v1/models` response from request headers, because all three SDKs call the same
path and parse different formats. A model appears only if it serves every endpoint the caller's SDK
can reach, which keeps a decision model away from chat clients and the reverse. For OpenAI this
means both chat and Responses, so a chat-only native model is callable but unlisted. Revisit if
chat-only runners become a supported target; the alternative is to list them and accept a 400 for
Responses clients. `X-TypeSafe-SDK` is an SDK detail rather than a protocol field. If TypeSafe
renames it, that SDK receives the OpenAI format and fails loudly, so it never shows a wrong model.

## Runner contract v1 (withdrawn)

> Withdrawn on 17 December 2026; see [below](#the-live-runner-standard-removed).

Accepted 5 November 2026. Read runners only through the [live runner standard](https://github.com/NE-Build-Track/live-runner-standard),
runner contract v1, with no compatibility for this repository's earlier `inference_contract`
metadata. The standard is the network's shared contract between runners and gateways; a gateway
format of our own would make every runner speak it. Runners and the gateway move together.

Use the standard's Python library for envelopes, selection, request schemas and answer rules,
rather than reimplementing them, and pin both it and a registry release by commit. Keep it behind
`backends/`, like Builder Core, so the HTTP layer reaches schema checks through the native port.

Route by capability and envelope model name. App IDs no longer separate models, so two routes for
one model must differ by capability.

Require a passing conformance report with every approval, at the user's choice. Reports aren't
signed, so an approval records the operator's acceptance of the evidence, not a proof. Revisit when
the standard settles on continuous checks or attested evidence. Keep approvals in a file the gateway
re-reads, because the standard requires reloading without a restart and a report doesn't fit an
environment variable.

Validated routes admit `candidate` runners without approval, as before v1 they admitted any runner
on an allowlisted orchestrator; `private` runners need one. Native routes need one for every runner.

Follow each entry as written, including System One's closed request schema: `stream: false` and
unknown top-level fields now fail before payment. Revisit by proposing a new major of the entry, not
by loosening the gateway.

Keep `runner_id` in bundle envelopes while the pinned node doesn't report runner IDs in discovery.
Don't select runners whose envelope moves an entry's path or method, because Builder Core sends one
path per job and couldn't fail over between paths.

## One engine actor, allotted by the gateway

On 18 November 2026 Builder Core removed its shared allocation: each actor is paid from its own
allocation, and no setting holds a payment key (its D82). Run every job as one engine actor and allot
that one, rather than allot an allocation for each gateway user. The gateway already ran every job
as one server-controlled actor, and it keeps identity, prices and charges per key in its own ledger,
so an allocation per user would enforce nothing the ledger doesn't and would spread one grant over
many small balances. Revisit if a user's network spend must be capped by the signer rather than by
the gateway.

Allot from the gateway at startup, because allotment is an admin command, the engine's CLI has none,
and an embedded engine serves no REST. Make the amount part of the command's reference, so a restart
is answered from the engine's record and a changed amount finds the actor allotted; neither moves
money twice. Refuse to start when the allotment fails, since every job would fail `not_provisioned`.

## Callers who pay for themselves

Decided 18 December 2026, for a gateway that stands in front of an engine whose callers already
have allocations of their own. The decision above stays the default (`GATEWAY_ALLOCATION_MODE=shared`).
With `per_actor` the revisit trigger it names has arrived: each caller's network spend is capped by
the signer, through an allocation a control plane allots, and the gateway's ledger is not the bill.

Admit such callers with the engine's own authenticators (`GATEWAY_AUTH=engine`) rather than verify
tokens in the gateway. The engine already holds the verifier, its key source and its claims mapping,
and a second verifier would be a second place for an audience or lifetime rule to drift. Carry the
actor the engine made of the credential to the job untouched (`core/payer.py`), rather than rebuild
it from an id. The engine copies an actor's attributes onto the job and its events, which is what
the control plane bills from, and its policy reads the actor's permissions and kind; a rebuilt actor
would lose the first and could widen the second. The gateway never allots in this mode: an engine
hands a payer's key over once, so the party that provisions payers must be the one that allots.

The registry cannot run beside this: it bills users it issued keys to, and its cost reader reads one
actor. Refuse the combination at startup. Revisit if a deployment needs the gateway's retail prices
for callers the engine admits.

Report measured tokens under the names Builder Core's own meter uses (`input_tokens`,
`output_tokens`), not OpenAI's. A job's usage goes out in the engine's job events as written, and
readers of those events should not need to know which component measured a job. The gateway still
reads the older names on jobs it reported before.

## The engine's routes beside the gateway's

Decided 18 December 2026. The embedded engine has a REST API of its own, which no gateway route
replaces: jobs, costs, events, allocations, and OpenAI routes priced by the engine's token meter.
Serve it from the same process under a prefix (`GATEWAY_ENGINE_ROUTES_PREFIX`) rather than run a
second engine. Two engines would each need the payer's key, and a clearinghouse hands it to one.

Show the engine's app its paths without the prefix, as a proxy that strips one would, and leave the
prefix in `root_path`. The engine compares request paths with its own (its error format and its
request limit depend on it), and builds links from `root_path`; a plain mount would pass the whole
path and break the first.

Keep the gateway's discovery filter and selection to the apps its routes name. With the engine's
routes served, runners of other apps pass through unfiltered and jobs for them keep the engine's own
selection, because their callers name the app themselves. An app is therefore served by the
gateway's rules or by the engine's, never both: two offers of one model that must not mix need two
app names. A route may also pin the `version` its app's runners advertise (`runner_version`).

## The live runner standard, removed

Decided 17 December 2026 by the owner. The standard was adopted on 5 November before it was finished
and vetted, and a month later no chat runner on the network published it: the one Qwen runner still
declared `inference_contract: 1`, so the gateway had no model to serve. Remove the standard's library
and registry completely and read the `inference_contract: 1` format again, and only that one: reading
both would keep the unvetted standard in the code. A runner in the new format is ignored.

Route by the runner's `app` and `model_name` again. Keep everything built since v0.2.3 that doesn't
depend on the standard.

Don't bring back approvals per runner. Trust is in the orchestrator allowlist, and the runner's
metadata says which endpoints it serves. The cost is that nothing proves the declaration before a
request is paid for, and an operator can refuse an orchestrator but not one of its runners.

Going back also gives up the request-schema check before payment. Add checks of our own only where
live use shows requests being paid for and refused.

## Realtime sessions and the catalog file

Decided 17 December 2026 by the owner, from [the plan](../exec-plans/completed/realtime.md).

Relay OpenAI's Realtime protocol rather than model it: what differs between runners is how a socket is opened, so that
is configuration, and no code names a runner. Don't read it from discovery, where the one runner that offers it has a
format of its own. Reserve the runner before accepting the socket, so a failure has a status and a reason.

Charge by the minute first. The runner doesn't say which tokens were audio, and the cost is the time it is held. A
session lost to a gateway crash is free; save the time as it passes if that comes to matter.

Hold back MCP tools by default, since they hand a customer's credentials to an independent operator. Limit sessions by
customer in the gateway, the only place that knows them.

Put models and prices in one file read at startup. They were an environment variable and a command, kept in step by
hand. The file is the source and the ledger keeps every version, so a charge can always be explained.

## Pass-through by default

Decided 17 December 2026 by the owner. The first version, on 25 October, translated every SDK's message
into one internal form and then into OpenAI chat, because that was all a runner could be assumed to
speak. Native forwarding was added on 27 October and preferred, but left opt-in to keep existing behavior.
Runners now serve all three APIs themselves, and translation refuses every field it hasn't been taught.
So a route forwards the client's message unless it sets `"mode":"validated"`, which stays for runners that
speak only OpenAI chat. Settings that shape a translated request stop the gateway on a pass-through route,
so an upgrade can't silently drop them.

Change the SDK's behavior in two places, on purpose, each with a flag that defaults to on:

- Ask for usage on every streamed chat, and hide it from a client that didn't ask. Charges need it.
  Refusing such requests, as before, broke ordinary SDK code.
- Send `store: false` whatever the client asks, because runners shouldn't keep customers' conversations.
  Refuse what depends on storage rather than answer without it.

Edit the one field in the client's JSON text instead of writing the JSON again, so numbers, escapes and
unknown fields can't change. Leave early disconnects uncharged and
[documented](../product-specs/sdk-alterations.md#known-gap-a-client-that-disconnects-early-isnt-charged):
the runner reports usage at the end. Revisit if reports show it costs enough to matter.
