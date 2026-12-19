# Execution plans

For substantial changes, create a plan in `active/` with the problem, acceptance
criteria, design decisions, work steps, verification commands, and unresolved issues.
Update it as evidence changes. Move it to `completed/` after acceptance checks pass.
Use a short task note for small edits.

- [Initial scaffold](completed/initial-scaffold.md): implementation and validation record.
- [Technical debt](tech-debt-tracker.md): work left outside the accepted initial slice.

- [Livepeer backend](completed/livepeer-backend.md): embedded engine integration and verification record.

- [Multi-user accounting](completed/multi-user-accounting.md): implementation and acceptance.

- [Public deployment](completed/public-deployment.md): standalone Compose, package naming and publication.

- [Extended generation](completed/extended-generation.md): gateway/fake contracts and live probes.
- [Livepeer capability gaps](livepeer-capability-gaps.md): route-specific evidence and follow-up work.

- [Livepeer extended adapter](completed/livepeer-extended-adapter.md): per-route controls and live acceptance.

- [Remaining Livepeer features](active/remaining-livepeer-features.md): guarded adapter paths, current probes and external prerequisites.

- [Models and Responses](completed/models-and-responses.md): implementation and verification.

- [Strict function tools](completed/strict-function-tools.md): schema enforcement and combined structured text.

- [Local schema references](completed/local-schema-references.md): bounded resolution for strict tools and structured output.

- [Native inference forwarding](completed/native-inference-forwarding.md): native HTTP, admission and accounting; the default route mode since 17 December, with paid runs on all four endpoints.
- [vLLM release acceptance](completed/vllm-release-acceptance.md) and [native GPU follow-up](completed/native-gpu-followup.md): October's GPU and paid checks.

- [Live-runner scaffold](completed/live-runner-scaffold.md): implementation and offline verification.

- [Native image acceptance](completed/native-vision-acceptance.md): inline PNGs, three protocols, streaming and paid accounting.

- [Repository compatibility review](completed/repository-compatibility-review.md): cross-repository checks and discovery deployment alignment.

- [Metadata runner identity](completed/metadata-runner-identity.md): native admission without node PR #1.
- [M3 payment compatibility](completed/m3-payment-compatibility.md): latest Core review and startup guard; the native port it needed merged as Core `2134e29`.
- [Ledger work off the event loop](completed/ledger-event-loop.md): report reads indexed, paged in SQL and threaded; reconciliation settles; writes on one thread; native logs; released in v0.2.3.
- [System One route](completed/system-one-route.md): decision models and per-SDK model lists; verified offchain on four backends, and paid on one.
- [Upstream repin and publication](active/upstream-repin-publication.md): repin done; publishing the next release's four images is pending.
- [Builder Core `releases/m4` repin and failure recovery](active/engine-recovery-repin.md): one allotted engine actor and answers read from `recovery`; run live, migrating the deployed gateway is pending.
- [PymtHouse router migration](active/pymthouse-router-migration.md): engine credentials, callers who pay for themselves and the engine's routes under a prefix; built and tested with fakes, not yet deployed.
- [Realtime sessions](completed/realtime.md): OpenAI Realtime over WebSocket, per-minute prices and a catalog file; phase 1 built and run live, later phases described.
