# Agent Guide

This file is the concise policy index for agents working in Numou Events.

## Before changing code

1. Read [README.md](README.md) for capability scope and module catalog.
2. Read [docs/architecture.md](docs/architecture.md) for ownership boundaries and dependency rules.
3. Inspect existing Numou foundation contracts and sibling capabilities before adding shared primitives or duplicating services.
4. Check the current code and tests; do not assume the roadmap describes implemented behavior.

## Non-negotiable boundaries

- Numou Events owns event lifecycle, programs/sessions, registration, ticket inventory, booking and admission.
- Numou Finance owns payments, refunds, settlement and accounting.
- Numou Identity/access-control owns identity, tenant membership and authorization.
- Numou Notification owns message delivery; Numou Document owns document generation/storage.
- Gamelan owns generic workflow orchestration. Shared Numou infrastructure owns generic messaging/event delivery.
- Do not turn this repository into a generic event bus or duplicate calendar, commerce, finance, identity, notification or document capabilities.

## Engineering rules

- Preserve dependency direction: domain <- SPI <- application <- adapters at composition time; domain and application must not depend on infrastructure.
- Keep domain code framework-neutral and transport-neutral.
- Use trusted tenant/actor context, tenant-scoped storage keys, explicit authorization and audit/correlation metadata.
- Enforce capacity, idempotency, booking transitions and single-use admission durably and transactionally across concurrent processes.
- Keep payment verification external; never trust client-side payment claims.
- Use an outbox or equivalent transactional publication mechanism for integration events.
- Reuse Numou Core/foundation contracts for shared concerns; do not add duplicate Money, tenant, identity, error, audit, workflow or messaging abstractions.
- Add domain unit tests and PostgreSQL integration/concurrency tests for every invariant changed.
- Avoid god classes and speculative modules. Split by cohesive domain responsibility when the code justifies it.

## Change workflow

- Make focused changes on a feature branch and open a pull request; do not commit directly to `main`.
- Run the narrowest relevant tests, then the full Maven reactor when available.
- Document intentional contract changes and migration compatibility.
- Update the README/module catalog when module ownership or public capability scope changes.
