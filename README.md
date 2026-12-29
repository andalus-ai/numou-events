# Numou Events

Numou Events is the reusable event-management and ticketing capability in the Numou ecosystem. It provides domain and application contracts for organizing scheduled experiences and managing registration, ticket inventory, bookings, admission credentials, and attendance.

It is **not** a general-purpose message/event bus, calendar engine, payment processor, identity provider, notification service, or marketplace.

## Capability boundaries

| Responsibility | Owner |
|---|---|
| Event, program, session, venue and event lifecycle | Numou Events |
| Registration, ticket products, capacity, booking holds and admission | Numou Events |
| Payment execution, settlement, refunds and accounting | Numou Finance / payment integrations |
| Users, organizations, tenant membership and authorization | Numou Identity / access-control capabilities |
| Email, SMS, push and delivery preferences | Numou Notification |
| Documents, certificates and generated files | Numou Document |
| Generic workflow orchestration | Gamelan / workflow capability |
| Generic messaging, transport and event delivery | Shared Numou infrastructure |
| Commerce checkout or marketplace discovery | Numou Commerce / Marketplace |

Events owns its business state and invariants. It references external capabilities through stable contracts; it must not copy their persistence models or embed their implementations.

## Current modules

| Module | Responsibility |
|---|---|
| `events-domain` | Framework-neutral event/ticketing domain rules and value types |
| `events-spi` | Public ports and persistence contracts |
| `events-application` | Channel-neutral use cases |
| `events-postgres-adapter` | PostgreSQL implementation and migrations |
| `events-reliability-adapter` | Optional CDI composition with Core Reliability; registers typed lifecycle events and provides the transaction-bound booking store |

The current implementation is an early ticketing slice. The broader event-management model is intentionally staged rather than represented as already complete.

## Architectural rules

1. Keep domain and application modules independent of Quarkus, HTTP, database drivers, messaging vendors and UI frameworks.
2. Keep persistence behind `events-spi`; PostgreSQL is an adapter, not the domain model.
3. Derive tenant and actor identity from trusted authentication context at the application boundary. Never trust tenant identity supplied by an untrusted client.
4. Enforce inventory capacity, idempotency and admission single-use atomically in durable storage across processes. In-memory synchronization is not a distributed guarantee.
5. Treat payment confirmation as a verified result from the payment capability. A browser redirect or client assertion is not proof of payment.
6. Keep refunds and financial ledger entries in Numou Finance. Events records the resulting booking/ticket lifecycle outcome.
7. Emit booking lifecycle events through Numou Core Reliability's `JdbcOutboxAppendPort` in the same transaction as booking state changes. The optional `events-reliability-adapter` supplies typed event registration and composes the PostgreSQL booking store with Core Reliability's JDBC outbox port. The host must provide the authoritative tenant UUID resolver, apply shared outbox migrations, and configure the relay/broker. The optional runtime adapter includes `TenantRepositoryUuidResolver`, which resolves trusted tenant codes through `numou-tenancy-spi`; the authenticated application boundary injects the `TenantUuidPreloader` SPI and calls `preload(trustedTenantCode)` before invoking a booking operation. Its `TenantUuidResolver` method is cache-only while the booking transaction is open and fails closed when the code was not preloaded.
8. Keep external channel concerns (web, mobile, box office, kiosk, partner API) out of the domain.
9. Prefer existing Numou foundation contracts for tenant, actor, money, errors, audit, correlation and idempotency. Do not introduce parallel generic abstractions.
10. Add tests for domain invariants and adapter concurrency/transaction behavior before expanding the surface area.

## Build

This repository is a Maven multi-module project and expects the Numou framework parent at the configured relative path:

```bash
mvn -pl events-domain,events-spi,events-application,events-postgres-adapter,events-reliability-adapter -am test
```

PostgreSQL adapter integration tests should use Testcontainers and must not require a developer-managed database. The reliability adapter includes a cross-capability Testcontainers composition test using the real Numou Tenancy PostgreSQL repository; it verifies canonical tenant UUID propagation and fail-closed rollback when preload is skipped. The runtime integration module requires the matching Numou Core Event SPI and Reliability adapter artifacts. The host must apply Core Reliability migrations V100-V102 before enabling lifecycle event delivery.

## Architecture and contribution guidance

- Read [AGENTS.md](AGENTS.md) before changing code.
- Read [docs/architecture.md](docs/architecture.md) for ownership, module dependency direction and the target capability model.
- Read [docs/integration.md](docs/integration.md) for host-side tenant preload and runtime composition.
- Keep public contracts small, explicit, tenant-scoped and backward-compatible where practical.
