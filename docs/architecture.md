# Numou Events Architecture

## 1. Purpose

Numou Events manages the business lifecycle of scheduled experiences and their participation. The capability should be reusable by public events, conferences, workshops, training sessions, exhibitions, festivals, community programs and private hosted events.

The capability is about **organizing and participating in an event**, not the generic delivery of software/domain events between services.

## 2. Ownership model

### Owned by Numou Events

- Event identity, organizer reference, title/description, lifecycle and publication state.
- Event schedule, timezone, venue/location reference and program structure.
- Sessions, tracks, speakers/hosts and session capacity where applicable.
- Registration policy, attendee registration and registration status.
- Ticket products, price snapshots, capacity, holds, bookings and ticket issuance.
- Admission windows, credentials, check-in, re-entry policy and attendance records.
- Event-specific cancellation and transfer rules, with financial execution delegated to Finance.

### Referenced from other capabilities

- Tenant, user, organization, role and authorization: Identity/access-control.
- Monetary value primitives and financial operations: Numou Foundation/Finance.
- Payment authorization/capture/refund outcomes: payment/Finance contracts.
- Generic files, generated passes and certificates: Document.
- Notification templates and delivery: Notification.
- Workflow definitions/execution: Gamelan.
- Generic event transport, outbox infrastructure and broker adapters: shared infrastructure.
- Product discovery, storefront, carts and marketplace listings: Commerce/Marketplace.

Do not copy external aggregate state into Events. Store stable identifiers and only the snapshots needed to preserve a business decision (for example, the unit price and currency accepted when a booking is created).

## 3. Target domain decomposition

Keep these as cohesive packages/aggregates inside the capability first. Create Maven modules only when dependency isolation, independent deployment, or reuse justifies them.

| Domain area | Core concepts | Key invariants |
|---|---|---|
| Event management | Event, OrganizerReference, EventStatus, Publication | Valid lifecycle transitions; tenant ownership |
| Program and schedule | Program, Session, Track, ScheduleSlot | Explicit timezone; valid intervals; no accidental overlap where prohibited |
| Venue | VenueReference, Location, Capacity | Venue is referenced or locally modeled only where Events owns it |
| Registration | Registration, AttendeeReference, RegistrationPolicy | Policy checked at registration; tenant/event isolation |
| Ticketing | TicketProduct, Inventory, Booking, Ticket | Capacity never oversold; immutable booking price snapshot |
| Admission | AdmissionCredential, AdmissionRecord, CheckIn | Credential verification; one-time admission unless re-entry policy allows it |
| Attendance | AttendanceRecord, AttendanceStatus | Auditable check-in/out and correction history |
| Cancellation | CancellationPolicy, CancellationRequest | Event policy and financial refund decision remain distinct |

The current code covers only part of Ticketing and Admission. Do not claim the other areas are implemented until their models, contracts, persistence and tests exist.

## 4. Module catalog and dependency direction

- `events-domain`: framework-neutral business types and invariants. No database, transport, framework or external service dependencies.
- `events-spi`: outbound ports and stable adapter contracts. Depends on domain.
- `events-application`: use cases, orchestration and policy coordination. Depends on domain and SPI.
- `events-postgres-adapter`: PostgreSQL persistence, SQL migrations and adapter-specific integration tests. Implements SPI.
- `events-reliability-adapter`: optional Quarkus/CDI composition module. Registers Events-owned typed business events with Core Reliability and produces `PgTicketBookingStore` with the shared JDBC outbox port. It is not required by framework-neutral domain/application consumers.
- Future inbound adapters (REST, GraphQL, messaging consumers, mobile/box-office integration) should be separate adapters or live in the consuming application. They must call application use cases, not bypass them.

The dependency direction is:

```text
Inbound adapter -> Application -> SPI <- PostgreSQL adapter
                         |
                       Domain
```

The domain must not import application, SPI, Quarkus, JDBC, PostgreSQL, HTTP or messaging APIs. Application code must not depend on a concrete adapter.

## 5. Ticketing lifecycle requirements

The current ticketing slice should converge on explicit state transitions:

- Inventory: configured capacity, confirmed quantity and active unexpired holds. Available capacity is derived, never independently trusted.
- Booking: HELD -> CONFIRMED, RELEASED or EXPIRED. A later payment/refund workflow must not silently reopen a booking.
- Idempotency: scope keys to tenant and operation; same key + same canonical request returns the original result; same key + different request is a conflict.
- Pricing: the published ticket inventory is authoritative for currency and unit price. Booking creation snapshots those values under the inventory lock; caller-supplied price fields are compatibility-only and must never determine the amount persisted or charged. Price changes require an explicit inventory publication/versioning policy, not a booking request.
- Confirmation: only a trusted payment result may confirm; confirmation and inventory accounting are one atomic operation.
- Payment verification: the application requires an injected `PaymentConfirmationVerifier` port, implemented by the Finance integration. It must resolve provider state independently, verify success and tenant/booking association, and return actual amount/currency plus stable provider evidence. Inbound webhook payloads and caller-supplied verified flags are never sufficient.
- Payment matching: Events rechecks tenant, booking, reference, amount and currency against the immutable booking snapshot. Provider + transaction reference is unique per tenant; verification provenance is persisted for audit and safe replay.
- Late successful payments: an expired/released booking must not be reopened by a delayed callback. After independent Finance verification, Events records the payment in `event_ticket_payment_reconciliation` with provider evidence, amount/currency, booking link, observation time and reason. Repeated delivery is idempotent by tenant + provider + payment reference. This is an Events-side exception inbox, not a payment ledger; Finance remains responsible for reconciliation decisions, refunds and reversals.
- Expiry: expiry workers are repeatable and safe under concurrent execution.
- Admission: credential digests only; credential rotation/revocation is auditable; scan idempotency is durable and scoped to the ticket/event/tenant.
- Re-entry: explicit policy and admission records are required; do not overload a single USED flag if multiple entries are supported.

All operations must be safe under retries and concurrent instances. Java synchronized blocks do not provide cross-process correctness.

## 6. Integration and reliability

- Use stable IDs and versioned contracts at capability boundaries.
- Include tenant, actor/service identity, correlation and causation metadata where appropriate.
- Use the canonical Numou Core Reliability contracts (`numou-reliability-spi` / `JdbcOutboxAppendPort`) and Event envelope (`numou-event-domain`) for lifecycle publication. Do not create an Events-specific outbox or depend on Queue's capability-owned outbox.
- `PgTicketBookingStore` appends `TicketBookingLifecycleChanged` through the shared JDBC append port using the same caller-owned PostgreSQL connection and transaction as the booking mutation. If append fails, the booking mutation, inventory update, audit trigger, and outbox insert must all roll back together.
- The Reliability adapter's PostgreSQL-backed resolver integration test uses the canonical Tenancy PostgreSQL adapter only in test scope. Production Events modules depend on `numou-tenancy-spi` and must not depend on the Tenancy PostgreSQL implementation.
- The optional `events-reliability-adapter` module registers `events.ticket-booking.lifecycle-changed` through the Core Event SPI extension and composes `PgTicketBookingStore` with the `JdbcOutboxAppendPort` bean supplied by Core Reliability. The host must include the matching Core Event/Reliability runtime artifacts, apply Core Reliability migrations V100-V102 to the same database, and configure the delivery relay/broker adapter. The optional adapter supplies `TenantRepositoryUuidResolver`, backed by the canonical `TenantRepository` port from `numou-tenancy-spi`. At the authenticated application boundary, inject the `TenantUuidPreloader` Events SPI and call `preload(trustedTenantCode)` before entering a booking operation. This performs the authoritative code-to-UUID lookup before the booking transaction; `resolveTenantUuid` is cache-only inside that transaction and fails closed if preload was skipped. The cache is process-local and bounded; each application instance must preload a tenant before its first booking operation after startup.
- Events tenant keys are currently opaque strings; the host contract for this integration is that the trusted key is the canonical Tenancy tenant code. Resolve it through `TenantRepository.findByCode` before opening the booking transaction and propagate the resulting canonical tenant UUID through the bounded local resolver cache. Never derive tenant UUIDs from client-controlled tenant strings. Unknown codes fail during preload; a missing cache entry fails closed inside the transaction. The application boundary must derive the code from authenticated tenant context, not request payload. Host code depends on the Events SPI, not the concrete Reliability adapter.
- Consumers must be idempotent and tolerate duplicate/out-of-order delivery.
- Keep broker selection and delivery guarantees in shared infrastructure, not in the Events domain.
- Avoid synchronous cross-capability database access.
- Do not perform payment capture/refund inside an Events database transaction. Coordinate with Finance using an explicit workflow/saga and reconcile uncertain outcomes.

## 7. Security, privacy and audit

- Tenant isolation is mandatory on every lookup and mutation.
- Authorization is checked at the application boundary using trusted identity/access-control context.
- Do not store raw QR, barcode, RFID or wallet secrets; store digests and rotate credentials through controlled operations.
- Avoid putting attendee PII or credential material in logs, metrics, traces or integration-event payloads.
- Booking status changes are captured transactionally in append-only `event_ticket_booking_audit` by a database trigger. The original `actor_id` and `correlation_id` remain the immutable booking-initiator context; each later transition supplies a separate trusted `BookingTransitionContext` with actor, correlation, source (`USER_COMMAND`, `ADMIN_COMMAND`, `PAYMENT_CONFIRMATION` or `SYSTEM_EXPIRY`) and reason. The audit records the actor and correlation that actually caused each transition. Inbound adapters must construct this context from authenticated identity and tracing metadata, never from caller-controlled business payload fields. System workers must use an explicit service identity. The audit is tenant-scoped and cannot be updated/deleted through ordinary row-level SQL operations. Record actor, time, reason and correlation for privileged changes, manual admission overrides, cancellations and attendance corrections.
- Define retention and deletion behavior for attendee data with the owning privacy policy; preserve legally required financial/audit records in their owning capabilities.

## 8. Testing strategy

- Domain tests: lifecycle transitions, time boundaries, capacity, price snapshots, credential validation, replay and re-entry rules.
- Application tests: trusted context propagation, idempotency, payment outcome handling, policy coordination and failure paths.
- PostgreSQL integration tests: migrations from an empty database, tenant isolation, concurrent holds, confirm/release/expiry races, idempotency collisions, rollback behavior and query plans for expiry workers.
- Contract tests: adapter conformance to SPI behavior.
- Avoid tests that only assert getters or mirror implementation details.

## 9. Incremental roadmap

1. Establish ownership, module catalog and contribution policy.
2. Harden the current ticketing slice: lifecycle consistency, inventory accounting, idempotency semantics and integration tests.
3. Extract cohesive domain types from the current large ticketing class; add registration and event lifecycle models.
4. Add program/session scheduling and venue references with timezone-safe rules.
5. Add durable admission credentials, scan records, audit and explicit re-entry policy.
6. Complete deployment composition for the shared Core Reliability outbox: wire the optional Events integration module, authoritative tenant UUID resolver, Core migrations and relay worker; then add consumer inbox integration and contract-level delivery verification.
7. Add optional inbound adapters and deployment profiles without coupling the domain to a runtime.

Each phase should be independently reviewable and should preserve a working build.
