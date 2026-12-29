# Host Integration Guide

## Tenant identity preload

The optional `events-reliability-adapter` bridges trusted Numou tenant codes to canonical tenant UUIDs. Host applications depend on the Events SPI, not on the concrete resolver implementation.

At the authenticated inbound boundary:

```java
@Inject
TenantUuidPreloader tenantUuidPreloader;

// Resolve this from the verified authentication/tenant context.
// Never accept it directly from a request body or query parameter.
String trustedTenantCode = authenticatedTenantContext.tenantCode();

// Perform the Tenancy repository lookup before entering the booking transaction.
UUID canonicalTenantId = tenantUuidPreloader.preload(trustedTenantCode);

// Continue with the Events application use case using the same trusted tenant code.
// PgTicketBookingStore resolves the code from its process-local cache while the
// booking transaction is open and writes canonicalTenantId into event metadata.
```

The `UUID` returned by preload is useful to the host for correlation and verification; do not replace the Events tenant key with a caller-provided UUID. The Events booking API continues to accept its tenant key, and the configured `TenantUuidResolver` maps that trusted code to the canonical UUID.

## Required host composition

The host must provide:

1. An authenticated tenant context that supplies the canonical Tenancy tenant code.
2. A CDI `TenantRepository` implementation, normally backed by `numou-tenancy-postgres-adapter`.
3. The optional `numou-events-reliability-adapter`, which provides `TenantRepositoryUuidResolver` as both `TenantUuidPreloader` and `TenantUuidResolver`.
4. Core Event and Reliability runtime artifacts, including the shared `JdbcOutboxAppendPort` CDI bean and typed-event registry.
5. Core Reliability migrations V100-V102 on the same database used by the Events booking adapter, plus the configured shared relay/broker delivery path.

The host should preload the tenant on each application instance before its first booking operation after startup. The resolver cache is process-local and bounded. A cache miss during a booking transaction fails closed; it never falls back to a repository query or remote call.

## PostgreSQL composition verification

`EventsTenancyPostgresCompositionTest` uses one Testcontainers PostgreSQL database and the real `PostgresTenantRepository` to verify:

- canonical UUID resolution from a persisted tenant code;
- canonical UUID propagation into the lifecycle event metadata/outbox append;
- rejection of unknown tenant codes during preload; and
- fail-closed behavior when preload is skipped, including rollback of the booking, idempotency reservation and outbox append.

The test uses a JDBC test outbox appender to isolate the cross-capability tenant/booking transaction boundary. The production runtime continues to use Core Reliability's `JdbcOutboxAppendPort`; this test does not replace the Core Reliability adapter's own migration, serialization or relay integration tests.
