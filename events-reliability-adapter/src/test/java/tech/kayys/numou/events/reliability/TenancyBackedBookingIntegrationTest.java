package tech.kayys.numou.events.reliability;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import tech.kayys.numou.events.application.TicketBookingService;
import tech.kayys.numou.events.domain.TicketBookingLifecycleChanged;
import tech.kayys.numou.events.postgres.PgTicketBookingStore;
import tech.kayys.numou.events.spi.TicketBookingException;
import tech.kayys.numou.events.spi.TicketBookingStore.BookingSnapshot;
import tech.kayys.numou.events.spi.TicketBookingStore.Inventory;
import tech.kayys.numou.events.spi.VerifiedPayment;
import tech.kayys.numou.foundation.domain.audit.AuditMeta;
import tech.kayys.numou.foundation.domain.tenant.TenantId;
import tech.kayys.numou.reliability.adapter.json.EventTypeRegistry;
import tech.kayys.numou.reliability.adapter.json.JsonEventSerializer;
import tech.kayys.numou.reliability.adapter.postgres.JdbcOutboxAppender;
import tech.kayys.numou.reliability.outbox.OutboxEntry;
import tech.kayys.numou.reliability.spi.port.JdbcOutboxAppendPort;
import tech.kayys.numou.tenancy.adapter.postgres.PostgresTenantRepository;
import tech.kayys.numou.tenancy.domain.tenant.Tenant;
import tools.jackson.databind.ObjectMapper;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Cross-capability PostgreSQL composition test: canonical Tenancy identity and the
 * production Core Reliability JDBC outbox appender share the Events booking transaction.
 */
@Testcontainers(disabledWithoutDocker = true)
class TenancyBackedBookingIntegrationTest {
    private static final Instant NOW = Instant.parse("2026-11-01T10:00:00Z");
    private static final UUID TENANT_ID = UUID.fromString("7bde2e72-43c2-4f11-9b88-87c5db86c8d1");
    private static final String TENANT_CODE = "events-shop";

    @Container
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine");

    private static PGSimpleDataSource dataSource;
    private PostgresTenantRepository tenants;
    private TenantRepositoryUuidResolver resolver;
    private JdbcOutboxAppendPort outboxAppender;

    @BeforeAll
    static void createSchema() throws Exception {
        dataSource = new PGSimpleDataSource();
        dataSource.setURL(POSTGRES.getJdbcUrl());
        dataSource.setUser(POSTGRES.getUsername());
        dataSource.setPassword(POSTGRES.getPassword());

        applyResource("/db/migration/V1__tenancy_tenant.sql", true);
        applyResource("/db/migration/V1__events_ticket_inventory_and_booking.sql", true);
        applyResource("/db/migration/V2__verified_ticket_payment_evidence.sql", true);
        applyResource("/db/migration/V3__booking_audit_and_payment_reconciliation.sql", false);
        applyResource("/db/migration/V4__trusted_booking_transition_context.sql", false);

        // Minimal platform_outbox schema fixture for the exact INSERT contract used by
        // Core's JdbcOutboxAppender. The Events and Tenancy schemas above use their real migrations.
        try (Connection connection = dataSource.getConnection();
             var statement = connection.createStatement()) {
            statement.execute("""
                    CREATE TABLE platform_outbox (
                        entry_id UUID PRIMARY KEY,
                        event_id UUID NOT NULL UNIQUE,
                        tenant_id UUID NOT NULL,
                        event_type VARCHAR(200) NOT NULL,
                        payload JSONB NOT NULL,
                        created_at TIMESTAMPTZ NOT NULL,
                        available_at TIMESTAMPTZ NOT NULL,
                        attempts INTEGER NOT NULL DEFAULT 0,
                        published_at TIMESTAMPTZ,
                        locked_until TIMESTAMPTZ,
                        lease_token UUID,
                        last_error TEXT
                    )
                    """);
        }
    }

    private static void applyResource(String resource, boolean splitStatements) throws Exception {
        String sql;
        try (var input = TenancyBackedBookingIntegrationTest.class.getResourceAsStream(resource)) {
            if (input == null) throw new IllegalStateException("Migration resource missing: " + resource);
            sql = new String(input.readAllBytes(), StandardCharsets.UTF_8);
        }
        try (Connection connection = dataSource.getConnection();
             var statement = connection.createStatement()) {
            if (splitStatements) {
                for (String part : sql.split(";")) {
                    if (!part.isBlank()) statement.execute(part);
                }
            } else {
                statement.execute(sql);
            }
        }
    }

    @BeforeEach
    void reset() throws SQLException {
        try (Connection connection = dataSource.getConnection();
             var statement = connection.createStatement()) {
            statement.execute("TRUNCATE platform_outbox, event_ticket_idempotency, "
                    + "event_ticket_booking, event_ticket_inventory, event_ticket_booking_audit, "
                    + "event_ticket_payment_reconciliation CASCADE");
            statement.execute("TRUNCATE tenancy_tenant CASCADE");
        }
        tenants = new PostgresTenantRepository(dataSource);
        tenants.saveNew(Tenant.create(TenantId.of(TENANT_ID), TENANT_CODE, "Events Shop",
                null, AuditMeta.initial("integration-test", NOW)));
        resolver = new TenantRepositoryUuidResolver(tenants);

        var registry = new EventTypeRegistry()
                .register(TicketBookingLifecycleChanged.TYPE, TicketBookingLifecycleChanged.class);
        var serializer = new JsonEventSerializer(new ObjectMapper(), registry);
        outboxAppender = new JdbcOutboxAppender(serializer);
    }

    @Test
    void bookingOutboxUsesCanonicalTenantAndPersistsTypedJsonThroughCoreAppender() throws Exception {
        assertThat(resolver.preload(TENANT_CODE)).isEqualTo(TENANT_ID);
        var service = service(outboxAppender);

        var booking = hold(service, "canonical-tenant");

        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement("""
                     SELECT tenant_id, event_type, payload::text AS payload
                       FROM platform_outbox
                      WHERE payload -> 'payload' ->> 'bookingId' = ?
                     """)) {
            statement.setString(1, booking.bookingId().toString());
            try (var result = statement.executeQuery()) {
                assertThat(result.next()).isTrue();
                assertThat(result.getObject("tenant_id", UUID.class)).isEqualTo(TENANT_ID);
                assertThat(result.getString("event_type")).isEqualTo(TicketBookingLifecycleChanged.TYPE);
                assertThat(result.getString("payload")).contains(booking.bookingId().toString())
                        .contains(TicketBookingLifecycleChanged.TYPE);
                assertThat(result.next()).isFalse();
            }
        }
    }

    @Test
    void coreOutboxInsertFailureRollsBackBookingAndIdempotencyInSameTransaction() throws Exception {
        resolver.preload(TENANT_CODE);
        JdbcOutboxAppendPort failAfterRealInsert = (connection, entries) -> {
            outboxAppender.append(connection, entries);
            throw new SQLException("injected failure after production outbox insert");
        };
        var service = service(failAfterRealInsert);

        assertThatThrownBy(() -> hold(service, "atomic-rollback"))
                .isInstanceOf(TicketBookingException.class);

        try (Connection connection = dataSource.getConnection();
             var statement = connection.createStatement();
             var result = statement.executeQuery("""
                     SELECT (SELECT count(*) FROM event_ticket_booking) AS bookings,
                            (SELECT count(*) FROM event_ticket_idempotency) AS idempotency,
                            (SELECT count(*) FROM platform_outbox) AS outbox
                     """)) {
            assertThat(result.next()).isTrue();
            assertThat(result.getInt("bookings")).isZero();
            assertThat(result.getInt("idempotency")).isZero();
            assertThat(result.getInt("outbox")).isZero();
        }
    }

    @Test
    void missingTenantPreloadFailsClosedAndRollsBackBookingAndIdempotency() throws Exception {
        var service = service(outboxAppender);

        assertThatThrownBy(() -> hold(service, "missing-preload"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("not preloaded");

        try (Connection connection = dataSource.getConnection();
             var statement = connection.createStatement();
             var result = statement.executeQuery("""
                     SELECT (SELECT count(*) FROM event_ticket_booking) AS bookings,
                            (SELECT count(*) FROM event_ticket_idempotency) AS idempotency,
                            (SELECT count(*) FROM platform_outbox) AS outbox
                     """)) {
            assertThat(result.next()).isTrue();
            assertThat(result.getInt("bookings")).isZero();
            assertThat(result.getInt("idempotency")).isZero();
            assertThat(result.getInt("outbox")).isZero();
        }
    }

    private TicketBookingService service(JdbcOutboxAppendPort outbox) {
        var store = new PgTicketBookingStore(dataSource, outbox, resolver);
        return new TicketBookingService(store, Clock.fixed(NOW, ZoneOffset.UTC), Duration.ofMinutes(10),
                (booking, reference) -> new VerifiedPayment(booking.tenantId(), booking.bookingId(),
                        "TEST_PROVIDER", reference, "verification-" + reference,
                        booking.totalAmount(), booking.currency(), NOW));
    }

    private BookingSnapshot hold(TicketBookingService service, String key) {
        service.createInventory(new Inventory(TENANT_CODE, "event-01", "general",
                "IDR", new BigDecimal("125000.00"), 5, 4));
        return service.hold(new TicketBookingService.HoldRequest(TENANT_CODE, "actor-test", "corr-" + key,
                key, "event-01", "general", "WEB", 1, new BigDecimal("125000.00"), "IDR"));
    }
}
