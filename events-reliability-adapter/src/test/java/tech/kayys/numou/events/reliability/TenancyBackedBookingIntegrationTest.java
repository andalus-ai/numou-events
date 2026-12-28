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
import tech.kayys.numou.reliability.outbox.OutboxEntry;
import tech.kayys.numou.reliability.spi.port.JdbcOutboxAppendPort;
import tech.kayys.numou.tenancy.adapter.postgres.PostgresTenantRepository;
import tech.kayys.numou.tenancy.domain.tenant.Tenant;

import javax.sql.DataSource;
import java.io.IOException;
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
 * Cross-capability composition test: the real Tenancy PostgreSQL repository
 * resolves the canonical tenant UUID used by the Events booking/outbox transaction.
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

        try (Connection connection = dataSource.getConnection();
             var statement = connection.createStatement()) {
            statement.execute("""
                    CREATE TABLE event_ticket_outbox_test (
                        entry_id UUID PRIMARY KEY,
                        event_id UUID NOT NULL,
                        payload_event_id UUID NOT NULL,
                        tenant_id UUID NOT NULL,
                        event_type VARCHAR(200) NOT NULL,
                        booking_id UUID NOT NULL,
                        occurred_at TIMESTAMPTZ NOT NULL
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
            statement.execute("TRUNCATE event_ticket_outbox_test, event_ticket_idempotency, "
                    + "event_ticket_booking, event_ticket_inventory, event_ticket_booking_audit, "
                    + "event_ticket_payment_reconciliation CASCADE");
            statement.execute("TRUNCATE tenancy_tenant CASCADE");
        }
        tenants = new PostgresTenantRepository(dataSource);
        tenants.saveNew(Tenant.create(TenantId.of(TENANT_ID), TENANT_CODE, "Events Shop",
                null, AuditMeta.initial("integration-test", NOW)));
        resolver = new TenantRepositoryUuidResolver(tenants);
    }

    @Test
    void bookingOutboxUsesCanonicalUuidFromPostgresTenancyRepository() throws Exception {
        assertThat(resolver.preload(TENANT_CODE)).isEqualTo(TENANT_ID);
        var appender = new RecordingOutboxAppender(false);
        var service = service(appender);

        var booking = hold(service, "canonical-tenant");

        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(
                     "SELECT tenant_id, event_type, booking_id FROM event_ticket_outbox_test WHERE booking_id = ?")) {
            statement.setObject(1, booking.bookingId());
            try (var result = statement.executeQuery()) {
                assertThat(result.next()).isTrue();
                assertThat(result.getObject("tenant_id", UUID.class)).isEqualTo(TENANT_ID);
                assertThat(result.getString("event_type")).isEqualTo(TicketBookingLifecycleChanged.TYPE);
                assertThat(result.getObject("booking_id", UUID.class)).isEqualTo(booking.bookingId());
                assertThat(result.next()).isFalse();
            }
        }
    }

    @Test
    void outboxFailureRollsBackBookingAndIdempotencyWithRealTenantResolver() throws Exception {
        resolver.preload(TENANT_CODE);
        var service = service(new RecordingOutboxAppender(true));

        assertThatThrownBy(() -> hold(service, "atomic-rollback"))
                .isInstanceOf(TicketBookingException.class)
                .hasMessageContaining("Unable to create ticket booking hold");

        try (Connection connection = dataSource.getConnection();
             var statement = connection.createStatement();
             var result = statement.executeQuery("""
                     SELECT (SELECT count(*) FROM event_ticket_booking) AS bookings,
                            (SELECT count(*) FROM event_ticket_idempotency) AS idempotency,
                            (SELECT count(*) FROM event_ticket_outbox_test) AS outbox
                     """)) {
            assertThat(result.next()).isTrue();
            assertThat(result.getInt("bookings")).isZero();
            assertThat(result.getInt("idempotency")).isZero();
            assertThat(result.getInt("outbox")).isZero();
        }
    }

    @Test
    void missingPreloadFailsClosedAndRollsBackBookingAndIdempotency() throws Exception {
        var service = service(new RecordingOutboxAppender(false));

        assertThatThrownBy(() -> hold(service, "missing-preload"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("not preloaded");

        try (Connection connection = dataSource.getConnection();
             var statement = connection.createStatement();
             var result = statement.executeQuery("""
                     SELECT (SELECT count(*) FROM event_ticket_booking) AS bookings,
                            (SELECT count(*) FROM event_ticket_idempotency) AS idempotency
                     """)) {
            assertThat(result.next()).isTrue();
            assertThat(result.getInt("bookings")).isZero();
            assertThat(result.getInt("idempotency")).isZero();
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

    private static final class RecordingOutboxAppender implements JdbcOutboxAppendPort {
        private final boolean failAfterInsert;

        private RecordingOutboxAppender(boolean failAfterInsert) {
            this.failAfterInsert = failAfterInsert;
        }

        @Override
        public void append(Connection connection, List<OutboxEntry> entries) throws SQLException {
            try (PreparedStatement statement = connection.prepareStatement("""
                    INSERT INTO event_ticket_outbox_test
                        (entry_id, event_id, payload_event_id, tenant_id, event_type, booking_id, occurred_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """)) {
                for (OutboxEntry entry : entries) {
                    var metadata = entry.envelope().metadata();
                    var event = (TicketBookingLifecycleChanged) entry.envelope().payload();
                    statement.setObject(1, entry.entryId());
                    statement.setObject(2, metadata.eventId().value());
                    statement.setObject(3, event.eventId());
                    statement.setObject(4, metadata.tenantId());
                    statement.setString(5, entry.envelope().eventType());
                    statement.setObject(6, event.bookingId());
                    statement.setTimestamp(7, java.sql.Timestamp.from(event.occurredAt()));
                    statement.executeUpdate();
                }
            }
            if (failAfterInsert) throw new SQLException("injected outbox append failure");
        }
    }
}
