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
import tech.kayys.numou.events.spi.TicketBookingStore.Inventory;
import tech.kayys.numou.events.spi.TenantUuidPreloader;
import tech.kayys.numou.events.spi.VerifiedPayment;
import tech.kayys.numou.foundation.domain.audit.AuditMeta;
import tech.kayys.numou.foundation.domain.tenant.TenantId;
import tech.kayys.numou.reliability.outbox.OutboxEntry;
import tech.kayys.numou.reliability.spi.port.JdbcOutboxAppendPort;
import tech.kayys.numou.tenancy.adapter.postgres.PostgresTenantRepository;
import tech.kayys.numou.tenancy.domain.tenant.Tenant;

import javax.sql.DataSource;
import java.io.InputStream;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.Statement;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Verifies the real Tenancy PostgreSQL repository -> Events preload SPI ->
 * booking transaction -> lifecycle outbox composition against one PostgreSQL database.
 */
@Testcontainers(disabledWithoutDocker = true)
class EventsTenancyPostgresCompositionTest {
    private static final Instant NOW = Instant.parse("2026-11-01T10:00:00Z");
    private static final UUID CANONICAL_TENANT_ID =
            UUID.fromString("33333333-3333-4333-8333-333333333333");

    @Container
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine");

    private static PGSimpleDataSource dataSource;
    private PostgresTenantRepository tenants;
    private TenantRepositoryUuidResolver tenantResolver;
    private TenantUuidPreloader tenantPreloader;
    private PgTicketBookingStore store;
    private TicketBookingService service;

    @BeforeAll
    static void createSchema() throws Exception {
        dataSource = new PGSimpleDataSource();
        dataSource.setURL(POSTGRES.getJdbcUrl());
        dataSource.setUser(POSTGRES.getUsername());
        dataSource.setPassword(POSTGRES.getPassword());

        executeResource("/db/migration/V1__tenancy_tenant.sql", false);
        executeResource("/db/migration/V1__events_ticket_inventory_and_booking.sql", false);
        executeResource("/db/migration/V2__verified_ticket_payment_evidence.sql", false);
        executeResource("/db/migration/V3__booking_audit_and_payment_reconciliation.sql", true);
        executeResource("/db/migration/V4__trusted_booking_transition_context.sql", true);

        try (Connection connection = dataSource.getConnection(); Statement statement = connection.createStatement()) {
            statement.execute("""
                    CREATE TABLE event_ticket_outbox_test (
                        entry_id UUID PRIMARY KEY,
                        event_id UUID NOT NULL,
                        payload_event_id UUID NOT NULL,
                        tenant_id UUID NOT NULL,
                        event_type VARCHAR(200) NOT NULL,
                        booking_id UUID NOT NULL,
                        previous_status VARCHAR(16),
                        new_status VARCHAR(16) NOT NULL,
                        actor_id VARCHAR(200) NOT NULL,
                        correlation_id VARCHAR(200) NOT NULL,
                        occurred_at TIMESTAMPTZ NOT NULL
                    )
                    """);
        }
    }

    @BeforeEach
    void setUp() throws Exception {
        try (Connection connection = dataSource.getConnection(); Statement statement = connection.createStatement()) {
            statement.execute("""
                    TRUNCATE event_ticket_outbox_test, event_ticket_idempotency, event_ticket_booking,
                             event_ticket_inventory, tenancy_tenant CASCADE
                    """);
        }
        tenants = new PostgresTenantRepository(dataSource);
        tenantResolver = new TenantRepositoryUuidResolver(tenants);
        tenantPreloader = tenantResolver;
        store = new PgTicketBookingStore(dataSource, new JdbcTestOutboxAppender(), tenantResolver);
        service = new TicketBookingService(store, Clock.fixed(NOW, ZoneOffset.UTC), Duration.ofMinutes(10),
                (booking, reference) -> new VerifiedPayment(booking.tenantId(), booking.bookingId(),
                        "TEST_PROVIDER", reference, "verification-" + reference,
                        booking.totalAmount(), booking.currency(), NOW));
    }

    @Test
    void preloadsCanonicalTenantIdentityAndPersistsItInTheLifecycleOutbox() throws Exception {
        tenants.saveNew(Tenant.create(TenantId.of(CANONICAL_TENANT_ID), "acme", "Acme",
                null, AuditMeta.initial("bootstrap", NOW)));

        assertThat(tenantPreloader.preload("acme")).isEqualTo(CANONICAL_TENANT_ID);
        service.createInventory(inventory("acme"));
        var booking = service.hold(request("acme", "booking-valid"));

        assertThat(store.findBooking("acme", booking.bookingId()).status()).isEqualTo("HELD");
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement("""
                     SELECT tenant_id, event_type, new_status
                     FROM event_ticket_outbox_test WHERE booking_id = ?
                     """)) {
            statement.setObject(1, booking.bookingId());
            try (var result = statement.executeQuery()) {
                assertThat(result.next()).isTrue();
                assertThat(result.getObject("tenant_id", UUID.class)).isEqualTo(CANONICAL_TENANT_ID);
                assertThat(result.getString("event_type")).isEqualTo("events.ticket-booking.lifecycle-changed");
                assertThat(result.getString("new_status")).isEqualTo("HELD");
                assertThat(result.next()).isFalse();
            }
        }
    }

    @Test
    void missingPreloadFailsClosedAndRollsBackBookingIdempotencyAndOutbox() throws Exception {
        service.createInventory(inventory("acme"));

        assertThatThrownBy(() -> service.hold(request("acme", "booking-unpreloaded")))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("not preloaded");

        try (Connection connection = dataSource.getConnection();
             Statement statement = connection.createStatement();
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
    void unknownTenantCodeFailsDuringAuthoritativePreload() {
        assertThatThrownBy(() -> tenantPreloader.preload("unknown"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Unknown Numou tenant code");
    }

    private static Inventory inventory(String tenantCode) {
        return new Inventory(tenantCode, "event-1", "general", "IDR",
                new BigDecimal("125000.00"), 10, 4);
    }

    private static TicketBookingService.HoldRequest request(String tenantCode, String key) {
        return new TicketBookingService.HoldRequest(tenantCode, "actor-1", "correlation-1", key,
                "event-1", "general", "WEB", 1, new BigDecimal("125000.00"), "IDR");
    }

    private static void executeResource(String path, boolean wholeScript) throws Exception {
        try (InputStream input = EventsTenancyPostgresCompositionTest.class.getResourceAsStream(path)) {
            if (input == null) throw new IllegalStateException("migration resource missing: " + path);
            String sql = new String(input.readAllBytes(), StandardCharsets.UTF_8);
            try (Connection connection = dataSource.getConnection(); Statement statement = connection.createStatement()) {
                if (wholeScript) {
                    statement.execute(sql);
                } else {
                    for (String command : sql.split(";")) {
                        if (!command.isBlank()) statement.execute(command);
                    }
                }
            }
        }
    }

    private static final class JdbcTestOutboxAppender implements JdbcOutboxAppendPort {
        @Override
        public void append(Connection connection, List<OutboxEntry> entries) throws java.sql.SQLException {
            try (PreparedStatement statement = connection.prepareStatement("""
                    INSERT INTO event_ticket_outbox_test
                        (entry_id, event_id, payload_event_id, tenant_id, event_type, booking_id,
                         previous_status, new_status, actor_id, correlation_id, occurred_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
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
                    statement.setString(7, event.previousStatus());
                    statement.setString(8, event.newStatus());
                    statement.setString(9, metadata.actorId());
                    statement.setString(10, metadata.correlationId().value());
                    statement.setTimestamp(11, java.sql.Timestamp.from(event.occurredAt()));
                    statement.executeUpdate();
                }
            }
        }
    }
}
