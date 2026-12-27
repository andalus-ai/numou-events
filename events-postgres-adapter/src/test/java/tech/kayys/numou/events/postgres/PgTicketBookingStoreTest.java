package tech.kayys.numou.events.postgres;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.concurrent.Callable;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import tech.kayys.numou.events.application.TicketBookingService;
import tech.kayys.numou.events.spi.BookingTransitionContext;
import tech.kayys.numou.events.spi.TicketBookingException;
import tech.kayys.numou.events.spi.TicketBookingStore.Inventory;
import tech.kayys.numou.events.spi.TicketBookingStore.BookingSnapshot;
import tech.kayys.numou.events.spi.VerifiedPayment;
import tech.kayys.numou.events.domain.TicketBookingLifecycleChanged;
import tech.kayys.numou.reliability.outbox.OutboxEntry;
import tech.kayys.numou.reliability.spi.port.JdbcOutboxAppendPort;

@Testcontainers(disabledWithoutDocker = true)
class PgTicketBookingStoreTest {
    private static final Instant NOW = Instant.parse("2026-11-01T10:00:00Z");
    private static final UUID TENANT_A_UUID = UUID.fromString("11111111-1111-4111-8111-111111111111");
    private static final UUID TENANT_B_UUID = UUID.fromString("22222222-2222-4222-8222-222222222222");
    private static final Map<String, UUID> AUTHORITATIVE_TENANT_IDS = Map.of(
            "tenant-a", TENANT_A_UUID,
            "tenant-b", TENANT_B_UUID);

    @Container
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine");

    private static PGSimpleDataSource dataSource;
    private PgTicketBookingStore store;
    private TicketBookingService service;
    private TestOutboxAppender outbox;

    @BeforeAll
    static void createSchema() throws IOException, java.sql.SQLException {
        dataSource = new PGSimpleDataSource();
        dataSource.setURL(POSTGRES.getJdbcUrl());
        dataSource.setUser(POSTGRES.getUsername());
        dataSource.setPassword(POSTGRES.getPassword());
        String migration;
        try (var stream = PgTicketBookingStoreTest.class.getResourceAsStream(
                "/db/migration/V1__events_ticket_inventory_and_booking.sql")) {
            if (stream == null) throw new IllegalStateException("ticketing migration resource is missing");
            migration = new String(stream.readAllBytes(), StandardCharsets.UTF_8);
        }
        try (var connection = dataSource.getConnection(); var statement = connection.createStatement()) {
            for (String sql : migration.split(";")) if (!sql.isBlank()) statement.execute(sql);
            try (var v2 = PgTicketBookingStoreTest.class.getResourceAsStream(
                    "/db/migration/V2__verified_ticket_payment_evidence.sql")) {
                if (v2 == null) throw new IllegalStateException("verified payment migration resource is missing");
                String migrationV2 = new String(v2.readAllBytes(), StandardCharsets.UTF_8);
                for (String sql : migrationV2.split(";")) if (!sql.isBlank()) statement.execute(sql);
            }
            try (var v3 = PgTicketBookingStoreTest.class.getResourceAsStream(
                    "/db/migration/V3__booking_audit_and_payment_reconciliation.sql")) {
                if (v3 == null) throw new IllegalStateException("booking audit migration resource is missing");
                // Execute as one PostgreSQL script: PL/pgSQL function bodies contain semicolons.
                statement.execute(new String(v3.readAllBytes(), StandardCharsets.UTF_8));
            }
            try (var v4 = PgTicketBookingStoreTest.class.getResourceAsStream(
                    "/db/migration/V4__trusted_booking_transition_context.sql")) {
                if (v4 == null) throw new IllegalStateException("trusted transition context migration resource is missing");
                statement.execute(new String(v4.readAllBytes(), StandardCharsets.UTF_8));
            }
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
    void reset() throws java.sql.SQLException {
        try (var c = dataSource.getConnection(); var s = c.createStatement()) {
            s.execute("TRUNCATE event_ticket_outbox_test, event_ticket_idempotency, event_ticket_booking, event_ticket_inventory CASCADE");
        }
        outbox = new TestOutboxAppender(false);
        store = newStore(outbox);
        service = service(store, NOW, Duration.ofMinutes(10));
    }

    @Test
    void bookingCreationAndReleaseAppendTenantScopedLifecycleEvents() throws Exception {
        inventory("tenant-a", "event-a", "general", 3);
        var held = service.hold(request("tenant-a", "event-a", "general", "outbox-lifecycle", 1));

        assertOutboxEvent(held.bookingId(), "HELD", null, "actor-1", "correlation-1");
        service.release("tenant-a", held.bookingId(), transitionContext("customer cancellation"));
        assertOutboxEvent(held.bookingId(), "RELEASED", "HELD", "actor-release", "correlation-release");

        try (var c = dataSource.getConnection(); var s = c.prepareStatement(
                "SELECT count(*) FROM event_ticket_outbox_test WHERE booking_id = ?")) {
            s.setObject(1, held.bookingId());
            try (var r = s.executeQuery()) {
                r.next();
                assertThat(r.getInt(1)).isEqualTo(2);
            }
        }
    }

    @Test
    void confirmationOutboxFailureRollsBackBookingAndInventoryAccounting() throws Exception {
        inventory("tenant-a", "event-a", "general", 2);
        var held = service.hold(request("tenant-a", "event-a", "general", "confirm-outbox-failure", 1));
        var failingService = service(newStore(new TestOutboxAppender(true)), NOW, Duration.ofMinutes(10));

        assertThatThrownBy(() -> failingService.confirm("tenant-a", held.bookingId(),
                "verified-payment-fails-outbox", paymentContext()))
                .isInstanceOf(TicketBookingException.class)
                .hasMessageContaining("Unable to confirm ticket booking");

        assertThat(store.findBooking("tenant-a", held.bookingId()).status()).isEqualTo("HELD");
        try (var c = dataSource.getConnection(); var s = c.prepareStatement("""
                SELECT sold_quantity FROM event_ticket_inventory
                WHERE tenant_id = 'tenant-a' AND event_id = 'event-a' AND product_id = 'general'
                """); var r = s.executeQuery()) {
            assertThat(r.next()).isTrue();
            assertThat(r.getInt(1)).isZero();
        }
        assertThat(outboxCount(held.bookingId())).isEqualTo(1);
    }

    @Test
    void outboxAppendFailureRollsBackBookingAndIdempotencyTogether() throws Exception {
        inventory("tenant-a", "event-a", "general", 2);
        var failingService = service(newStore(new TestOutboxAppender(true)), NOW, Duration.ofMinutes(10));

        assertThatThrownBy(() -> failingService.hold(request("tenant-a", "event-a", "general", "outbox-failure", 1)))
                .isInstanceOf(TicketBookingException.class)
                .hasMessageContaining("Unable to create ticket booking hold");

        try (var c = dataSource.getConnection(); var s = c.createStatement();
             var r = s.executeQuery("SELECT (SELECT count(*) FROM event_ticket_booking) AS bookings, "
                     + "(SELECT count(*) FROM event_ticket_idempotency) AS idempotency, "
                     + "(SELECT count(*) FROM event_ticket_outbox_test) AS outbox")) {
            r.next();
            assertThat(r.getInt("bookings")).isZero();
            assertThat(r.getInt("idempotency")).isZero();
            assertThat(r.getInt("outbox")).isZero();
        }
    }

    private int outboxCount(UUID bookingId) throws Exception {
        try (var c = dataSource.getConnection(); var s = c.prepareStatement(
                "SELECT count(*) FROM event_ticket_outbox_test WHERE booking_id = ?")) {
            s.setObject(1, bookingId);
            try (var r = s.executeQuery()) { r.next(); return r.getInt(1); }
        }
    }

    private void assertOutboxEvent(UUID bookingId, String newStatus, String previousStatus,
                                   String actorId, String correlationId) throws Exception {
        try (var c = dataSource.getConnection(); var s = c.prepareStatement("""
                SELECT event_id, payload_event_id, tenant_id, event_type, previous_status, new_status, actor_id, correlation_id
                FROM event_ticket_outbox_test WHERE booking_id = ? AND new_status = ?
                """)) {
            s.setObject(1, bookingId);
            s.setString(2, newStatus);
            try (var r = s.executeQuery()) {
                assertThat(r.next()).isTrue();
                assertThat(r.getObject("event_id", UUID.class)).isEqualTo(r.getObject("payload_event_id", UUID.class));
                assertThat(r.getObject("tenant_id", UUID.class)).isEqualTo(TENANT_A_UUID);
                assertThat(r.getString("event_type")).isEqualTo(TicketBookingLifecycleChanged.TYPE);
                assertThat(r.getString("previous_status")).isEqualTo(previousStatus);
                assertThat(r.getString("new_status")).isEqualTo(newStatus);
                assertThat(r.getString("actor_id")).isEqualTo(actorId);
                assertThat(r.getString("correlation_id")).isEqualTo(correlationId);
            }
        }
    }

    @Test
    void unresolvedTenantKeyFailsClosedAndRollsBackBookingAndIdempotency() throws Exception {
        inventory("tenant-unknown", "event-unknown", "general", 2);

        assertThatThrownBy(() -> service.hold(request(
                "tenant-unknown", "event-unknown", "general", "unknown-tenant-key", 1)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("authoritative tenancy mapping");

        try (var c = dataSource.getConnection(); var s = c.createStatement()) {
            try (var bookings = s.executeQuery(
                    "SELECT count(*) FROM event_ticket_booking WHERE tenant_id = 'tenant-unknown'")) {
                assertThat(bookings.next()).isTrue();
                assertThat(bookings.getLong(1)).isZero();
            }
            try (var idempotency = s.executeQuery(
                    "SELECT count(*) FROM event_ticket_idempotency WHERE tenant_id = 'tenant-unknown'")) {
                assertThat(idempotency.next()).isTrue();
                assertThat(idempotency.getLong(1)).isZero();
            }
            try (var outboxRows = s.executeQuery("SELECT count(*) FROM event_ticket_outbox_test")) {
                assertThat(outboxRows.next()).isTrue();
                assertThat(outboxRows.getLong(1)).isZero();
            }
        }
    }

    @Test
    void sameTenantKeyAndSameRequestReturnOriginalBooking() {
        inventory("tenant-a", "event-a", "general", 3);
        var request = request("tenant-a", "event-a", "general", "same-key", 2);
        var first = service.hold(request);
        var replay = service.hold(request);

        assertThat(replay.bookingId()).isEqualTo(first.bookingId());
        assertThat(replay.status()).isEqualTo("HELD");
        assertThat(replay.totalAmount()).isEqualByComparingTo("250000.00");
    }

    @Test
    void bookingUsesPublishedInventoryPriceInsteadOfCallerSuppliedPrice() {
        inventory("tenant-a", "event-a", "general", 3);
        var request = request("tenant-a", "event-a", "general", "authoritative-price", 2);
        var forgedPrice = new TicketBookingService.HoldRequest("tenant-a", "actor-1", "correlation-1",
                "authoritative-price", "event-a", "general", "WEB", 2,
                new BigDecimal("1.00"), "USD");

        var booking = service.hold(forgedPrice);

        assertThat(booking.unitPrice()).isEqualByComparingTo("125000.00");
        assertThat(booking.totalAmount()).isEqualByComparingTo("250000.00");
        assertThat(service.hold(request).bookingId()).isEqualTo(booking.bookingId());
    }

    @Test
    void idempotencyKeyCannotBeReusedForChangedPayload() {
        inventory("tenant-a", "event-a", "general", 5);
        service.hold(request("tenant-a", "event-a", "general", "same-key", 1));

        assertThatThrownBy(() -> service.hold(request("tenant-a", "event-a", "general", "same-key", 2)))
                .isInstanceOf(TicketBookingException.class)
                .hasMessageContaining("different booking request");
    }

    @Test
    void concurrentHoldsCannotOversellCapacity() throws Exception {
        inventory("tenant-a", "event-a", "general", 1);
        var pool = Executors.newFixedThreadPool(2);
        try {
            Callable<Boolean> one = () -> attemptHold(request("tenant-a", "event-a", "general", "key-a", 1));
            Callable<Boolean> two = () -> attemptHold(request("tenant-a", "event-a", "general", "key-b", 1));
            var a = pool.submit(one);
            var b = pool.submit(two);
            assertThat((int) (a.get(15, TimeUnit.SECONDS) ? 1 : 0)
                    + (int) (b.get(15, TimeUnit.SECONDS) ? 1 : 0)).isEqualTo(1);
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void tenantIdentityScopesInventoryAndIdempotency() {
        inventory("tenant-a", "event-a", "general", 1);
        inventory("tenant-b", "event-a", "general", 1);
        var a = service.hold(request("tenant-a", "event-a", "general", "same-key", 1));
        var b = service.hold(request("tenant-b", "event-a", "general", "same-key", 1));
        assertThat(a.bookingId()).isNotEqualTo(b.bookingId());
        assertThat(a.tenantId()).isEqualTo("tenant-a");
        assertThat(b.tenantId()).isEqualTo("tenant-b");
    }

    @Test
    void confirmationConsumesInventoryOnceAndSamePaymentReplayIsSafe() {
        inventory("tenant-a", "event-a", "general", 2);
        var held = service.hold(request("tenant-a", "event-a", "general", "key-1", 2));
        var confirmed = service.confirm("tenant-a", held.bookingId(), "verified-payment-1", paymentContext());
        assertOutboxEvent(held.bookingId(), "CONFIRMED", "HELD", "actor-payment", "correlation-payment");
        var replay = service.confirm("tenant-a", held.bookingId(), "verified-payment-1", paymentContext());

        assertThat(confirmed.status()).isEqualTo("CONFIRMED");
        assertThat(replay.status()).isEqualTo("CONFIRMED");
        assertThat(replay.paymentReference()).isEqualTo("verified-payment-1");
        try (var c = dataSource.getConnection(); var s = c.prepareStatement("""
                SELECT actor_id, correlation_id, transition_source, reason
                FROM event_ticket_booking_audit
                WHERE tenant_id = ? AND booking_id = ? AND new_status = 'CONFIRMED'
                """)) {
            s.setString(1, "tenant-a");
            s.setObject(2, held.bookingId());
            try (var r = s.executeQuery()) {
                assertThat(r.next()).isTrue();
                assertThat(r.getString("actor_id")).isEqualTo("actor-payment");
                assertThat(r.getString("correlation_id")).isEqualTo("correlation-payment");
                assertThat(r.getString("transition_source")).isEqualTo("PAYMENT_CONFIRMATION");
                assertThat(r.getString("reason")).isEqualTo("payment_verified");
            }
        }
        assertThatThrownBy(() -> service.hold(request("tenant-a", "event-a", "general", "key-2", 1)))
                .isInstanceOf(TicketBookingException.class)
                .hasMessageContaining("insufficient");
    }

    @Test
    void verifiedPaymentMustMatchBookingAmountAndCurrency() {
        inventory("tenant-a", "event-a", "general", 2);
        var held = service.hold(request("tenant-a", "event-a", "general", "key-mismatch", 1));
        var badVerifier = new TicketBookingService(store, Clock.fixed(NOW, ZoneOffset.UTC),
                Duration.ofMinutes(10), (booking, reference) -> new VerifiedPayment(
                        booking.tenantId(), booking.bookingId(), "TEST_PROVIDER", reference,
                        "bad-verification", new BigDecimal("1.00"), "USD", NOW));

        assertThatThrownBy(() -> badVerifier.confirm("tenant-a", held.bookingId(), "payment-wrong-amount", paymentContext()))
                .isInstanceOf(TicketBookingException.class)
                .hasMessageContaining("does not match booking");
        assertThat(service.hold(request("tenant-a", "event-a", "general", "key-mismatch", 1)).status())
                .isEqualTo("HELD");
    }

    @Test
    void providerPaymentReferenceCannotConfirmTwoBookings() {
        inventory("tenant-a", "event-a", "general", 3);
        var first = service.hold(request("tenant-a", "event-a", "general", "key-first", 1));
        var second = service.hold(request("tenant-a", "event-a", "general", "key-second", 1));

        service.confirm("tenant-a", first.bookingId(), "provider-transaction-unique", paymentContext());

        assertThatThrownBy(() -> service.confirm("tenant-a", second.bookingId(), "provider-transaction-unique", paymentContext()))
                .isInstanceOf(TicketBookingException.class)
                .hasMessageContaining("already been applied");
        assertThat(service.hold(request("tenant-a", "event-a", "general", "key-second", 1)).status())
                .isEqualTo("HELD");
    }

    @Test
    void latePaymentCannotConfirmExpiredHold() {
        inventory("tenant-a", "event-a", "general", 2);
        var held = service.hold(request("tenant-a", "event-a", "general", "key-1", 1));

        assertThatThrownBy(() -> store.confirm(payment(held, "verified-payment-late"), paymentContext(),
                held.expiresAt()))
                .isInstanceOf(TicketBookingException.class)
                .hasMessageContaining("expired");
        assertThat(service.hold(request("tenant-a", "event-a", "general", "key-1", 1)).status())
                .isEqualTo("EXPIRED");
    }

    @Test
    void concurrentConfirmAndReleaseUseConsistentLockOrderAndHaveSingleWinner() throws Exception {
        inventory("tenant-a", "event-a", "general", 2);
        var held = service.hold(request("tenant-a", "event-a", "general", "key-race", 1));
        var pool = Executors.newFixedThreadPool(2);
        try {
            var confirm = pool.submit(() -> attemptTransition(() ->
                    store.confirm(payment(held, "verified-payment-race"), paymentContext(), NOW)));
            var release = pool.submit(() -> attemptTransition(() ->
                    store.release("tenant-a", held.bookingId(), transitionContext("customer cancellation"), NOW)));

            boolean confirmWon = confirm.get(15, TimeUnit.SECONDS);
            boolean releaseWon = release.get(15, TimeUnit.SECONDS);

            assertThat((confirmWon ? 1 : 0) + (releaseWon ? 1 : 0)).isEqualTo(1);
            var finalBooking = service.hold(request("tenant-a", "event-a", "general", "key-race", 1));
            assertThat(finalBooking.status()).isIn("CONFIRMED", "RELEASED");
            assertThat(finalBooking.status().equals("CONFIRMED")).isEqualTo(confirmWon);
        } finally {
            pool.shutdownNow();
        }
    }


    @Test
    void lateVerifiedPaymentIsRecordedForReconciliationWithoutReopeningBooking() throws Exception {
        inventory("tenant-a", "event-a", "general", 2);
        var held = service.hold(request("tenant-a", "event-a", "general", "key-late", 1));
        Instant lateAt = held.expiresAt().plusSeconds(30);
        var lateService = new TicketBookingService(store, Clock.fixed(lateAt, ZoneOffset.UTC),
                Duration.ofMinutes(10), (booking, reference) -> new VerifiedPayment(
                        booking.tenantId(), booking.bookingId(), "TEST_PROVIDER", reference,
                        "late-verification", booking.totalAmount(), booking.currency(), lateAt));

        assertThatThrownBy(() -> lateService.confirm("tenant-a", held.bookingId(), "late-provider-ref", paymentContext()))
                .isInstanceOf(TicketBookingException.class)
                .satisfies(error -> assertThat(((TicketBookingException) error).code())
                        .isEqualTo(TicketBookingException.Code.PAYMENT_RECONCILIATION_REQUIRED));
        assertThat(store.findBooking("tenant-a", held.bookingId()).status()).isEqualTo("EXPIRED");
        try (var c = dataSource.getConnection(); var s = c.prepareStatement("""
                SELECT actor_id, correlation_id, transition_source, reason
                FROM event_ticket_booking_audit WHERE tenant_id = ? AND booking_id = ?
                  AND new_status = 'EXPIRED'
                """)) {
            s.setString(1, "tenant-a");
            s.setObject(2, held.bookingId());
            try (var r = s.executeQuery()) {
                assertThat(r.next()).isTrue();
                assertThat(r.getString("actor_id")).isEqualTo("service:events-booking-maintenance");
                assertThat(r.getString("correlation_id")).isEqualTo("correlation-payment");
                assertThat(r.getString("transition_source")).isEqualTo("SYSTEM_EXPIRY");
                assertThat(r.getString("reason")).isEqualTo("hold_expired");
            }
        }

        try (var c = dataSource.getConnection();
             var s = c.prepareStatement("""
                     SELECT status, reason, amount, currency
                     FROM event_ticket_payment_reconciliation
                     WHERE tenant_id = ? AND payment_provider = ? AND payment_reference = ?
                     """)) {
            s.setString(1, "tenant-a");
            s.setString(2, "TEST_PROVIDER");
            s.setString(3, "late-provider-ref");
            try (var r = s.executeQuery()) {
                assertThat(r.next()).isTrue();
                assertThat(r.getString("status")).isEqualTo("REQUIRES_REVIEW");
                assertThat(r.getString("reason")).isEqualTo("booking_expired");
                assertThat(r.getBigDecimal("amount")).isEqualByComparingTo(held.totalAmount());
                assertThat(r.getString("currency")).isEqualTo(held.currency());
            }
        }
    }

    @Test
    void expiryWorkerRecordsItsOwnTrustedActorAndCorrelation() throws Exception {
        inventory("tenant-a", "event-a", "general", 2);
        var held = service.hold(request("tenant-a", "event-a", "general", "key-expiry-worker", 1));
        var expiryContext = new BookingTransitionContext("service:events-expiry-worker", "expiry-run-17",
                BookingTransitionContext.Source.SYSTEM_EXPIRY, "scheduled_hold_expiry");

        int expired = store.expireDueHolds(held.expiresAt(), 100, expiryContext);

        assertThat(expired).isEqualTo(1);
        assertOutboxEvent(held.bookingId(), "EXPIRED", "HELD",
                "service:events-expiry-worker", "expiry-run-17");
        assertThat(store.findBooking("tenant-a", held.bookingId()).status()).isEqualTo("EXPIRED");
        try (var c = dataSource.getConnection(); var s = c.prepareStatement("""
                SELECT actor_id, correlation_id, transition_source, reason
                FROM event_ticket_booking_audit
                WHERE tenant_id = ? AND booking_id = ? AND new_status = 'EXPIRED'
                """)) {
            s.setString(1, "tenant-a");
            s.setObject(2, held.bookingId());
            try (var r = s.executeQuery()) {
                assertThat(r.next()).isTrue();
                assertThat(r.getString("actor_id")).isEqualTo("service:events-expiry-worker");
                assertThat(r.getString("correlation_id")).isEqualTo("expiry-run-17");
                assertThat(r.getString("transition_source")).isEqualTo("SYSTEM_EXPIRY");
                assertThat(r.getString("reason")).isEqualTo("scheduled_hold_expiry");
            }
        }
    }

    @Test
    void bookingStatusChangesAreRecordedInAppendOnlyAudit() throws Exception {
        inventory("tenant-a", "event-a", "general", 2);
        var held = service.hold(request("tenant-a", "event-a", "general", "key-audit", 1));
        service.release("tenant-a", held.bookingId(), transitionContext("customer requested cancellation"));
        assertThat(store.findBooking("tenant-a", held.bookingId()).actorId()).isEqualTo("actor-1");

        try (var c = dataSource.getConnection();
             var s = c.prepareStatement("""
                     SELECT previous_status, new_status, reason, actor_id, transition_source, correlation_id
                     FROM event_ticket_booking_audit
                     WHERE tenant_id = ? AND booking_id = ?
                     ORDER BY audit_id
                     """)) {
            s.setString(1, "tenant-a");
            s.setObject(2, held.bookingId());
            try (var r = s.executeQuery()) {
                assertThat(r.next()).isTrue();
                assertThat(r.getString("previous_status")).isNull();
                assertThat(r.getString("new_status")).isEqualTo("HELD");
                assertThat(r.getString("reason")).isEqualTo("booking_created");
                assertThat(r.getString("actor_id")).isEqualTo("actor-1");
                assertThat(r.getString("transition_source")).isEqualTo("BOOKING_REQUEST");
                assertThat(r.getString("correlation_id")).isEqualTo("correlation-1");
                assertThat(r.next()).isTrue();
                assertThat(r.getString("previous_status")).isEqualTo("HELD");
                assertThat(r.getString("new_status")).isEqualTo("RELEASED");
                assertThat(r.getString("reason")).isEqualTo("customer requested cancellation");
                assertThat(r.getString("actor_id")).isEqualTo("actor-release");
                assertThat(r.getString("correlation_id")).isEqualTo("correlation-release");
                assertThat(r.getString("transition_source")).isEqualTo("USER_COMMAND");
                assertThat(r.next()).isFalse();
            }
        }
        assertThatThrownBy(() -> {
            try (var c = dataSource.getConnection(); var s = c.prepareStatement("""
                    UPDATE event_ticket_booking_audit SET reason = 'tampered'
                    WHERE tenant_id = ? AND booking_id = ?
                    """)) {
                s.setString(1, "tenant-a");
                s.setObject(2, held.bookingId());
                s.executeUpdate();
            }
        }).isInstanceOf(java.sql.SQLException.class)
                .hasMessageContaining("append-only");
    }

    @Test
    void paymentReconciliationReferenceIsIdempotentButCannotBeRebound() {
        inventory("tenant-a", "event-a", "general", 3);
        var first = service.hold(request("tenant-a", "event-a", "general", "key-one", 1));
        var second = service.hold(request("tenant-a", "event-a", "general", "key-two", 1));
        store.release("tenant-a", first.bookingId(), transitionContext("payment arrived after release"), NOW);
        store.release("tenant-a", second.bookingId(), transitionContext("payment arrived after release"), NOW);
        VerifiedPayment firstPayment = payment(first, "reconciliation-duplicate");
        store.recordUnappliedPayment(firstPayment, "booking_released", NOW);
        store.recordUnappliedPayment(firstPayment, "booking_released", NOW.plusSeconds(1));

        assertThatThrownBy(() -> store.recordUnappliedPayment(
                payment(second, "reconciliation-duplicate"), "booking_released", NOW))
                .isInstanceOf(TicketBookingException.class)
                .hasMessageContaining("different reconciliation facts");
    }


    @Test
    void paymentReconciliationCanBeResolvedIdempotently() throws Exception {
        inventory("tenant-a", "event-a", "general", 2);
        var booking = service.hold(request("tenant-a", "event-a", "general", "key-resolve", 1));
        store.release("tenant-a", booking.bookingId(), transitionContext("payment arrived after release"), NOW);
        store.recordUnappliedPayment(payment(booking, "provider-ref-resolve"), "booking_released", NOW);

        store.resolvePaymentReconciliation("tenant-a", "TEST_PROVIDER", "provider-ref-resolve",
                "finance-case-42", "refund completed", NOW.plusSeconds(60));
        store.resolvePaymentReconciliation("tenant-a", "TEST_PROVIDER", "provider-ref-resolve",
                "finance-case-42", "refund completed", NOW.plusSeconds(120));

        try (var c = dataSource.getConnection();
             var s = c.prepareStatement("""
                     SELECT status, resolution_reference, resolution_reason
                     FROM event_ticket_payment_reconciliation
                     WHERE tenant_id = ? AND payment_provider = ? AND payment_reference = ?
                     """)) {
            s.setString(1, "tenant-a");
            s.setString(2, "TEST_PROVIDER");
            s.setString(3, "provider-ref-resolve");
            try (var r = s.executeQuery()) {
                assertThat(r.next()).isTrue();
                assertThat(r.getString("status")).isEqualTo("RESOLVED");
                assertThat(r.getString("resolution_reference")).isEqualTo("finance-case-42");
                assertThat(r.getString("resolution_reason")).isEqualTo("refund completed");
            }
        }
        assertThatThrownBy(() -> store.resolvePaymentReconciliation("tenant-a", "TEST_PROVIDER",
                "provider-ref-resolve", "different-case", "different decision", NOW.plusSeconds(180)))
                .isInstanceOf(TicketBookingException.class)
                .hasMessageContaining("already resolved differently");
    }

    private static BookingTransitionContext paymentContext() {
        return new BookingTransitionContext("actor-payment", "correlation-payment",
                BookingTransitionContext.Source.PAYMENT_CONFIRMATION, "payment_verified");
    }

    private static BookingTransitionContext transitionContext(String reason) {
        return new BookingTransitionContext("actor-release", "correlation-release",
                BookingTransitionContext.Source.USER_COMMAND, reason);
    }

    private boolean attemptTransition(Runnable transition) {
        try {
            transition.run();
            return true;
        } catch (TicketBookingException expected) {
            if (expected.code() != TicketBookingException.Code.INVALID_BOOKING_STATE) throw expected;
            return false;
        }
    }

    private static PgTicketBookingStore newStore(TestOutboxAppender appender) {
        return new PgTicketBookingStore(dataSource, appender, tenantId -> {
            UUID canonicalTenantId = AUTHORITATIVE_TENANT_IDS.get(tenantId);
            if (canonicalTenantId == null) {
                throw new IllegalArgumentException("tenant key is not present in the authoritative tenancy mapping");
            }
            return canonicalTenantId;
        });
    }

    private static final class TestOutboxAppender implements JdbcOutboxAppendPort {
        private final boolean failAfterInsert;

        private TestOutboxAppender(boolean failAfterInsert) {
            this.failAfterInsert = failAfterInsert;
        }

        @Override
        public void append(Connection connection, List<OutboxEntry> entries) throws SQLException {
            try (PreparedStatement statement = connection.prepareStatement("""
                    INSERT INTO event_ticket_outbox_test
                        (entry_id, event_id, payload_event_id, tenant_id, event_type, booking_id, previous_status,
                         new_status, actor_id, correlation_id, occurred_at)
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
            if (failAfterInsert) throw new SQLException("injected outbox append failure");
        }
    }

    private boolean attemptHold(TicketBookingService.HoldRequest request) {
        try {
            service.hold(request);
            return true;
        } catch (TicketBookingException expected) {
            if (expected.code() != TicketBookingException.Code.INSUFFICIENT_INVENTORY) throw expected;
            return false;
        }
    }

    private void inventory(String tenant, String event, String product, int capacity) {
        service.createInventory(new Inventory(tenant, event, product, "IDR",
                new BigDecimal("125000.00"), capacity, Math.min(4, capacity)));
    }

    private static TicketBookingService service(PgTicketBookingStore store, Instant now, Duration ttl) {
        return new TicketBookingService(store, Clock.fixed(now, ZoneOffset.UTC), ttl,
                (booking, reference) -> payment(booking, reference));
    }

    private static VerifiedPayment payment(BookingSnapshot booking, String reference) {
        return new VerifiedPayment(booking.tenantId(), booking.bookingId(), "TEST_PROVIDER", reference,
                "verification-" + reference, booking.totalAmount(), booking.currency(), NOW);
    }

    private static TicketBookingService.HoldRequest request(
            String tenant, String event, String product, String key, int quantity) {
        return new TicketBookingService.HoldRequest(tenant, "actor-1", "correlation-1", key,
                event, product, "WEB", quantity, new BigDecimal("125000.00"), "IDR");
    }
}
