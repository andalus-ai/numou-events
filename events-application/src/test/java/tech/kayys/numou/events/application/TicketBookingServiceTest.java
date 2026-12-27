package tech.kayys.numou.events.application;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import tech.kayys.numou.events.spi.BookingTransitionContext;
import tech.kayys.numou.events.spi.TicketBookingStore;
import tech.kayys.numou.events.spi.TicketBookingStore.BookingSnapshot;
import tech.kayys.numou.events.spi.TicketBookingStore.HoldCommand;
import tech.kayys.numou.events.spi.TicketBookingStore.Inventory;

class TicketBookingServiceTest {
    @Test
    void fingerprintIsStableAcrossRetryAndExcludesTransientHoldDeadline() {
        CapturingStore store = new CapturingStore();
        TicketBookingService service = new TicketBookingService(store,
                Clock.fixed(Instant.parse("2026-11-01T10:00:00Z"), ZoneOffset.UTC), Duration.ofMinutes(10),
                (booking, reference) -> null);
        var request = new TicketBookingService.HoldRequest("tenant-a", "actor-1", "corr-1", "key-1",
                "event-1", "regular", "WEB", 2, new BigDecimal("100.00"), "IDR");
        service.hold(request);
        service.hold(request);
        assertThat(store.commands).hasSize(2);
        assertThat(store.commands.get(0).requestFingerprint()).isEqualTo(store.commands.get(1).requestFingerprint());
        assertThat(store.commands.get(0).bookingId()).isNotEqualTo(store.commands.get(1).bookingId());
        assertThat(store.commands.get(0).expiresAt()).isEqualTo(store.commands.get(1).expiresAt());
    }

    @Test
    void rejectsTransitionContextWithWrongSourceBeforeCallingPersistence() {
        CapturingStore store = new CapturingStore();
        TicketBookingService service = new TicketBookingService(store, Clock.systemUTC(), Duration.ofMinutes(5),
                (booking, reference) -> null);
        var userContext = new BookingTransitionContext("user-1", "corr-1",
                BookingTransitionContext.Source.USER_COMMAND, "manual action");

        assertThatThrownBy(() -> service.confirm("tenant-a", java.util.UUID.randomUUID(), "payment-1", userContext))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("PAYMENT_CONFIRMATION");
        assertThatThrownBy(() -> service.expireDueHolds(100, userContext))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("SYSTEM_EXPIRY");
        assertThat(store.commands).isEmpty();
    }

    @Test
    void validatesHoldDurationAndPositiveQuantity() {
        assertThatThrownBy(() -> new TicketBookingService(new CapturingStore(), Clock.systemUTC(), Duration.ZERO,
                (booking, reference) -> null)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new TicketBookingService.HoldRequest("t", "a", "c", "k", "e", "p",
                "WEB", 0, BigDecimal.ONE, "IDR"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static final class CapturingStore implements TicketBookingStore {
        final List<HoldCommand> commands = new ArrayList<>();
        public void createInventory(Inventory inventory) { }
        public BookingSnapshot placeHold(HoldCommand command) { commands.add(command); return null; }
        public BookingSnapshot findBooking(String tenantId, java.util.UUID bookingId) { return null; }
        public BookingSnapshot confirm(tech.kayys.numou.events.spi.VerifiedPayment payment, BookingTransitionContext context, Instant now) { return null; }
        public void recordUnappliedPayment(tech.kayys.numou.events.spi.VerifiedPayment payment, String reason, Instant observedAt) { }
        public void resolvePaymentReconciliation(String tenantId, String paymentProvider, String paymentReference, String resolutionReference, String resolutionReason, Instant resolvedAt) { }
        public BookingSnapshot release(String tenantId, java.util.UUID bookingId, BookingTransitionContext context, Instant now) { return null; }
        public int expireDueHolds(Instant now, int limit, BookingTransitionContext context) { return 0; }
    }
}
