package tech.kayys.numou.events.application;

import tech.kayys.numou.events.spi.BookingTransitionContext;
import tech.kayys.numou.events.spi.TicketBookingStore;
import tech.kayys.numou.events.spi.TicketBookingStore.BookingSnapshot;
import tech.kayys.numou.events.spi.TicketBookingStore.HoldCommand;
import tech.kayys.numou.events.spi.TicketBookingStore.Inventory;
import tech.kayys.numou.events.spi.VerifiedPayment;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.Objects;
import java.util.UUID;

/**
 * Channel-neutral use cases. Inbound adapters must establish tenant and actor identity through
 * authentication/authorization and construct transition metadata from trusted execution context;
 * caller-controlled business payloads must never choose tenant or audit actor identity.
 */
public final class TicketBookingService {
    private final TicketBookingStore store;
    private final Clock clock;
    private final Duration holdTtl;
    private final PaymentConfirmationVerifier paymentVerifier;

    public TicketBookingService(TicketBookingStore store, Clock clock, Duration holdTtl,
                                PaymentConfirmationVerifier paymentVerifier) {
        this.store = Objects.requireNonNull(store, "store");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.holdTtl = Objects.requireNonNull(holdTtl, "holdTtl");
        this.paymentVerifier = Objects.requireNonNull(paymentVerifier, "paymentVerifier");
        if (holdTtl.isNegative() || holdTtl.isZero() || holdTtl.compareTo(Duration.ofMinutes(30)) > 0) {
            throw new IllegalArgumentException("holdTtl must be greater than zero and no more than 30 minutes");
        }
    }

    public void createInventory(Inventory inventory) {
        store.createInventory(Objects.requireNonNull(inventory, "inventory"));
    }

    public BookingSnapshot hold(HoldRequest request) {
        Objects.requireNonNull(request, "request");
        Instant now = clock.instant();
        String fingerprint = fingerprint(request);
        return store.placeHold(new HoldCommand(
                request.tenantId(), request.actorId(), request.correlationId(), request.idempotencyKey(),
                fingerprint, UUID.randomUUID(), request.eventId(), request.productId(), request.salesChannel(),
                request.quantity(), request.unitPrice(), request.currency(), now, now.plus(holdTtl)));
    }

    /**
     * Confirms only after the trusted Finance integration has independently verified provider state.
     * The returned payment facts are checked again against the immutable booking snapshot.
     */
    public BookingSnapshot confirm(String tenantId, UUID bookingId, String paymentReference, BookingTransitionContext context) {
        requireSource(context, BookingTransitionContext.Source.PAYMENT_CONFIRMATION);
        if (paymentReference == null || paymentReference.isBlank()) {
            throw new IllegalArgumentException("paymentReference must not be blank");
        }
        BookingSnapshot booking = store.findBooking(tenantId, bookingId);
        VerifiedPayment payment = Objects.requireNonNull(
                paymentVerifier.verify(booking, paymentReference), "payment verifier result");
        if (!booking.tenantId().equals(payment.tenantId())
                || !booking.bookingId().equals(payment.bookingId())
                || !paymentReference.equals(payment.reference())
                || booking.totalAmount().compareTo(payment.amount()) != 0
                || !booking.currency().equals(payment.currency())) {
            throw new tech.kayys.numou.events.spi.TicketBookingException(
                    tech.kayys.numou.events.spi.TicketBookingException.Code.INVALID_PAYMENT_REFERENCE,
                    "verified payment does not match booking tenant, identity, amount, currency or reference");
        }
        try {
            return store.confirm(payment, context, clock.instant());
        } catch (tech.kayys.numou.events.spi.TicketBookingException failure) {
            if (failure.code() != tech.kayys.numou.events.spi.TicketBookingException.Code.INVALID_BOOKING_STATE) {
                throw failure;
            }
            BookingSnapshot latest = store.findBooking(tenantId, bookingId);
            if (!"EXPIRED".equals(latest.status()) && !"RELEASED".equals(latest.status())) {
                throw failure;
            }
            String reason = "booking_" + latest.status().toLowerCase(java.util.Locale.ROOT);
            store.recordUnappliedPayment(payment, reason, clock.instant());
            throw new tech.kayys.numou.events.spi.TicketBookingException(
                    tech.kayys.numou.events.spi.TicketBookingException.Code.PAYMENT_RECONCILIATION_REQUIRED,
                    "verified payment was durably recorded for reconciliation; booking remains " + latest.status(),
                    failure);
        }
    }

    public BookingSnapshot release(String tenantId, UUID bookingId, BookingTransitionContext context) {
        Objects.requireNonNull(context, "context");
        if (context.source() != BookingTransitionContext.Source.USER_COMMAND
                && context.source() != BookingTransitionContext.Source.ADMIN_COMMAND) {
            throw new IllegalArgumentException("release requires a user or administrative command context");
        }
        return store.release(tenantId, bookingId, context, clock.instant());
    }

    public int expireDueHolds(int limit, BookingTransitionContext context) {
        requireSource(context, BookingTransitionContext.Source.SYSTEM_EXPIRY);
        return store.expireDueHolds(clock.instant(), limit, context);
    }

    private static void requireSource(BookingTransitionContext context, BookingTransitionContext.Source expected) {
        Objects.requireNonNull(context, "context");
        if (context.source() != expected) {
            throw new IllegalArgumentException("transition context source must be " + expected);
        }
    }

    private static String fingerprint(HoldRequest r) {
        String canonical = String.join("\n",
                r.tenantId(), r.actorId(), r.eventId(), r.productId(), r.salesChannel(),
                Integer.toString(r.quantity()));
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                    .digest(canonical.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("SHA-256 is required by the Java runtime", impossible);
        }
    }

    /**
     * unitPrice and currency are retained temporarily for source compatibility only.
     * They are never authoritative; the persistence adapter snapshots the published inventory price.
     */
    public record HoldRequest(String tenantId, String actorId, String correlationId, String idempotencyKey,
                              String eventId, String productId, String salesChannel, int quantity,
                              BigDecimal unitPrice, String currency) {
        public HoldRequest {
            tenantId = required(tenantId, "tenantId");
            actorId = required(actorId, "actorId");
            correlationId = required(correlationId, "correlationId");
            idempotencyKey = required(idempotencyKey, "idempotencyKey");
            eventId = required(eventId, "eventId");
            productId = required(productId, "productId");
            salesChannel = required(salesChannel, "salesChannel");
            if (quantity < 1) throw new IllegalArgumentException("quantity must be positive");
            Objects.requireNonNull(unitPrice, "unitPrice");
            if (unitPrice.signum() < 0 || unitPrice.scale() > 4) throw new IllegalArgumentException("invalid unitPrice");
            currency = required(currency, "currency").toUpperCase(java.util.Locale.ROOT);
            if (!currency.matches("[A-Z]{3}")) throw new IllegalArgumentException("currency must be 3 letters");
        }
        private static String required(String value, String field) {
            if (value == null || value.isBlank()) throw new IllegalArgumentException(field + " must not be blank");
            return value.trim();
        }
    }
}
