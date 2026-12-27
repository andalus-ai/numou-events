package tech.kayys.numou.events.domain;

import tech.kayys.numou.event.domain.BusinessEvent;
import tech.kayys.numou.event.domain.valueobject.EventVersion;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/** Public, versioned fact describing a ticket booking lifecycle transition. */
public record TicketBookingLifecycleChanged(
        UUID eventId,
        UUID bookingId,
        String scheduledEventId,
        String productId,
        String previousStatus,
        String newStatus,
        int quantity,
        BigDecimal totalAmount,
        String currency,
        Instant occurredAt,
        String actorId,
        String reason) implements BusinessEvent {

    public static final String TYPE = "events.ticket-booking.lifecycle-changed";
    public static final EventVersion VERSION = EventVersion.V1;

    public TicketBookingLifecycleChanged {
        Objects.requireNonNull(eventId, "eventId");
        Objects.requireNonNull(bookingId, "bookingId");
        scheduledEventId = required(scheduledEventId, "scheduledEventId");
        productId = required(productId, "productId");
        newStatus = required(newStatus, "newStatus");
        if (quantity < 1) throw new IllegalArgumentException("quantity must be positive");
        Objects.requireNonNull(totalAmount, "totalAmount");
        if (totalAmount.signum() < 0) throw new IllegalArgumentException("totalAmount cannot be negative");
        currency = required(currency, "currency").toUpperCase(java.util.Locale.ROOT);
        if (!currency.matches("[A-Z]{3}")) throw new IllegalArgumentException("currency must be 3 letters");
        Objects.requireNonNull(occurredAt, "occurredAt");
        actorId = required(actorId, "actorId");
        reason = required(reason, "reason");
        if (previousStatus != null && previousStatus.isBlank()) previousStatus = null;
    }

    @Override public String eventType() { return TYPE; }
    @Override public EventVersion eventVersion() { return VERSION; }

    private static String required(String value, String field) {
        if (value == null || value.isBlank()) throw new IllegalArgumentException(field + " must not be blank");
        return value.trim();
    }
}
