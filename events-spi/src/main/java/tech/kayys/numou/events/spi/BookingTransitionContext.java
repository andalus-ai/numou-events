package tech.kayys.numou.events.spi;

import java.util.Objects;

/**
 * Trusted execution metadata supplied by the authenticated inbound adapter or a system worker.
 * Values must never be copied from untrusted business request fields.
 */
public record BookingTransitionContext(
        String actorId,
        String correlationId,
        Source source,
        String reason) {

    public BookingTransitionContext {
        actorId = required(actorId, "actorId");
        correlationId = required(correlationId, "correlationId");
        Objects.requireNonNull(source, "source");
        reason = required(reason, "reason");
        if (actorId.length() > 200 || correlationId.length() > 200 || reason.length() > 500) {
            throw new IllegalArgumentException("booking transition context field is too long");
        }
    }

    public enum Source {
        USER_COMMAND,
        ADMIN_COMMAND,
        PAYMENT_CONFIRMATION,
        SYSTEM_EXPIRY
    }

    private static String required(String value, String field) {
        if (value == null || value.isBlank()) throw new IllegalArgumentException(field + " must not be blank");
        return value.trim();
    }
}
