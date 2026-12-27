package tech.kayys.numou.events.spi;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Locale;
import java.util.Objects;
import java.util.UUID;

/**
 * Payment facts returned only by the trusted Finance/payment verification boundary.
 * This is evidence of a successful provider-side payment, not a request DTO.
 */
public record VerifiedPayment(
        String tenantId,
        UUID bookingId,
        String provider,
        String reference,
        String verificationId,
        BigDecimal amount,
        String currency,
        Instant verifiedAt) {
    public VerifiedPayment {
        tenantId = required(tenantId, "tenantId");
        Objects.requireNonNull(bookingId, "bookingId");
        provider = required(provider, "provider").toUpperCase(Locale.ROOT);
        reference = required(reference, "reference");
        verificationId = required(verificationId, "verificationId");
        if (provider.length() > 80 || reference.length() > 240 || verificationId.length() > 200) {
            throw new IllegalArgumentException("payment evidence identifier exceeds storage limit");
        }
        Objects.requireNonNull(amount, "amount");
        if (amount.signum() < 0 || amount.scale() > 4) throw new IllegalArgumentException("invalid amount");
        currency = required(currency, "currency").toUpperCase(Locale.ROOT);
        if (!currency.matches("[A-Z]{3}")) throw new IllegalArgumentException("currency must be 3 letters");
        Objects.requireNonNull(verifiedAt, "verifiedAt");
    }

    private static String required(String value, String field) {
        if (value == null || value.isBlank()) throw new IllegalArgumentException(field + " must not be blank");
        return value.trim();
    }
}
