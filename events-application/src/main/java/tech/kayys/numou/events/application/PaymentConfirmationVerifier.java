package tech.kayys.numou.events.application;

import java.util.UUID;
import tech.kayys.numou.events.spi.TicketBookingStore.BookingSnapshot;
import tech.kayys.numou.events.spi.VerifiedPayment;

/**
 * Outbound port implemented by the Numou Finance integration.
 *
 * Implementations must resolve the payment from trusted Finance/provider state, verify that it
 * succeeded, belongs to the supplied tenant and booking, and return its actual amount/currency.
 * Never implement this port by trusting an inbound webhook body or a caller-provided "verified" flag.
 */
@FunctionalInterface
public interface PaymentConfirmationVerifier {
    VerifiedPayment verify(BookingSnapshot booking, String paymentReference);
}
