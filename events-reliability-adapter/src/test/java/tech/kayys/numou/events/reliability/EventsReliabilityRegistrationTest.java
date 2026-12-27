package tech.kayys.numou.events.reliability;

import org.junit.jupiter.api.Test;
import tech.kayys.numou.event.domain.BusinessEvent;

import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class EventsReliabilityRegistrationTest {

    @Test
    void registersOnlyEventsOwnedLifecycleContract() {
        Map<String, Class<? extends BusinessEvent>> registrations = new HashMap<>();

        new EventsReliabilityRegistration().registerBusinessEventTypes(registrations::put);

        assertThat(registrations)
                .containsEntry("events.ticket-booking.lifecycle-changed",
                        tech.kayys.numou.events.domain.TicketBookingLifecycleChanged.class)
                .hasSize(1);
    }
}
