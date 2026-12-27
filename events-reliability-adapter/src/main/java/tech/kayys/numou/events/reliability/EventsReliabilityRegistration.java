package tech.kayys.numou.events.reliability;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Produces;
import tech.kayys.numou.event.spi.port.BusinessEventTypeRegistration;
import tech.kayys.numou.event.spi.port.BusinessEventTypeRegistrar;
import tech.kayys.numou.events.domain.TicketBookingLifecycleChanged;
import tech.kayys.numou.events.postgres.PgTicketBookingStore;
import tech.kayys.numou.events.spi.TenantUuidResolver;
import tech.kayys.numou.reliability.spi.port.JdbcOutboxAppendPort;

import javax.sql.DataSource;

/**
 * Optional host composition for Events lifecycle publication.
 *
 * <p>Adding this module to a CDI host registers Events' typed business events
 * with Core Reliability and constructs the PostgreSQL booking store with the
 * shared transaction-bound outbox port. The host must provide the authoritative
 * TenantUuidResolver and configure Core Reliability migrations and relay.
 */
@ApplicationScoped
public class EventsReliabilityRegistration implements BusinessEventTypeRegistration {

    @Override
    public void registerBusinessEventTypes(BusinessEventTypeRegistrar registrar) {
        registrar.register(TicketBookingLifecycleChanged.TYPE, TicketBookingLifecycleChanged.class);
    }

    @Produces
    @ApplicationScoped
    PgTicketBookingStore ticketBookingStore(DataSource dataSource,
                                            JdbcOutboxAppendPort outbox,
                                            TenantUuidResolver tenantUuidResolver) {
        return new PgTicketBookingStore(dataSource, outbox, tenantUuidResolver);
    }
}
