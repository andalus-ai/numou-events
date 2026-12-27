package tech.kayys.numou.events.spi;

import java.util.UUID;

/**
 * Resolves an Events tenant key to the canonical Numou tenant UUID.
 * Implementations must use the authenticated/authoritative tenancy mapping;
 * deriving UUIDs from caller-controlled tenant strings is not permitted. Resolution
 * is invoked while the booking transaction is open, so implementations must be a
 * bounded local lookup (for example, trusted request context/cache), never a remote call.
 */
@FunctionalInterface
public interface TenantUuidResolver {
    UUID resolveTenantUuid(String tenantId);
}
