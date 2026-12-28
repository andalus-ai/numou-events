package tech.kayys.numou.events.reliability;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import tech.kayys.numou.events.spi.TenantUuidResolver;
import tech.kayys.numou.events.spi.TenantUuidPreloader;
import tech.kayys.numou.foundation.domain.tenant.TenantId;
import tech.kayys.numou.tenancy.domain.tenant.Tenant;
import tech.kayys.numou.tenancy.spi.port.TenantRepository;

import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * Optional bridge from trusted Numou tenant codes to canonical Tenant UUIDs.
 *
 * <p>Call {@link #preload(String)} at the authenticated application boundary,
 * before opening an Events booking transaction. The resolver method used by
 * {@code PgTicketBookingStore} is cache-only and never performs repository I/O
 * while the booking transaction is open.
 *
 * <p>Tenant codes and IDs are immutable in the Tenancy aggregate. The bounded
 * process-local cache therefore needs no rename invalidation protocol.
 */
@ApplicationScoped
public class TenantRepositoryUuidResolver implements TenantUuidResolver, TenantUuidPreloader {

    private static final int MAX_CACHE_ENTRIES = 10_000;

    private final TenantRepository tenants;
    private final ConcurrentMap<String, UUID> tenantIds = new ConcurrentHashMap<>();

    @Inject
    public TenantRepositoryUuidResolver(TenantRepository tenants) {
        this.tenants = Objects.requireNonNull(tenants, "tenants");
    }

    /**
     * Resolves and caches a trusted tenant code. Invoke before entering the
     * booking transaction; repository lookup may use the Tenancy database.
     */
    @Override
    public UUID preload(String tenantCode) {
        String code = requireCode(tenantCode);
        UUID cached = tenantIds.get(code);
        if (cached != null) {
            return cached;
        }

        Tenant tenant = tenants.findByCode(code)
                .orElseThrow(() -> new IllegalArgumentException("Unknown Numou tenant code: " + code));
        UUID canonicalId = tenant.id().value();
        UUID previous = tenantIds.putIfAbsent(code, canonicalId);
        UUID resolved = previous == null ? canonicalId : previous;
        trimCache(code);
        return resolved;
    }

    /**
     * Cache-only lookup used inside the Events JDBC transaction.
     * Fails closed when the trusted application boundary did not preload it.
     */
    @Override
    public UUID resolveTenantUuid(String tenantCode) {
        String code = requireCode(tenantCode);
        UUID tenantId = tenantIds.get(code);
        if (tenantId == null) {
            throw new IllegalStateException(
                    "Tenant code was not preloaded before the Events transaction: " + code);
        }
        return tenantId;
    }

    private void trimCache(String protectedCode) {
        if (tenantIds.size() <= MAX_CACHE_ENTRIES) {
            return;
        }
        for (String key : tenantIds.keySet()) {
            if (tenantIds.size() <= MAX_CACHE_ENTRIES) {
                break;
            }
            if (!key.equals(protectedCode)) {
                tenantIds.remove(key);
            }
        }
    }

    private static String requireCode(String tenantCode) {
        if (tenantCode == null || tenantCode.isBlank()) {
            throw new IllegalArgumentException("tenantCode must not be blank");
        }
        return tenantCode.trim();
    }
}
