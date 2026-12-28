package tech.kayys.numou.events.reliability;

import org.junit.jupiter.api.Test;
import tech.kayys.numou.events.spi.TenantUuidPreloader;
import tech.kayys.numou.foundation.domain.audit.AuditMeta;
import tech.kayys.numou.foundation.domain.tenant.TenantId;
import tech.kayys.numou.tenancy.domain.tenant.Tenant;
import tech.kayys.numou.tenancy.spi.port.TenantRepository;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TenantRepositoryUuidResolverTest {

    @Test
    void preloadsCanonicalTenantIdAndUsesOnlyTheLocalCacheInsideBookingTransaction() {
        Tenant tenant = tenant("shop-01");
        AtomicInteger repositoryReads = new AtomicInteger();
        TenantRepository repository = repositoryFor(tenant, repositoryReads);
        TenantUuidPreloader preloader = new TenantRepositoryUuidResolver(repository);
        var resolver = (TenantRepositoryUuidResolver) preloader;

        UUID preloaded = resolver.preload("shop-01");

        assertThat(preloaded).isEqualTo(tenant.id().value());
        assertThat(resolver.resolveTenantUuid("shop-01")).isEqualTo(preloaded);
        assertThat(repositoryReads).hasValue(1);
    }

    @Test
    void failsClosedWhenTenantWasNotPreloaded() {
        AtomicInteger repositoryReads = new AtomicInteger();
        TenantUuidPreloader preloader = new TenantRepositoryUuidResolver(repositoryFor(tenant("shop-02"), repositoryReads));
        var resolver = (TenantRepositoryUuidResolver) preloader;

        assertThatThrownBy(() -> resolver.resolveTenantUuid("shop-02"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("not preloaded");
        assertThat(repositoryReads).hasValue(0);
    }

    @Test
    void rejectsUnknownTenantCodeDuringPreload() {
        AtomicInteger repositoryReads = new AtomicInteger();
        var resolver = new TenantRepositoryUuidResolver(repositoryFor(null, repositoryReads));

        assertThatThrownBy(() -> resolver.preload("missing"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Unknown Numou tenant code");
        assertThat(repositoryReads).hasValue(1);
    }

    @Test
    void rejectsBlankTenantCode() {
        var resolver = new TenantRepositoryUuidResolver(repositoryFor(tenant("shop-03"), new AtomicInteger()));

        assertThatThrownBy(() -> resolver.preload("  "))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> resolver.resolveTenantUuid(null))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static Tenant tenant(String code) {
        return Tenant.create(TenantId.generate(), code, code,
                null, AuditMeta.initial("test", Instant.parse("2026-01-01T00:00:00Z")));
    }

    private static TenantRepository repositoryFor(Tenant tenant, AtomicInteger reads) {
        return new TenantRepository() {
            @Override public Tenant saveNew(Tenant value) { throw new UnsupportedOperationException(); }
            @Override public Tenant save(Tenant value, int expectedVersion) { throw new UnsupportedOperationException(); }
            @Override public Optional<Tenant> findById(TenantId id) { throw new UnsupportedOperationException(); }
            @Override public Optional<Tenant> findByCode(String code) {
                reads.incrementAndGet();
                return tenant != null && tenant.code().equals(code) ? Optional.of(tenant) : Optional.empty();
            }
            @Override public boolean existsByCode(String code) { throw new UnsupportedOperationException(); }
        };
    }
}
