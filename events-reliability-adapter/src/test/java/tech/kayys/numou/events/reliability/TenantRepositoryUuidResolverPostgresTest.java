package tech.kayys.numou.events.reliability;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import tech.kayys.numou.events.spi.TenantUuidPreloader;
import tech.kayys.numou.events.spi.TenantUuidResolver;
import tech.kayys.numou.foundation.domain.audit.AuditMeta;
import tech.kayys.numou.foundation.domain.tenant.TenantId;
import tech.kayys.numou.tenancy.adapter.postgres.PostgresTenantRepository;
import tech.kayys.numou.tenancy.domain.tenant.Tenant;

import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.Statement;
import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Testcontainers(disabledWithoutDocker = true)
class TenantRepositoryUuidResolverPostgresTest {
    @Container
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine");

    private PGSimpleDataSource dataSource;
    private PostgresTenantRepository tenants;
    private TenantRepositoryUuidResolver resolver;

    @BeforeEach
    void setUp() throws Exception {
        dataSource = new PGSimpleDataSource();
        dataSource.setURL(POSTGRES.getJdbcUrl());
        dataSource.setUser(POSTGRES.getUsername());
        dataSource.setPassword(POSTGRES.getPassword());

        try (InputStream migration = getClass().getResourceAsStream(
                "/db/migration/V1__tenancy_tenant.sql");
             Connection connection = dataSource.getConnection();
             Statement statement = connection.createStatement()) {
            if (migration == null) {
                throw new IllegalStateException("Canonical Tenancy migration is missing from the test classpath");
            }
            statement.execute("DROP TABLE IF EXISTS tenancy_tenant CASCADE");
            statement.execute(new String(migration.readAllBytes(), StandardCharsets.UTF_8));
        }

        tenants = new PostgresTenantRepository(dataSource);
        resolver = new TenantRepositoryUuidResolver(tenants);
    }

    @Test
    void preloadsCanonicalUuidFromTheRealTenancyPostgresRepository() {
        UUID canonicalId = UUID.randomUUID();
        tenants.saveNew(Tenant.create(TenantId.of(canonicalId), "acme", "Acme", null,
                AuditMeta.initial("test-bootstrap", Instant.parse("2026-01-01T00:00:00Z"))));

        TenantUuidPreloader preloader = resolver;
        TenantUuidResolver transactionResolver = resolver;

        assertThat(preloader.preload("acme")).isEqualTo(canonicalId);
        assertThat(transactionResolver.resolveTenantUuid("acme")).isEqualTo(canonicalId);
    }

    @Test
    void transactionResolutionDoesNotNeedTenancyDatabaseAfterPreload() throws Exception {
        UUID canonicalId = UUID.randomUUID();
        tenants.saveNew(Tenant.create(TenantId.of(canonicalId), "acme", "Acme", null,
                AuditMeta.initial("test-bootstrap", Instant.parse("2026-01-01T00:00:00Z"))));

        resolver.preload("acme");

        // Prove that the in-transaction resolver is not a hidden database lookup.
        try (Connection connection = dataSource.getConnection();
             Statement statement = connection.createStatement()) {
            statement.execute("DROP TABLE tenancy_tenant CASCADE");
        }

        assertThat(resolver.resolveTenantUuid("acme")).isEqualTo(canonicalId);
    }

    @Test
    void unknownTenantCodeFailsDuringPreloadAndNeverEntersTheCache() {
        assertThatThrownBy(() -> resolver.preload("missing"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Unknown Numou tenant code");

        assertThatThrownBy(() -> resolver.resolveTenantUuid("missing"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("not preloaded");
    }
}
