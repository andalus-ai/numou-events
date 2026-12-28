package tech.kayys.numou.events.spi;

import java.util.UUID;

/**
 * Preloads the canonical tenant UUID before an Events booking transaction begins.
 * The supplied code must come from trusted, authenticated tenant context, never
 * directly from an untrusted request field.
 */
@FunctionalInterface
public interface TenantUuidPreloader {
    UUID preload(String trustedTenantCode);
}
