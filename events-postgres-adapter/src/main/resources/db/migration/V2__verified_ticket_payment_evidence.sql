-- Preserve the provider evidence used to confirm a ticket booking.
ALTER TABLE event_ticket_booking
    ADD COLUMN payment_provider VARCHAR(80),
    ADD COLUMN payment_verification_id VARCHAR(200),
    ADD COLUMN payment_verified_at TIMESTAMPTZ;

ALTER TABLE event_ticket_booking
    ADD CONSTRAINT ck_event_ticket_booking_payment_evidence
    CHECK (
        (payment_provider IS NULL AND payment_verification_id IS NULL AND payment_verified_at IS NULL)
        OR (
            payment_provider IS NOT NULL
            AND payment_verification_id IS NOT NULL
            AND payment_verified_at IS NOT NULL
            AND payment_reference IS NOT NULL
        )
    );

-- A provider transaction can confirm at most one booking within a tenant.
CREATE UNIQUE INDEX ux_event_ticket_booking_provider_reference
    ON event_ticket_booking (tenant_id, payment_provider, payment_reference)
    WHERE payment_reference IS NOT NULL;
