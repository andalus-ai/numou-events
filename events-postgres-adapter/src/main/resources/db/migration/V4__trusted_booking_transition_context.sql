-- Capture the actor and correlation of each status transition without overwriting
-- the immutable booking-initiator identity stored in actor_id/correlation_id.
ALTER TABLE event_ticket_booking
    ADD COLUMN transition_actor_id VARCHAR(200),
    ADD COLUMN transition_correlation_id VARCHAR(200),
    ADD COLUMN transition_source VARCHAR(32) NOT NULL DEFAULT 'BOOKING_REQUEST',
    ADD COLUMN transition_reason VARCHAR(500);

ALTER TABLE event_ticket_booking
    ADD CONSTRAINT ck_event_ticket_booking_transition_source
    CHECK (transition_source IN (
        'BOOKING_REQUEST', 'USER_COMMAND', 'ADMIN_COMMAND',
        'PAYMENT_CONFIRMATION', 'SYSTEM_EXPIRY'
    ));

CREATE OR REPLACE FUNCTION record_event_ticket_booking_audit() RETURNS trigger AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        INSERT INTO event_ticket_booking_audit
            (tenant_id, booking_id, event_id, product_id, previous_status, new_status,
             actor_id, transition_source, correlation_id, reason, occurred_at, payment_provider,
             payment_reference, payment_verification_id)
        VALUES
            (NEW.tenant_id, NEW.booking_id, NEW.event_id, NEW.product_id, NULL, NEW.status,
             NEW.actor_id, 'BOOKING_REQUEST', NEW.correlation_id, 'booking_created', NEW.created_at,
             NEW.payment_provider, NEW.payment_reference, NEW.payment_verification_id);
    ELSIF OLD.status IS DISTINCT FROM NEW.status THEN
        INSERT INTO event_ticket_booking_audit
            (tenant_id, booking_id, event_id, product_id, previous_status, new_status,
             actor_id, transition_source, correlation_id, reason, occurred_at, payment_provider,
             payment_reference, payment_verification_id)
        VALUES
            (NEW.tenant_id, NEW.booking_id, NEW.event_id, NEW.product_id, OLD.status, NEW.status,
             COALESCE(NEW.transition_actor_id, NEW.actor_id),
             NEW.transition_source,
             COALESCE(NEW.transition_correlation_id, NEW.correlation_id),
             COALESCE(NEW.transition_reason, NEW.release_reason,
                 CASE NEW.status WHEN 'CONFIRMED' THEN 'payment_confirmed'
                                 WHEN 'EXPIRED' THEN 'hold_expired'
                                 ELSE 'booking_status_changed' END),
             NEW.updated_at, NEW.payment_provider, NEW.payment_reference, NEW.payment_verification_id);
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;
