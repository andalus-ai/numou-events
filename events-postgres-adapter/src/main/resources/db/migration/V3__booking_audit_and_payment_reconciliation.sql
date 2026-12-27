-- Durable booking lifecycle audit and Events-side record of verified payments that could not
-- be applied to an expired/released booking. Finance remains authoritative for refund execution.

CREATE TABLE event_ticket_booking_audit (
    audit_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    tenant_id VARCHAR(128) NOT NULL,
    booking_id UUID NOT NULL,
    event_id VARCHAR(200) NOT NULL,
    product_id VARCHAR(200) NOT NULL,
    previous_status VARCHAR(16),
    new_status VARCHAR(16) NOT NULL,
    actor_id VARCHAR(200) NOT NULL,
    transition_source VARCHAR(32) NOT NULL,
    correlation_id VARCHAR(200) NOT NULL,
    reason VARCHAR(500) NOT NULL,
    occurred_at TIMESTAMPTZ NOT NULL,
    payment_provider VARCHAR(80),
    payment_reference VARCHAR(240),
    payment_verification_id VARCHAR(200),
    CONSTRAINT fk_event_ticket_booking_audit_booking
        FOREIGN KEY (tenant_id, booking_id)
        REFERENCES event_ticket_booking (tenant_id, booking_id)
);

CREATE INDEX ix_event_ticket_booking_audit_history
    ON event_ticket_booking_audit (tenant_id, booking_id, occurred_at, audit_id);

CREATE FUNCTION record_event_ticket_booking_audit() RETURNS trigger AS $$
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
             NEW.actor_id,
             CASE NEW.status WHEN 'CONFIRMED' THEN 'FINANCE_VERIFICATION'
                             WHEN 'EXPIRED' THEN 'SYSTEM_EXPIRY'
                             WHEN 'RELEASED' THEN 'RELEASE_COMMAND'
                             ELSE 'SYSTEM' END,
             NEW.correlation_id,
             COALESCE(NEW.release_reason,
                 CASE NEW.status WHEN 'CONFIRMED' THEN 'payment_confirmed'
                                 WHEN 'EXPIRED' THEN 'hold_expired'
                                 ELSE 'booking_status_changed' END),
             NEW.updated_at, NEW.payment_provider, NEW.payment_reference, NEW.payment_verification_id);
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trg_event_ticket_booking_audit
AFTER INSERT OR UPDATE ON event_ticket_booking
FOR EACH ROW EXECUTE FUNCTION record_event_ticket_booking_audit();

-- Audit history is append-only even for application database roles.
CREATE FUNCTION reject_event_ticket_booking_audit_mutation() RETURNS trigger AS $$
BEGIN
    RAISE EXCEPTION 'event ticket booking audit is append-only';
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trg_event_ticket_booking_audit_immutable
BEFORE UPDATE OR DELETE ON event_ticket_booking_audit
FOR EACH ROW EXECUTE FUNCTION reject_event_ticket_booking_audit_mutation();

CREATE TABLE event_ticket_payment_reconciliation (
    reconciliation_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    tenant_id VARCHAR(128) NOT NULL,
    booking_id UUID NOT NULL,
    payment_provider VARCHAR(80) NOT NULL,
    payment_reference VARCHAR(240) NOT NULL,
    payment_verification_id VARCHAR(200) NOT NULL,
    amount NUMERIC(19,4) NOT NULL CHECK (amount >= 0),
    currency CHAR(3) NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    payment_verified_at TIMESTAMPTZ NOT NULL,
    observed_at TIMESTAMPTZ NOT NULL,
    status VARCHAR(24) NOT NULL CHECK (status IN ('REQUIRES_REVIEW', 'RESOLVED')),
    reason VARCHAR(500) NOT NULL,
    resolution_reference VARCHAR(240),
    resolution_reason VARCHAR(500),
    resolved_at TIMESTAMPTZ,
    CONSTRAINT fk_event_ticket_payment_reconciliation_booking
        FOREIGN KEY (tenant_id, booking_id)
        REFERENCES event_ticket_booking (tenant_id, booking_id),
    CONSTRAINT uq_event_ticket_payment_reconciliation_provider_reference
        UNIQUE (tenant_id, payment_provider, payment_reference),
    CHECK (
        (status = 'REQUIRES_REVIEW' AND resolved_at IS NULL
            AND resolution_reference IS NULL AND resolution_reason IS NULL)
        OR
        (status = 'RESOLVED' AND resolved_at IS NOT NULL
            AND resolution_reference IS NOT NULL AND resolution_reason IS NOT NULL)
    )
);

CREATE INDEX ix_event_ticket_payment_reconciliation_pending
    ON event_ticket_payment_reconciliation (observed_at, tenant_id, reconciliation_id)
    WHERE status = 'REQUIRES_REVIEW';
