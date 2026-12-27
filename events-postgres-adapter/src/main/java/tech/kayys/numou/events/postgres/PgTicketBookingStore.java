package tech.kayys.numou.events.postgres;

import tech.kayys.numou.events.spi.BookingTransitionContext;
import tech.kayys.numou.events.spi.TicketBookingException;
import tech.kayys.numou.events.spi.TicketBookingException.Code;
import tech.kayys.numou.events.spi.TicketBookingStore;
import tech.kayys.numou.events.spi.TicketBookingStore.BookingSnapshot;
import tech.kayys.numou.events.spi.TicketBookingStore.HoldCommand;
import tech.kayys.numou.events.spi.TicketBookingStore.Inventory;
import tech.kayys.numou.events.spi.VerifiedPayment;
import tech.kayys.numou.events.spi.TenantUuidResolver;
import tech.kayys.numou.events.domain.TicketBookingLifecycleChanged;
import tech.kayys.numou.event.domain.EventEnvelope;
import tech.kayys.numou.event.domain.identifier.EventId;
import tech.kayys.numou.event.domain.identifier.CorrelationId;
import tech.kayys.numou.event.domain.valueobject.EventMetadata;
import tech.kayys.numou.reliability.outbox.OutboxEntry;
import tech.kayys.numou.reliability.spi.port.JdbcOutboxAppendPort;

import javax.sql.DataSource;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

/**
 * JDBC/PostgreSQL adapter. Inventory row locks serialize capacity decisions across application instances.
 * This adapter expects the host's migration runner to apply db/migration resources before use.
 */
public final class PgTicketBookingStore implements TicketBookingStore {
    private final DataSource dataSource;
    private final JdbcOutboxAppendPort outbox;
    private final TenantUuidResolver tenantUuidResolver;

    public PgTicketBookingStore(DataSource dataSource, JdbcOutboxAppendPort outbox,
                                TenantUuidResolver tenantUuidResolver) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
        this.outbox = Objects.requireNonNull(outbox, "outbox");
        this.tenantUuidResolver = Objects.requireNonNull(tenantUuidResolver, "tenantUuidResolver");
    }

    @Override
    public void createInventory(Inventory inventory) {
        Objects.requireNonNull(inventory, "inventory");
        String sql = """
                INSERT INTO event_ticket_inventory
                    (tenant_id, event_id, product_id, currency, unit_price, capacity, max_per_order)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (tenant_id, event_id, product_id) DO NOTHING
                """;
        try (Connection c = dataSource.getConnection(); PreparedStatement s = c.prepareStatement(sql)) {
            s.setString(1, inventory.tenantId());
            s.setString(2, inventory.eventId());
            s.setString(3, inventory.productId());
            s.setString(4, inventory.currency());
            s.setBigDecimal(5, inventory.unitPrice());
            s.setInt(6, inventory.capacity());
            s.setInt(7, inventory.maxPerOrder());
            if (s.executeUpdate() == 0) {
                throw new TicketBookingException(Code.INVALID_BOOKING_STATE,
                        "ticket inventory already exists; changing published capacity requires an explicit audited command");
            }
        } catch (SQLException e) {
            throw persistence("Unable to create ticket inventory", e);
        }
    }

    @Override
    public BookingSnapshot placeHold(HoldCommand command) {
        Objects.requireNonNull(command, "command");
        try (Connection c = dataSource.getConnection()) {
            c.setAutoCommit(false);
            try {
                if (!reserveIdempotency(c, command)) {
                    BookingSnapshot previous = findByIdempotency(c, command.tenantId(), command.idempotencyKey());
                    if (!previous.requestFingerprint().equals(command.requestFingerprint())) {
                        throw new TicketBookingException(Code.IDEMPOTENCY_CONFLICT,
                                "idempotency key was already used with a different booking request");
                    }
                    c.commit();
                    return previous;
                }

                InventoryRow inventory = lockInventory(c, command.tenantId(), command.eventId(), command.productId());
                if (inventory == null) {
                    throw new TicketBookingException(Code.INVENTORY_NOT_FOUND, "ticket product inventory was not found");
                }
                // Price and currency are owned by the published inventory, never by the caller.
                if (command.quantity() > inventory.maxPerOrder) {
                    throw new TicketBookingException(Code.INSUFFICIENT_INVENTORY, "quantity exceeds per-order limit");
                }

                // Expiry is performed by the bounded expiry worker so every status transition has an outbox fact.
                int activeHeld = activeHeldQuantity(c, command.tenantId(), command.eventId(),
                        command.productId(), command.createdAt());
                if (inventory.capacity - inventory.soldQuantity - activeHeld < command.quantity()) {
                    throw new TicketBookingException(Code.INSUFFICIENT_INVENTORY, "insufficient ticket inventory");
                }

                String insert = """
                        INSERT INTO event_ticket_booking
                            (tenant_id, booking_id, event_id, product_id, actor_id, correlation_id,
                             idempotency_key, request_fingerprint, sales_channel, quantity, unit_price,
                             total_amount, currency, status, created_at, expires_at, updated_at)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'HELD', ?, ?, ?)
                        """;
                try (PreparedStatement s = c.prepareStatement(insert)) {
                    s.setString(1, command.tenantId());
                    s.setObject(2, command.bookingId());
                    s.setString(3, command.eventId());
                    s.setString(4, command.productId());
                    s.setString(5, command.actorId());
                    s.setString(6, command.correlationId());
                    s.setString(7, command.idempotencyKey());
                    s.setString(8, command.requestFingerprint());
                    s.setString(9, command.salesChannel());
                    s.setInt(10, command.quantity());
                    s.setBigDecimal(11, inventory.unitPrice);
                    BigDecimal total = inventory.unitPrice.multiply(BigDecimal.valueOf(command.quantity()));
                    s.setBigDecimal(12, total);
                    s.setString(13, inventory.currency);
                    s.setTimestamp(14, Timestamp.from(command.createdAt()));
                    s.setTimestamp(15, Timestamp.from(command.expiresAt()));
                    s.setTimestamp(16, Timestamp.from(command.createdAt()));
                    s.executeUpdate();
                }
                BigDecimal total = inventory.unitPrice.multiply(BigDecimal.valueOf(command.quantity()));
                appendLifecycleEvent(c, command.tenantId(), command.actorId(), command.correlationId(),
                        command.bookingId(), command.eventId(), command.productId(), null, "HELD",
                        command.quantity(), total, inventory.currency, command.createdAt(), "booking_created");
                c.commit();
                return find(command.tenantId(), command.bookingId());
            } catch (RuntimeException | SQLException e) {
                rollback(c, e);
                if (e instanceof TicketBookingException t) throw t;
                if (e instanceof SQLException sql && "23505".equals(sql.getSQLState())) {
                    throw new TicketBookingException(Code.IDEMPOTENCY_CONFLICT,
                            "booking idempotency key conflicts with an existing booking", e);
                }
                if (e instanceof SQLException sql) throw persistence("Unable to create ticket booking hold", sql);
                throw (RuntimeException) e;
            }
        } catch (SQLException e) {
            throw persistence("Unable to open booking transaction", e);
        }
    }

    @Override
    public BookingSnapshot findBooking(String tenantId, UUID bookingId) {
        return find(required(tenantId, "tenantId"), Objects.requireNonNull(bookingId, "bookingId"));
    }

    @Override
    public BookingSnapshot confirm(VerifiedPayment payment, BookingTransitionContext context, Instant now) {
        Objects.requireNonNull(payment, "payment");
        requireSource(context, BookingTransitionContext.Source.PAYMENT_CONFIRMATION);
        String tenant = payment.tenantId();
        UUID bookingId = payment.bookingId();
        String reference = payment.reference();
        Objects.requireNonNull(now, "now");
        if (reference.length() > 240) throw new IllegalArgumentException("paymentReference is too long");
        try (Connection c = dataSource.getConnection()) {
            c.setAutoCommit(false);
            try {
                // Read immutable booking references without locking, then acquire locks in the
                // global order: inventory row first, booking row second. release() and hold()
                // use this same order; reversing it here can deadlock under concurrent requests.
                BookingSnapshot initial = find(c, tenant, bookingId, false);
                InventoryRow inventory = lockInventory(c, tenant, initial.eventId(), initial.productId());
                if (inventory == null) {
                    throw new TicketBookingException(Code.INVENTORY_NOT_FOUND,
                            "ticket product inventory was not found for booking");
                }
                BookingSnapshot current = find(c, tenant, bookingId, true);
                if ("CONFIRMED".equals(current.status())) {
                    if (!reference.equals(current.paymentReference())
                            || !payment.provider().equals(current.paymentProvider())
                            || current.totalAmount().compareTo(payment.amount()) != 0
                            || !current.currency().equals(payment.currency())) {
                        throw new TicketBookingException(Code.INVALID_PAYMENT_REFERENCE,
                                "booking is already confirmed against different payment evidence");
                    }
                    // Keep the original verification provenance; a repeated trusted lookup may have
                    // a new verification-attempt ID while referring to the same provider transaction.
                    c.commit();
                    return current;
                }
                if (!"HELD".equals(current.status())) {
                    throw new TicketBookingException(Code.INVALID_BOOKING_STATE,
                            "only an active hold can be confirmed; current status is " + current.status());
                }
                if (current.totalAmount().compareTo(payment.amount()) != 0
                        || !current.currency().equals(payment.currency())) {
                    throw new TicketBookingException(Code.INVALID_PAYMENT_REFERENCE,
                            "verified payment amount or currency does not match booking");
                }
                if (!now.isBefore(current.expiresAt())) {
                    BookingTransitionContext expiryContext = systemExpiryContext(context.correlationId());
                    updateStatus(c, tenant, bookingId, "EXPIRED", now, null, expiryContext);
                    appendLifecycleEvent(c, tenant, expiryContext.actorId(), expiryContext.correlationId(),
                            current.bookingId(), current.eventId(), current.productId(), current.status(), "EXPIRED",
                            current.quantity(), current.totalAmount(), current.currency(), now, expiryContext.reason());
                    c.commit();
                    throw new TicketBookingException(Code.INVALID_BOOKING_STATE,
                            "booking hold expired before payment confirmation");
                }
                String updateBooking = """
                        UPDATE event_ticket_booking
                        SET status = 'CONFIRMED', payment_provider = ?, payment_reference = ?,
                            payment_verification_id = ?, payment_verified_at = ?, updated_at = ?,
                            transition_actor_id = ?, transition_correlation_id = ?,
                            transition_source = ?, transition_reason = ?
                        WHERE tenant_id = ? AND booking_id = ? AND status = 'HELD'
                        """;
                try (PreparedStatement s = c.prepareStatement(updateBooking)) {
                    s.setString(1, payment.provider());
                    s.setString(2, reference);
                    s.setString(3, payment.verificationId());
                    s.setTimestamp(4, Timestamp.from(payment.verifiedAt()));
                    s.setTimestamp(5, Timestamp.from(now));
                    s.setString(6, context.actorId());
                    s.setString(7, context.correlationId());
                    s.setString(8, context.source().name());
                    s.setString(9, context.reason());
                    s.setString(10, tenant);
                    s.setObject(11, bookingId);
                    if (s.executeUpdate() != 1) throw new TicketBookingException(Code.INVALID_BOOKING_STATE,
                            "booking changed while being confirmed");
                }
                try (PreparedStatement s = c.prepareStatement("""
                        UPDATE event_ticket_inventory SET sold_quantity = sold_quantity + ?
                        WHERE tenant_id = ? AND event_id = ? AND product_id = ? AND sold_quantity + ? <= capacity
                        """)) {
                    s.setInt(1, current.quantity());
                    s.setString(2, tenant);
                    s.setString(3, current.eventId());
                    s.setString(4, current.productId());
                    s.setInt(5, current.quantity());
                    if (s.executeUpdate() != 1) throw new TicketBookingException(Code.INSUFFICIENT_INVENTORY,
                            "inventory capacity changed before confirmation");
                }
                appendLifecycleEvent(c, tenant, context.actorId(), context.correlationId(),
                        current.bookingId(), current.eventId(), current.productId(), "HELD", "CONFIRMED",
                        current.quantity(), current.totalAmount(), current.currency(), now, context.reason());
                c.commit();
                return find(tenant, bookingId);
            } catch (RuntimeException | SQLException e) {
                if (!c.isClosed() && c.getAutoCommit() == false) rollback(c, e);
                if (e instanceof TicketBookingException t) throw t;
                if (e instanceof SQLException sql && "23505".equals(sql.getSQLState())) {
                    throw new TicketBookingException(Code.INVALID_PAYMENT_REFERENCE,
                            "payment provider reference has already been applied to another booking", sql);
                }
                if (e instanceof SQLException sql) throw persistence("Unable to confirm ticket booking", sql);
                throw (RuntimeException) e;
            }
        } catch (SQLException e) {
            throw persistence("Unable to open confirmation transaction", e);
        }
    }


    @Override
    public void recordUnappliedPayment(VerifiedPayment payment, String reason, Instant observedAt) {
        Objects.requireNonNull(payment, "payment");
        String reconciliationReason = required(reason, "reason");
        Objects.requireNonNull(observedAt, "observedAt");
        if (reconciliationReason.length() > 500) throw new IllegalArgumentException("reason is too long");
        String insert = """
                INSERT INTO event_ticket_payment_reconciliation
                    (tenant_id, booking_id, payment_provider, payment_reference, payment_verification_id,
                     amount, currency, payment_verified_at, observed_at, status, reason)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'REQUIRES_REVIEW', ?)
                ON CONFLICT (tenant_id, payment_provider, payment_reference) DO NOTHING
                """;
        try (Connection c = dataSource.getConnection()) {
            c.setAutoCommit(false);
            try {
                try (PreparedStatement s = c.prepareStatement("""
                        SELECT status, total_amount, currency FROM event_ticket_booking
                        WHERE tenant_id = ? AND booking_id = ? FOR UPDATE
                        """)) {
                    s.setString(1, payment.tenantId());
                    s.setObject(2, payment.bookingId());
                    try (ResultSet r = s.executeQuery()) {
                        if (!r.next()) {
                            throw new TicketBookingException(Code.BOOKING_NOT_FOUND,
                                    "ticket booking was not found for payment reconciliation");
                        }
                        String bookingStatus = r.getString("status");
                        if (payment.amount().compareTo(r.getBigDecimal("total_amount")) != 0
                                || !payment.currency().equals(r.getString("currency"))) {
                            throw new TicketBookingException(Code.INVALID_PAYMENT_REFERENCE,
                                    "reconciliation payment amount or currency does not match booking");
                        }
                        if (!"EXPIRED".equals(bookingStatus) && !"RELEASED".equals(bookingStatus)) {
                            throw new TicketBookingException(Code.INVALID_BOOKING_STATE,
                                    "only an expired or released booking can enter payment reconciliation");
                        }
                    }
                }
                try (PreparedStatement s = c.prepareStatement(insert)) {
                    s.setString(1, payment.tenantId());
                    s.setObject(2, payment.bookingId());
                    s.setString(3, payment.provider());
                    s.setString(4, payment.reference());
                    s.setString(5, payment.verificationId());
                    s.setBigDecimal(6, payment.amount());
                    s.setString(7, payment.currency());
                    s.setTimestamp(8, Timestamp.from(payment.verifiedAt()));
                    s.setTimestamp(9, Timestamp.from(observedAt));
                    s.setString(10, reconciliationReason);
                    s.executeUpdate();
                }
                try (PreparedStatement s = c.prepareStatement("""
                        SELECT booking_id, amount, currency
                        FROM event_ticket_payment_reconciliation
                        WHERE tenant_id = ? AND payment_provider = ? AND payment_reference = ?
                        """)) {
                    s.setString(1, payment.tenantId());
                    s.setString(2, payment.provider());
                    s.setString(3, payment.reference());
                    try (ResultSet r = s.executeQuery()) {
                        if (!r.next()
                                || !payment.bookingId().equals(r.getObject("booking_id", UUID.class))
                                || payment.amount().compareTo(r.getBigDecimal("amount")) != 0
                                || !payment.currency().equals(r.getString("currency"))) {
                            throw new TicketBookingException(Code.INVALID_PAYMENT_REFERENCE,
                                    "payment reference is already recorded with different reconciliation facts");
                        }
                    }
                }
                c.commit();
            } catch (RuntimeException | SQLException e) {
                rollback(c, e);
                if (e instanceof TicketBookingException t) throw t;
                if (e instanceof SQLException sql) throw persistence("Unable to record payment reconciliation", sql);
                throw (RuntimeException) e;
            }
        } catch (SQLException e) {
            throw persistence("Unable to open payment reconciliation transaction", e);
        }
    }


    @Override
    public void resolvePaymentReconciliation(String tenantId, String paymentProvider, String paymentReference,
                                             String resolutionReference, String resolutionReason, Instant resolvedAt) {
        String tenant = required(tenantId, "tenantId");
        String provider = required(paymentProvider, "paymentProvider");
        String reference = required(paymentReference, "paymentReference");
        String resolutionId = required(resolutionReference, "resolutionReference");
        String reason = required(resolutionReason, "resolutionReason");
        Objects.requireNonNull(resolvedAt, "resolvedAt");
        if (provider.length() > 80 || reference.length() > 240 || resolutionId.length() > 240 || reason.length() > 500) {
            throw new IllegalArgumentException("payment reconciliation resolution field is too long");
        }
        try (Connection c = dataSource.getConnection()) {
            c.setAutoCommit(false);
            try {
                try (PreparedStatement s = c.prepareStatement("""
                        SELECT status, resolution_reference, resolution_reason
                        FROM event_ticket_payment_reconciliation
                        WHERE tenant_id = ? AND payment_provider = ? AND payment_reference = ?
                        FOR UPDATE
                        """)) {
                    s.setString(1, tenant);
                    s.setString(2, provider);
                    s.setString(3, reference);
                    try (ResultSet r = s.executeQuery()) {
                        if (!r.next()) {
                            throw new TicketBookingException(Code.BOOKING_NOT_FOUND,
                                    "payment reconciliation item was not found");
                        }
                        if ("RESOLVED".equals(r.getString("status"))) {
                            if (!resolutionId.equals(r.getString("resolution_reference"))
                                    || !reason.equals(r.getString("resolution_reason"))) {
                                throw new TicketBookingException(Code.INVALID_BOOKING_STATE,
                                        "payment reconciliation item was already resolved differently");
                            }
                            c.commit();
                            return;
                        }
                    }
                }
                try (PreparedStatement s = c.prepareStatement("""
                        UPDATE event_ticket_payment_reconciliation
                        SET status = 'RESOLVED', resolution_reference = ?, resolution_reason = ?, resolved_at = ?
                        WHERE tenant_id = ? AND payment_provider = ? AND payment_reference = ?
                          AND status = 'REQUIRES_REVIEW'
                        """)) {
                    s.setString(1, resolutionId);
                    s.setString(2, reason);
                    s.setTimestamp(3, Timestamp.from(resolvedAt));
                    s.setString(4, tenant);
                    s.setString(5, provider);
                    s.setString(6, reference);
                    if (s.executeUpdate() != 1) {
                        throw new TicketBookingException(Code.INVALID_BOOKING_STATE,
                                "payment reconciliation item changed while being resolved");
                    }
                }
                c.commit();
            } catch (RuntimeException | SQLException e) {
                rollback(c, e);
                if (e instanceof TicketBookingException t) throw t;
                if (e instanceof SQLException sql) throw persistence("Unable to resolve payment reconciliation", sql);
                throw (RuntimeException) e;
            }
        } catch (SQLException e) {
            throw persistence("Unable to open payment reconciliation resolution transaction", e);
        }
    }

    @Override
    public BookingSnapshot release(String tenantId, UUID bookingId, BookingTransitionContext context, Instant now) {
        String tenant = required(tenantId, "tenantId");
        Objects.requireNonNull(context, "context");
        if (context.source() != BookingTransitionContext.Source.USER_COMMAND
                && context.source() != BookingTransitionContext.Source.ADMIN_COMMAND) {
            throw new IllegalArgumentException("release requires a user or administrative command context");
        }
        Objects.requireNonNull(bookingId, "bookingId");
        Objects.requireNonNull(now, "now");
        try (Connection c = dataSource.getConnection()) {
            c.setAutoCommit(false);
            try {
                // Use the same lock order as hold/confirm: inventory row first, booking row second.
                BookingSnapshot current = find(c, tenant, bookingId, false);
                lockInventory(c, tenant, current.eventId(), current.productId());
                current = find(c, tenant, bookingId, true);
                if ("RELEASED".equals(current.status()) || "EXPIRED".equals(current.status())) {
                    c.commit();
                    return current;
                }
                if (!"HELD".equals(current.status())) {
                    throw new TicketBookingException(Code.INVALID_BOOKING_STATE,
                            "only a held booking can be released; refund workflow is separate");
                }
                updateStatus(c, tenant, bookingId, "RELEASED", now, null, context);
                appendLifecycleEvent(c, tenant, context.actorId(), context.correlationId(),
                        current.bookingId(), current.eventId(), current.productId(), current.status(), "RELEASED",
                        current.quantity(), current.totalAmount(), current.currency(), now, context.reason());
                c.commit();
                return find(tenant, bookingId);
            } catch (RuntimeException | SQLException e) {
                rollback(c, e);
                if (e instanceof TicketBookingException t) throw t;
                if (e instanceof SQLException sql) throw persistence("Unable to release ticket booking", sql);
                throw (RuntimeException) e;
            }
        } catch (SQLException e) {
            throw persistence("Unable to open release transaction", e);
        }
    }

    @Override
    public int expireDueHolds(Instant now, int limit, BookingTransitionContext context) {
        Objects.requireNonNull(now, "now");
        requireSource(context, BookingTransitionContext.Source.SYSTEM_EXPIRY);
        if (limit < 1 || limit > 10_000) throw new IllegalArgumentException("limit must be between 1 and 10000");
        String sql = """
                WITH due AS (
                    SELECT tenant_id, booking_id FROM event_ticket_booking
                    WHERE status = 'HELD' AND expires_at <= ?
                    ORDER BY expires_at, tenant_id, booking_id
                    LIMIT ?
                    FOR UPDATE SKIP LOCKED
                )
                UPDATE event_ticket_booking b SET status = 'EXPIRED', updated_at = ?, transition_actor_id = ?,
                    transition_correlation_id = ?, transition_source = ?, transition_reason = ?
                FROM due WHERE b.tenant_id = due.tenant_id AND b.booking_id = due.booking_id
                RETURNING b.tenant_id, b.booking_id, b.event_id, b.product_id, b.quantity,
                          b.total_amount, b.currency, b.status
                """;
        try (Connection c = dataSource.getConnection()) {
            c.setAutoCommit(false);
            try (PreparedStatement s = c.prepareStatement(sql)) {
                s.setTimestamp(1, Timestamp.from(now));
                s.setInt(2, limit);
                s.setTimestamp(3, Timestamp.from(now));
                s.setString(4, context.actorId());
                s.setString(5, context.correlationId());
                s.setString(6, context.source().name());
                s.setString(7, context.reason());
                List<ExpiredBooking> expired = new ArrayList<>();
                try (ResultSet rows = s.executeQuery()) {
                    while (rows.next()) {
                        expired.add(new ExpiredBooking(rows.getString("tenant_id"),
                                rows.getObject("booking_id", UUID.class), rows.getString("event_id"),
                                rows.getString("product_id"), rows.getInt("quantity"),
                                rows.getBigDecimal("total_amount"), rows.getString("currency")));
                    }
                }
                for (ExpiredBooking booking : expired) {
                    appendLifecycleEvent(c, booking.tenantId(), context.actorId(), context.correlationId(),
                            booking.bookingId(), booking.eventId(), booking.productId(), "HELD", "EXPIRED",
                            booking.quantity(), booking.totalAmount(), booking.currency(), now, context.reason());
                }
                c.commit();
                return expired.size();
            } catch (RuntimeException | SQLException e) {
                rollback(c, e);
                if (e instanceof SQLException sqlFailure) throw persistence("Unable to expire due ticket holds", sqlFailure);
                throw (RuntimeException) e;
            }
        } catch (SQLException e) {
            throw persistence("Unable to open expiry transaction", e);
        }
    }

    private boolean reserveIdempotency(Connection c, HoldCommand command) throws SQLException {
        String sql = """
                INSERT INTO event_ticket_idempotency
                    (tenant_id, idempotency_key, request_fingerprint, booking_id, created_at)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT (tenant_id, idempotency_key) DO NOTHING
                """;
        try (PreparedStatement s = c.prepareStatement(sql)) {
            s.setString(1, command.tenantId());
            s.setString(2, command.idempotencyKey());
            s.setString(3, command.requestFingerprint());
            s.setObject(4, command.bookingId());
            s.setTimestamp(5, Timestamp.from(command.createdAt()));
            return s.executeUpdate() == 1;
        }
    }

    private BookingSnapshot findByIdempotency(Connection c, String tenant, String key) throws SQLException {
        try (PreparedStatement s = c.prepareStatement("""
                SELECT request_fingerprint, booking_id FROM event_ticket_idempotency
                WHERE tenant_id = ? AND idempotency_key = ?
                """)) {
            s.setString(1, tenant);
            s.setString(2, key);
            try (ResultSet r = s.executeQuery()) {
                if (!r.next()) throw new TicketBookingException(Code.PERSISTENCE_FAILURE,
                        "idempotency reservation disappeared during transaction");
                String fingerprint = r.getString(1);
                UUID bookingId = r.getObject(2, UUID.class);
                BookingSnapshot booking = find(c, tenant, bookingId, false);
                if (!fingerprint.equals(booking.requestFingerprint())) {
                    throw new TicketBookingException(Code.PERSISTENCE_FAILURE,
                            "idempotency record and booking fingerprint disagree");
                }
                return booking;
            }
        }
    }

    private InventoryRow lockInventory(Connection c, String tenant, String event, String product) throws SQLException {
        try (PreparedStatement s = c.prepareStatement("""
                SELECT currency, unit_price, capacity, sold_quantity, max_per_order
                FROM event_ticket_inventory WHERE tenant_id = ? AND event_id = ? AND product_id = ?
                FOR UPDATE
                """)) {
            s.setString(1, tenant); s.setString(2, event); s.setString(3, product);
            try (ResultSet r = s.executeQuery()) {
                if (!r.next()) return null;
                return new InventoryRow(r.getString(1), r.getBigDecimal(2), r.getInt(3), r.getInt(4), r.getInt(5));
            }
        }
    }


    private int activeHeldQuantity(Connection c, String tenant, String event, String product, Instant now) throws SQLException {
        try (PreparedStatement s = c.prepareStatement("""
                SELECT COALESCE(SUM(quantity), 0) FROM event_ticket_booking
                WHERE tenant_id = ? AND event_id = ? AND product_id = ? AND status = 'HELD' AND expires_at > ?
                """)) {
            s.setString(1, tenant); s.setString(2, event); s.setString(3, product); s.setTimestamp(4, Timestamp.from(now));
            try (ResultSet r = s.executeQuery()) { r.next(); return r.getInt(1); }
        }
    }

    private void updateStatus(Connection c, String tenant, UUID bookingId, String status,
                              Instant now, String paymentReference, BookingTransitionContext context) throws SQLException {
        try (PreparedStatement s = c.prepareStatement("""
                UPDATE event_ticket_booking SET status = ?, updated_at = ?,
                    payment_reference = COALESCE(?, payment_reference),
                    release_reason = CASE WHEN ? = 'RELEASED' THEN COALESCE(?, release_reason) ELSE release_reason END,
                    transition_actor_id = ?, transition_correlation_id = ?, transition_source = ?, transition_reason = ?
                WHERE tenant_id = ? AND booking_id = ?
                """)) {
            s.setString(1, status); s.setTimestamp(2, Timestamp.from(now)); s.setString(3, paymentReference);
             s.setString(4, status); s.setString(5, context.reason()); s.setString(6, context.actorId());
            s.setString(7, context.correlationId()); s.setString(8, context.source().name());
            s.setString(9, context.reason()); s.setString(10, tenant); s.setObject(11, bookingId);
            s.executeUpdate();
        }
    }

    private void appendLifecycleEvent(Connection connection, String tenantId, String actorId,
                                       String correlationId, UUID bookingId, String eventId, String productId,
                                       String previousStatus, String newStatus, int quantity, BigDecimal totalAmount,
                                       String currency, Instant occurredAt, String reason) throws SQLException {
        UUID tenantUuid = Objects.requireNonNull(tenantUuidResolver.resolveTenantUuid(tenantId),
                "tenant UUID resolver returned null");
        UUID eventOccurrenceId = UUID.randomUUID();
        var payload = new TicketBookingLifecycleChanged(eventOccurrenceId, bookingId, eventId, productId,
                previousStatus, newStatus, quantity, totalAmount, currency, occurredAt, actorId, reason);
        var metadata = new EventMetadata(EventId.of(eventOccurrenceId), CorrelationId.of(correlationId), null,
                tenantUuid, null, actorId, occurredAt.toString(), null);
        var envelope = EventEnvelope.of(metadata, payload);
        var entry = new OutboxEntry(UUID.randomUUID(), envelope, occurredAt, occurredAt, 0, false, null);
        outbox.append(connection, List.of(entry));
    }

    private static void requireSource(BookingTransitionContext context, BookingTransitionContext.Source expected) {
        Objects.requireNonNull(context, "context");
        if (context.source() != expected) throw new IllegalArgumentException("transition context source must be " + expected);
    }

    private static BookingTransitionContext systemExpiryContext(String correlationId) {
        return new BookingTransitionContext("service:events-booking-maintenance", correlationId,
                BookingTransitionContext.Source.SYSTEM_EXPIRY, "hold_expired");
    }

    private BookingSnapshot find(String tenant, UUID bookingId) {
        try (Connection c = dataSource.getConnection()) { return find(c, tenant, bookingId, false); }
        catch (SQLException e) { throw persistence("Unable to read ticket booking", e); }
    }

    private BookingSnapshot find(Connection c, String tenant, UUID bookingId, boolean forUpdate) throws SQLException {
        String sql = """
                SELECT booking_id, tenant_id, event_id, product_id, actor_id, correlation_id, idempotency_key,
                       request_fingerprint, sales_channel, quantity, unit_price, total_amount, currency,
                       status, created_at, expires_at, payment_reference, release_reason,
                       payment_provider, payment_verification_id, payment_verified_at
                FROM event_ticket_booking WHERE tenant_id = ? AND booking_id = ?
                """ + (forUpdate ? " FOR UPDATE" : "");
        try (PreparedStatement s = c.prepareStatement(sql)) {
            s.setString(1, tenant); s.setObject(2, bookingId);
            try (ResultSet r = s.executeQuery()) {
                if (!r.next()) throw new TicketBookingException(Code.BOOKING_NOT_FOUND, "ticket booking was not found");
                return snapshot(r);
            }
        }
    }

    private static BookingSnapshot snapshot(ResultSet r) throws SQLException {
        return new BookingSnapshot(r.getObject("booking_id", UUID.class), r.getString("tenant_id"),
                r.getString("event_id"), r.getString("product_id"), r.getString("actor_id"),
                r.getString("correlation_id"), r.getString("idempotency_key"), r.getString("request_fingerprint"),
                r.getString("sales_channel"), r.getInt("quantity"), r.getBigDecimal("unit_price"),
                r.getBigDecimal("total_amount"), r.getString("currency"), r.getString("status"),
                r.getTimestamp("created_at").toInstant(), r.getTimestamp("expires_at").toInstant(),
                r.getString("payment_reference"), r.getString("release_reason"),
                r.getString("payment_provider"), r.getString("payment_verification_id"),
                r.getTimestamp("payment_verified_at") == null ? null : r.getTimestamp("payment_verified_at").toInstant());
    }

    private static void rollback(Connection c, Throwable original) {
        try { c.rollback(); } catch (SQLException rollbackFailure) { original.addSuppressed(rollbackFailure); }
    }

    private static TicketBookingException persistence(String message, SQLException cause) {
        return new TicketBookingException(Code.PERSISTENCE_FAILURE, message, cause);
    }

    private static String required(String value, String field) {
        if (value == null || value.isBlank()) throw new IllegalArgumentException(field + " must not be blank");
        return value.trim();
    }

    private record ExpiredBooking(String tenantId, UUID bookingId, String eventId, String productId,
                                  int quantity, BigDecimal totalAmount, String currency) { }

    private record InventoryRow(String currency, BigDecimal unitPrice, int capacity, int soldQuantity, int maxPerOrder) { }
}
