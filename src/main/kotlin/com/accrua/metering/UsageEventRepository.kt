package com.accrua.metering

import com.accrua.common.JsonColumns
import com.accrua.common.decimal
import com.accrua.common.instant
import com.accrua.common.long
import com.accrua.common.string
import com.accrua.common.toDb
import com.accrua.common.uuid
import com.accrua.meter.UsageAggregate
import io.r2dbc.spi.Readable
import kotlinx.coroutines.flow.toList
import org.springframework.r2dbc.core.DatabaseClient
import org.springframework.r2dbc.core.awaitOne
import org.springframework.r2dbc.core.awaitOneOrNull
import org.springframework.r2dbc.core.flow
import org.springframework.stereotype.Repository
import java.math.BigDecimal
import java.math.RoundingMode
import java.time.Instant
import java.time.LocalDate
import java.util.UUID

data class UsageSummary(
    val allocationId: UUID,
    val from: Instant,
    val to: Instant,
    val eventCount: Long,
    val totalAmount: BigDecimal,
    val averageAmount: BigDecimal,
    val maxAmount: BigDecimal,
)

data class DailyUsage(val day: LocalDate, val total: BigDecimal)

@Repository
class UsageEventRepository(
    private val db: DatabaseClient,
    private val json: JsonColumns,
) {
    /**
     * Inserts the event unless the (tenant, idempotency key) pair already exists.
     * Returns false on conflict: the unique constraint is the final arbiter of exactly-once,
     * even if two requests with the same key race on different allocations or instances.
     */
    suspend fun insertIfAbsent(e: UsageEvent): Boolean =
        db.sql(
            """
            INSERT INTO usage_events (id, tenant_id, allocation_id, meter_id, end_user_id, event_type, amount, occurred_at,
                                      received_at, idempotency_key, metadata)
            VALUES (:id, :tenantId, :allocationId, :meterId, :endUserId, :eventType, :amount, :occurredAt,
                    :receivedAt, :idempotencyKey, :metadata)
            ON CONFLICT (tenant_id, idempotency_key) DO NOTHING
            RETURNING id
            """,
        )
            .bind("id", e.id)
            .bind("tenantId", e.tenantId)
            .bind("allocationId", e.allocationId)
            .bind("meterId", e.meterId)
            .bind("endUserId", e.endUserId)
            .bind("eventType", e.eventType)
            .bind("amount", e.amount)
            .bind("occurredAt", e.occurredAt.toDb())
            .bind("receivedAt", e.receivedAt.toDb())
            .bind("idempotencyKey", e.idempotencyKey)
            .bind("metadata", json.write(e.metadata))
            .map { row, _ -> row.uuid("id") }
            .awaitOneOrNull() != null

    suspend fun findByIdempotencyKey(tenantId: String, key: String): UsageEvent? =
        db.sql("SELECT * FROM usage_events WHERE tenant_id = :tenantId AND idempotency_key = :key")
            .bind("tenantId", tenantId)
            .bind("key", key)
            .map { row, _ -> map(row) }
            .awaitOneOrNull()

    suspend fun findByAllocation(tenantId: String, allocationId: UUID, from: Instant, to: Instant, limit: Int): List<UsageEvent> =
        db.sql(
            """
            SELECT * FROM usage_events
            WHERE tenant_id = :tenantId AND allocation_id = :allocationId AND occurred_at >= :from AND occurred_at < :to
            ORDER BY occurred_at DESC, id
            LIMIT :limit
            """,
        )
            .bind("tenantId", tenantId)
            .bind("allocationId", allocationId)
            .bind("from", from.toDb())
            .bind("to", to.toDb())
            .bind("limit", limit)
            .map { row, _ -> map(row) }
            .flow().toList()

    suspend fun findByEndUser(tenantId: String, endUserId: String, limit: Int): List<UsageEvent> =
        db.sql("SELECT * FROM usage_events WHERE tenant_id = :tenantId AND end_user_id = :endUserId ORDER BY occurred_at DESC, id LIMIT :limit")
            .bind("tenantId", tenantId)
            .bind("endUserId", endUserId)
            .bind("limit", limit)
            .map { row, _ -> map(row) }
            .flow().toList()

    suspend fun summarize(tenantId: String, allocationId: UUID, from: Instant, to: Instant): UsageSummary =
        db.sql(
            """
            SELECT COUNT(*) AS c, COALESCE(SUM(amount), 0) AS s, COALESCE(MAX(amount), 0) AS m
            FROM usage_events
            WHERE tenant_id = :tenantId AND allocation_id = :allocationId AND occurred_at >= :from AND occurred_at < :to
            """,
        )
            .bind("tenantId", tenantId)
            .bind("allocationId", allocationId)
            .bind("from", from.toDb())
            .bind("to", to.toDb())
            .map { row, _ ->
                val count = row.long("c")
                val sum = row.decimal("s")
                UsageSummary(
                    allocationId = allocationId,
                    from = from,
                    to = to,
                    eventCount = count,
                    totalAmount = sum,
                    averageAmount = if (count == 0L) BigDecimal.ZERO else sum.divide(BigDecimal.valueOf(count), 4, RoundingMode.HALF_UP),
                    maxAmount = row.decimal("m"),
                )
            }
            .awaitOne()

    /** Usage of one end user on one allocation in [from, to). Used by the rules engine. */
    suspend fun sumForEndUser(tenantId: String, allocationId: UUID, endUserId: String, from: Instant, to: Instant): BigDecimal =
        db.sql(
            """
            SELECT COALESCE(SUM(amount), 0) AS s FROM usage_events
            WHERE tenant_id = :tenantId AND allocation_id = :allocationId AND end_user_id = :endUserId
              AND occurred_at >= :from AND occurred_at < :to
            """,
        )
            .bind("tenantId", tenantId)
            .bind("allocationId", allocationId)
            .bind("endUserId", endUserId)
            .bind("from", from.toDb())
            .bind("to", to.toDb())
            .map { row, _ -> row.decimal("s") }
            .awaitOne()

    suspend fun sumForAllocation(tenantId: String, allocationId: UUID, from: Instant, to: Instant): BigDecimal =
        db.sql(
            """
            SELECT COALESCE(SUM(amount), 0) AS s FROM usage_events
            WHERE tenant_id = :tenantId AND allocation_id = :allocationId AND occurred_at >= :from AND occurred_at < :to
            """,
        )
            .bind("tenantId", tenantId)
            .bind("allocationId", allocationId)
            .bind("from", from.toDb())
            .bind("to", to.toDb())
            .map { row, _ -> row.decimal("s") }
            .awaitOne()

    /** Daily totals of one end user on one allocation (UTC days), oldest first. */
    suspend fun dailyTotals(tenantId: String, allocationId: UUID, endUserId: String, from: Instant, to: Instant): List<DailyUsage> =
        db.sql(
            """
            SELECT CAST((occurred_at AT TIME ZONE 'UTC') AS DATE) AS day, SUM(amount) AS total
            FROM usage_events
            WHERE tenant_id = :tenantId AND allocation_id = :allocationId AND end_user_id = :endUserId
              AND occurred_at >= :from AND occurred_at < :to
            GROUP BY day ORDER BY day
            """,
        )
            .bind("tenantId", tenantId)
            .bind("allocationId", allocationId)
            .bind("endUserId", endUserId)
            .bind("from", from.toDb())
            .bind("to", to.toDb())
            .map { row, _ -> DailyUsage(row.get("day", LocalDate::class.java)!!, row.decimal("total")) }
            .flow().toList()

    /** Count and mean of the most recent [window] events on an allocation, excluding [excludeEventId]. */
    suspend fun recentEventStats(tenantId: String, allocationId: UUID, excludeEventId: UUID, window: Int): Pair<Long, BigDecimal> =
        db.sql(
            """
            SELECT COUNT(*) AS c, COALESCE(AVG(amount), 0) AS a FROM (
                SELECT amount FROM usage_events
                WHERE tenant_id = :tenantId AND allocation_id = :allocationId AND id <> :excludeId
                ORDER BY occurred_at DESC
                LIMIT :window
            ) recent
            """,
        )
            .bind("tenantId", tenantId)
            .bind("allocationId", allocationId)
            .bind("excludeId", excludeEventId)
            .bind("window", window)
            .map { row, _ -> row.long("c") to row.decimal("a") }
            .awaitOne()

    /**
     * Billing aggregates per meter for every allocation of a sponsor in [from, to).
     * LATEST picks the amount of the most recent event in the period.
     */
    suspend fun aggregateForSponsor(tenantId: String, sponsorId: String, from: Instant, to: Instant): Map<UUID, UsageAggregate> =
        db.sql(
            """
            SELECT e.meter_id,
                   SUM(e.amount) AS s, COUNT(*) AS c, MAX(e.amount) AS m, AVG(e.amount) AS a,
                   (ARRAY_AGG(e.amount ORDER BY e.occurred_at DESC, e.id DESC))[1] AS l
            FROM usage_events e
            JOIN allocations a ON a.id = e.allocation_id
            WHERE e.tenant_id = :tenantId AND a.sponsor_id = :sponsorId AND e.occurred_at >= :from AND e.occurred_at < :to
            GROUP BY e.meter_id
            """,
        )
            .bind("tenantId", tenantId)
            .bind("sponsorId", sponsorId)
            .bind("from", from.toDb())
            .bind("to", to.toDb())
            .map { row, _ ->
                row.uuid("meter_id") to UsageAggregate(
                    sum = row.decimal("s"),
                    count = row.long("c"),
                    max = row.decimal("m"),
                    average = row.decimal("a").setScale(4, RoundingMode.HALF_UP),
                    latest = row.decimal("l"),
                )
            }
            .flow().toList().toMap()

    /** (tenant, sponsor) pairs with any usage in [from, to); drives scheduled invoicing. */
    suspend fun sponsorsWithUsage(from: Instant, to: Instant): List<Pair<String, String>> =
        db.sql(
            """
            SELECT DISTINCT e.tenant_id, a.sponsor_id
            FROM usage_events e JOIN allocations a ON a.id = e.allocation_id
            WHERE e.occurred_at >= :from AND e.occurred_at < :to
            """,
        )
            .bind("from", from.toDb())
            .bind("to", to.toDb())
            .map { row, _ -> row.string("tenant_id") to row.string("sponsor_id") }
            .flow().toList()

    private fun map(row: Readable) = UsageEvent(
        id = row.uuid("id"),
        tenantId = row.string("tenant_id"),
        allocationId = row.uuid("allocation_id"),
        meterId = row.uuid("meter_id"),
        endUserId = row.string("end_user_id"),
        eventType = row.string("event_type"),
        amount = row.decimal("amount"),
        occurredAt = row.instant("occurred_at"),
        receivedAt = row.instant("received_at"),
        idempotencyKey = row.string("idempotency_key"),
        metadata = json.readMap(row, "metadata"),
    )
}
