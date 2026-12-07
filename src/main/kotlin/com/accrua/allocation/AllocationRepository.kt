package com.accrua.allocation

import com.accrua.common.JsonColumns
import com.accrua.common.decimal
import com.accrua.common.instant
import com.accrua.common.instantOrNull
import com.accrua.common.long
import com.accrua.common.string
import com.accrua.common.toDb
import com.accrua.common.uuid
import io.r2dbc.spi.Readable
import kotlinx.coroutines.flow.toList
import org.springframework.dao.OptimisticLockingFailureException
import org.springframework.r2dbc.core.DatabaseClient
import org.springframework.r2dbc.core.awaitOneOrNull
import org.springframework.r2dbc.core.awaitRowsUpdated
import org.springframework.r2dbc.core.flow
import org.springframework.stereotype.Repository
import java.time.Instant
import java.time.OffsetDateTime
import java.util.UUID

data class AllocationFilter(
    val sponsorId: String? = null,
    val providerId: String? = null,
    val status: AllocationStatus? = null,
    val limit: Int = 50,
    val offset: Int = 0,
)

@Repository
class AllocationRepository(
    private val db: DatabaseClient,
    private val json: JsonColumns,
) {
    suspend fun insert(a: Allocation) {
        db.sql(
            """
            INSERT INTO allocations (id, tenant_id, sponsor_id, provider_id, meter_id, total_amount, used_amount, forfeited_amount,
                                     status, decay_type, decay_rate, last_decayed_at, expires_at, metadata, created_at, updated_at, version)
            VALUES (:id, :tenantId, :sponsorId, :providerId, :meterId, :total, :used, :forfeited,
                    :status, :decayType, :decayRate, :lastDecayedAt, :expiresAt, :metadata, :createdAt, :updatedAt, 0)
            """,
        )
            .bind("id", a.id)
            .bind("tenantId", a.tenantId)
            .bind("sponsorId", a.sponsorId)
            .bind("providerId", a.providerId)
            .bind("meterId", a.meterId)
            .bind("total", a.totalAmount)
            .bind("used", a.usedAmount)
            .bind("forfeited", a.forfeitedAmount)
            .bind("status", a.status.name)
            .bind("decayType", a.decayPolicy.type.name)
            .bind("decayRate", a.decayPolicy.ratePerDay)
            .bind("lastDecayedAt", a.lastDecayedAt.toDb())
            .let { if (a.expiresAt == null) it.bindNull("expiresAt", OffsetDateTime::class.java) else it.bind("expiresAt", a.expiresAt.toDb()) }
            .bind("metadata", json.write(a.metadata))
            .bind("createdAt", a.createdAt.toDb())
            .bind("updatedAt", a.updatedAt.toDb())
            .fetch().awaitRowsUpdated()
    }

    /**
     * Persists a modified allocation using optimistic locking on `version`.
     * Returns the allocation with its new version.
     */
    suspend fun update(a: Allocation): Allocation {
        val rows = db.sql(
            """
            UPDATE allocations
            SET total_amount = :total, used_amount = :used, forfeited_amount = :forfeited, status = :status,
                last_decayed_at = :lastDecayedAt, updated_at = :updatedAt, version = version + 1
            WHERE id = :id AND tenant_id = :tenantId AND version = :version
            """,
        )
            .bind("total", a.totalAmount)
            .bind("used", a.usedAmount)
            .bind("forfeited", a.forfeitedAmount)
            .bind("status", a.status.name)
            .bind("lastDecayedAt", a.lastDecayedAt.toDb())
            .bind("updatedAt", a.updatedAt.toDb())
            .bind("id", a.id)
            .bind("tenantId", a.tenantId)
            .bind("version", a.version)
            .fetch().awaitRowsUpdated()
        if (rows == 0L) throw OptimisticLockingFailureException("Allocation ${a.id} was modified concurrently")
        return a.copy(version = a.version + 1)
    }

    suspend fun findById(tenantId: String, id: UUID): Allocation? =
        db.sql("SELECT * FROM allocations WHERE tenant_id = :tenantId AND id = :id")
            .bind("tenantId", tenantId)
            .bind("id", id)
            .map { row, _ -> map(row) }
            .awaitOneOrNull()

    /**
     * Loads the allocation and takes a row lock until the surrounding transaction ends.
     * Serialises all balance mutations of one allocation, so rule checks and debits
     * see a consistent balance even under heavy concurrency.
     */
    suspend fun findByIdForUpdate(tenantId: String, id: UUID): Allocation? =
        db.sql("SELECT * FROM allocations WHERE tenant_id = :tenantId AND id = :id FOR UPDATE")
            .bind("tenantId", tenantId)
            .bind("id", id)
            .map { row, _ -> map(row) }
            .awaitOneOrNull()

    suspend fun find(tenantId: String, filter: AllocationFilter): List<Allocation> =
        db.sql(
            """
            SELECT * FROM allocations
            WHERE tenant_id = :tenantId
              AND (CAST(:sponsorId AS VARCHAR) IS NULL OR sponsor_id = :sponsorId)
              AND (CAST(:providerId AS VARCHAR) IS NULL OR provider_id = :providerId)
              AND (CAST(:status AS VARCHAR) IS NULL OR status = :status)
            ORDER BY created_at DESC, id
            LIMIT :limit OFFSET :offset
            """,
        )
            .bind("tenantId", tenantId)
            .let { if (filter.sponsorId == null) it.bindNull("sponsorId", String::class.java) else it.bind("sponsorId", filter.sponsorId) }
            .let { if (filter.providerId == null) it.bindNull("providerId", String::class.java) else it.bind("providerId", filter.providerId) }
            .let { if (filter.status == null) it.bindNull("status", String::class.java) else it.bind("status", filter.status.name) }
            .bind("limit", filter.limit)
            .bind("offset", filter.offset)
            .map { row, _ -> map(row) }
            .flow().toList()

    /**
     * Active, decaying allocations whose last decay is older than [cutoff], locked with
     * `SKIP LOCKED` so several instances can run the decay job in parallel safely.
     * Keyset pagination on `id` guarantees each allocation is visited once per run.
     */
    suspend fun lockDecayDue(cutoff: Instant, afterId: UUID?, limit: Int): List<Allocation> =
        db.sql(
            """
            SELECT * FROM allocations
            WHERE status = 'ACTIVE' AND decay_type <> 'NONE' AND last_decayed_at <= :cutoff
              AND (CAST(:afterId AS UUID) IS NULL OR id > :afterId)
            ORDER BY id
            LIMIT :limit
            FOR UPDATE SKIP LOCKED
            """,
        )
            .bind("cutoff", cutoff.toDb())
            .let { if (afterId == null) it.bindNull("afterId", UUID::class.java) else it.bind("afterId", afterId) }
            .bind("limit", limit)
            .map { row, _ -> map(row) }
            .flow().toList()

    suspend fun lockExpiryDue(now: Instant, afterId: UUID?, limit: Int): List<Allocation> =
        db.sql(
            """
            SELECT * FROM allocations
            WHERE status IN ('ACTIVE', 'SUSPENDED', 'DEPLETED') AND expires_at IS NOT NULL AND expires_at <= :now
              AND (CAST(:afterId AS UUID) IS NULL OR id > :afterId)
            ORDER BY id
            LIMIT :limit
            FOR UPDATE SKIP LOCKED
            """,
        )
            .bind("now", now.toDb())
            .let { if (afterId == null) it.bindNull("afterId", UUID::class.java) else it.bind("afterId", afterId) }
            .bind("limit", limit)
            .map { row, _ -> map(row) }
            .flow().toList()

    private fun map(row: Readable) = Allocation(
        id = row.uuid("id"),
        tenantId = row.string("tenant_id"),
        sponsorId = row.string("sponsor_id"),
        providerId = row.string("provider_id"),
        meterId = row.uuid("meter_id"),
        totalAmount = row.decimal("total_amount"),
        usedAmount = row.decimal("used_amount"),
        forfeitedAmount = row.decimal("forfeited_amount"),
        status = AllocationStatus.valueOf(row.string("status")),
        decayPolicy = DecayPolicy(DecayType.valueOf(row.string("decay_type")), row.decimal("decay_rate")),
        lastDecayedAt = row.instant("last_decayed_at"),
        expiresAt = row.instantOrNull("expires_at"),
        metadata = json.readMap(row, "metadata"),
        createdAt = row.instant("created_at"),
        updatedAt = row.instant("updated_at"),
        version = row.long("version"),
    )
}
