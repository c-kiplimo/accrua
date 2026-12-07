package com.accrua.ledger

import com.accrua.allocation.Allocation
import com.accrua.common.decimal
import com.accrua.common.instant
import com.accrua.common.long
import com.accrua.common.string
import com.accrua.common.stringOrNull
import com.accrua.common.toDb
import com.accrua.common.uuid
import com.accrua.common.uuidOrNull
import io.r2dbc.spi.Readable
import kotlinx.coroutines.flow.toList
import org.springframework.r2dbc.core.DatabaseClient
import org.springframework.r2dbc.core.awaitOne
import org.springframework.r2dbc.core.awaitRowsUpdated
import org.springframework.r2dbc.core.flow
import org.springframework.stereotype.Component
import org.springframework.stereotype.Repository
import java.math.BigDecimal
import java.time.Clock
import java.time.Instant
import java.util.UUID

/**
 * One immutable balance movement. Credits are positive, debits negative, and
 * [balanceAfter] is the allocation's remaining balance once this entry is applied,
 * so any entry can be audited without replaying the whole history.
 */
data class LedgerEntry(
    val id: UUID,
    val seq: Long,
    val tenantId: String,
    val allocationId: UUID,
    val entryType: LedgerEntryType,
    val amount: BigDecimal,
    val balanceAfter: BigDecimal,
    val referenceId: UUID?,
    val description: String?,
    val sponsorId: String,
    val providerId: String,
    val endUserId: String?,
    val createdAt: Instant,
)

enum class LedgerEntryType {
    /** Initial grant (credit). */
    ALLOCATION,

    /** Consumption by an end user (debit). */
    USAGE,

    /** Time-based decay of unused balance (debit, breakage). */
    DECAY,

    /** Remaining balance forfeited at expiry (debit, breakage). */
    EXPIRATION,

    /** Remaining balance forfeited on cancellation (debit). */
    CANCELLATION,

    /** Manual top-up (credit) or claw-back (debit). */
    ADJUSTMENT,
}

data class LedgerTypeTotal(val entryType: LedgerEntryType, val total: BigDecimal, val count: Long)

@Repository
class LedgerRepository(private val db: DatabaseClient) {

    suspend fun insert(entry: LedgerEntry) {
        db.sql(
            """
            INSERT INTO ledger_entries (id, tenant_id, allocation_id, entry_type, amount, balance_after, reference_id,
                                        description, sponsor_id, provider_id, end_user_id, created_at)
            VALUES (:id, :tenantId, :allocationId, :entryType, :amount, :balanceAfter, :referenceId,
                    :description, :sponsorId, :providerId, :endUserId, :createdAt)
            """,
        )
            .bind("id", entry.id)
            .bind("tenantId", entry.tenantId)
            .bind("allocationId", entry.allocationId)
            .bind("entryType", entry.entryType.name)
            .bind("amount", entry.amount)
            .bind("balanceAfter", entry.balanceAfter)
            .let { if (entry.referenceId == null) it.bindNull("referenceId", UUID::class.java) else it.bind("referenceId", entry.referenceId) }
            .let { if (entry.description == null) it.bindNull("description", String::class.java) else it.bind("description", entry.description) }
            .bind("sponsorId", entry.sponsorId)
            .bind("providerId", entry.providerId)
            .let { if (entry.endUserId == null) it.bindNull("endUserId", String::class.java) else it.bind("endUserId", entry.endUserId) }
            .bind("createdAt", entry.createdAt.toDb())
            .fetch().awaitRowsUpdated()
    }

    /** Entries in posting order, paginated by sequence number (keyset pagination). */
    suspend fun findByAllocation(tenantId: String, allocationId: UUID, afterSeq: Long, limit: Int): List<LedgerEntry> =
        db.sql(
            """
            SELECT * FROM ledger_entries
            WHERE tenant_id = :tenantId AND allocation_id = :allocationId AND seq > :afterSeq
            ORDER BY seq
            LIMIT :limit
            """,
        )
            .bind("tenantId", tenantId)
            .bind("allocationId", allocationId)
            .bind("afterSeq", afterSeq)
            .bind("limit", limit)
            .map { row, _ -> map(row) }
            .flow().toList()

    suspend fun balance(tenantId: String, allocationId: UUID): Pair<BigDecimal, Long> =
        db.sql("SELECT COALESCE(SUM(amount), 0) AS balance, COUNT(*) AS entries FROM ledger_entries WHERE tenant_id = :tenantId AND allocation_id = :allocationId")
            .bind("tenantId", tenantId)
            .bind("allocationId", allocationId)
            .map { row, _ -> row.decimal("balance") to row.long("entries") }
            .awaitOne()

    suspend fun totalsByType(tenantId: String, allocationId: UUID, from: Instant, to: Instant): List<LedgerTypeTotal> =
        db.sql(
            """
            SELECT entry_type, SUM(amount) AS total, COUNT(*) AS entries FROM ledger_entries
            WHERE tenant_id = :tenantId AND allocation_id = :allocationId AND created_at >= :from AND created_at < :to
            GROUP BY entry_type ORDER BY entry_type
            """,
        )
            .bind("tenantId", tenantId)
            .bind("allocationId", allocationId)
            .bind("from", from.toDb())
            .bind("to", to.toDb())
            .map { row, _ -> LedgerTypeTotal(LedgerEntryType.valueOf(row.string("entry_type")), row.decimal("total"), row.long("entries")) }
            .flow().toList()

    /** Balance as of [at]: the sum of every entry posted strictly before it. */
    suspend fun balanceBefore(tenantId: String, allocationId: UUID, at: Instant): BigDecimal =
        db.sql("SELECT COALESCE(SUM(amount), 0) AS balance FROM ledger_entries WHERE tenant_id = :tenantId AND allocation_id = :allocationId AND created_at < :at")
            .bind("tenantId", tenantId)
            .bind("allocationId", allocationId)
            .bind("at", at.toDb())
            .map { row, _ -> row.decimal("balance") }
            .awaitOne()

    private fun map(row: Readable) = LedgerEntry(
        id = row.uuid("id"),
        seq = row.long("seq"),
        tenantId = row.string("tenant_id"),
        allocationId = row.uuid("allocation_id"),
        entryType = LedgerEntryType.valueOf(row.string("entry_type")),
        amount = row.decimal("amount"),
        balanceAfter = row.decimal("balance_after"),
        referenceId = row.uuidOrNull("reference_id"),
        description = row.stringOrNull("description"),
        sponsorId = row.string("sponsor_id"),
        providerId = row.string("provider_id"),
        endUserId = row.stringOrNull("end_user_id"),
        createdAt = row.instant("created_at"),
    )
}

/**
 * Writes ledger entries for allocation state changes. Must run inside the transaction
 * that persists the allocation so the ledger and the balance can never diverge.
 */
@Component
class LedgerWriter(
    private val ledger: LedgerRepository,
    private val clock: Clock,
) {
    suspend fun record(
        allocation: Allocation,
        type: LedgerEntryType,
        amount: BigDecimal,
        referenceId: UUID? = null,
        description: String? = null,
        endUserId: String? = null,
    ) {
        if (amount.signum() == 0) return
        ledger.insert(
            LedgerEntry(
                id = UUID.randomUUID(),
                seq = 0,
                tenantId = allocation.tenantId,
                allocationId = allocation.id,
                entryType = type,
                amount = amount,
                balanceAfter = allocation.remainingAmount,
                referenceId = referenceId,
                description = description,
                sponsorId = allocation.sponsorId,
                providerId = allocation.providerId,
                endUserId = endUserId,
                createdAt = clock.instant(),
            ),
        )
    }
}
