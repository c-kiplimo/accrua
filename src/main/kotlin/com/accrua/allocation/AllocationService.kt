package com.accrua.allocation

import com.accrua.common.InvalidStateException
import com.accrua.common.NotFoundException
import com.accrua.config.AccruaProperties
import com.accrua.ledger.LedgerEntry
import com.accrua.ledger.LedgerEntryType
import com.accrua.ledger.LedgerRepository
import com.accrua.ledger.LedgerWriter
import com.accrua.meter.MeterRepository
import com.accrua.outbox.DomainEventPublisher
import org.springframework.stereotype.Service
import org.springframework.transaction.reactive.TransactionalOperator
import org.springframework.transaction.reactive.executeAndAwait
import java.math.BigDecimal
import java.time.Clock
import java.time.Instant
import java.util.UUID

@Service
class AllocationService(
    private val allocations: AllocationRepository,
    private val meters: MeterRepository,
    private val ledger: LedgerRepository,
    private val ledgerWriter: LedgerWriter,
    private val events: DomainEventPublisher,
    private val tx: TransactionalOperator,
    private val properties: AccruaProperties,
    private val clock: Clock,
) {
    suspend fun create(tenantId: String, request: CreateAllocationRequest): Allocation {
        val meter = meters.findById(tenantId, request.meterId) ?: throw NotFoundException("Meter", request.meterId)
        if (!meter.active) throw InvalidStateException("Meter '${meter.code}' is inactive")
        val allocation = Allocation.create(
            tenantId = tenantId,
            sponsorId = request.sponsorId,
            providerId = request.providerId,
            meterId = request.meterId,
            totalAmount = request.totalAmount,
            decayPolicy = request.decay ?: DecayPolicy.NONE,
            expiresAt = request.expiresAt,
            metadata = request.metadata,
            now = clock.instant(),
        )
        return tx.executeAndAwait {
            allocations.insert(allocation)
            ledgerWriter.record(allocation, LedgerEntryType.ALLOCATION, allocation.totalAmount, description = "Initial grant")
            publish(allocation, "allocation.created")
            allocation
        }
    }

    suspend fun get(tenantId: String, id: UUID): Allocation =
        allocations.findById(tenantId, id) ?: throw NotFoundException("Allocation", id)

    suspend fun list(tenantId: String, filter: AllocationFilter): List<Allocation> = allocations.find(tenantId, filter)

    suspend fun suspend(tenantId: String, id: UUID): Allocation =
        transition(tenantId, id, "allocation.suspended") { it.suspend(clock.instant()) }

    suspend fun reactivate(tenantId: String, id: UUID): Allocation =
        transition(tenantId, id, "allocation.reactivated") { it.reactivate(clock.instant()) }

    suspend fun cancel(tenantId: String, id: UUID): Allocation =
        transition(tenantId, id, "allocation.cancelled") { current ->
            current.cancel(clock.instant()).also { cancelled ->
                ledgerWriter.record(cancelled, LedgerEntryType.CANCELLATION, -current.remainingAmount, description = "Remaining balance forfeited on cancellation")
            }
        }

    suspend fun adjust(tenantId: String, id: UUID, request: AdjustmentRequest): Allocation =
        transition(tenantId, id, "allocation.adjusted") { current ->
            current.adjust(request.amount, clock.instant()).also { adjusted ->
                ledgerWriter.record(adjusted, LedgerEntryType.ADJUSTMENT, request.amount, description = request.reason)
            }
        }

    suspend fun ledger(tenantId: String, id: UUID, afterSeq: Long, limit: Int): List<LedgerEntry> {
        get(tenantId, id)
        return ledger.findByAllocation(tenantId, id, afterSeq, limit)
    }

    /** Opening/closing balance and movements per entry type over a time window. */
    suspend fun statement(tenantId: String, id: UUID, from: Instant, to: Instant): LedgerStatement {
        require(from.isBefore(to)) { "'from' must be before 'to'" }
        get(tenantId, id)
        val opening = ledger.balanceBefore(tenantId, id, from)
        val totals = ledger.totalsByType(tenantId, id, from, to)
        val net = totals.fold(BigDecimal.ZERO) { acc, t -> acc + t.total }
        return LedgerStatement(
            allocationId = id,
            from = from,
            to = to,
            openingBalance = opening,
            closingBalance = opening + net,
            credits = totals.filter { it.total > BigDecimal.ZERO }.fold(BigDecimal.ZERO) { acc, t -> acc + t.total },
            debits = totals.filter { it.total < BigDecimal.ZERO }.fold(BigDecimal.ZERO) { acc, t -> acc + t.total.abs() },
            byType = totals.associate { it.entryType to it.total },
            entryCount = totals.sumOf { it.count },
        )
    }

    /**
     * Verifies the core accounting invariant: replaying the ledger yields exactly the
     * balance stored on the allocation. A mismatch indicates a bug and should page someone.
     */
    suspend fun reconcile(tenantId: String, id: UUID): Reconciliation {
        val allocation = get(tenantId, id)
        val (ledgerBalance, entries) = ledger.balance(tenantId, id)
        val difference = allocation.remainingAmount - ledgerBalance
        return Reconciliation(
            allocationId = id,
            allocationBalance = allocation.remainingAmount,
            ledgerBalance = ledgerBalance,
            difference = difference,
            balanced = difference.signum() == 0,
            ledgerEntries = entries,
        )
    }

    private suspend fun transition(
        tenantId: String,
        id: UUID,
        eventType: String,
        change: suspend (Allocation) -> Allocation,
    ): Allocation = tx.executeAndAwait {
        val current = allocations.findByIdForUpdate(tenantId, id) ?: throw NotFoundException("Allocation", id)
        val updated = allocations.update(change(current))
        publish(updated, eventType)
        updated
    }

    internal suspend fun publish(allocation: Allocation, eventType: String) {
        events.publish(
            tenantId = allocation.tenantId,
            aggregateType = "allocation",
            aggregateId = allocation.id,
            eventType = eventType,
            topic = properties.kafka.topics.allocationEvents,
            messageKey = allocation.id.toString(),
            data = AllocationSnapshot.of(allocation),
        )
    }
}

data class AllocationSnapshot(
    val allocationId: UUID,
    val sponsorId: String,
    val providerId: String,
    val meterId: UUID,
    val status: AllocationStatus,
    val totalAmount: BigDecimal,
    val usedAmount: BigDecimal,
    val forfeitedAmount: BigDecimal,
    val remainingAmount: BigDecimal,
) {
    companion object {
        fun of(a: Allocation) = AllocationSnapshot(
            a.id, a.sponsorId, a.providerId, a.meterId, a.status, a.totalAmount, a.usedAmount, a.forfeitedAmount, a.remainingAmount,
        )
    }
}

data class LedgerStatement(
    val allocationId: UUID,
    val from: Instant,
    val to: Instant,
    val openingBalance: BigDecimal,
    val closingBalance: BigDecimal,
    val credits: BigDecimal,
    val debits: BigDecimal,
    val byType: Map<LedgerEntryType, BigDecimal>,
    val entryCount: Long,
)

data class Reconciliation(
    val allocationId: UUID,
    val allocationBalance: BigDecimal,
    val ledgerBalance: BigDecimal,
    val difference: BigDecimal,
    val balanced: Boolean,
    val ledgerEntries: Long,
)
