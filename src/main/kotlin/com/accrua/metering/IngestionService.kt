package com.accrua.metering

import com.accrua.allocation.Allocation
import com.accrua.allocation.AllocationRepository
import com.accrua.allocation.AllocationStatus
import com.accrua.common.BadRequestException
import com.accrua.config.AccruaProperties
import com.accrua.ledger.LedgerEntryType
import com.accrua.ledger.LedgerWriter
import com.accrua.meter.MeterRepository
import com.accrua.outbox.DomainEventPublisher
import com.accrua.rules.RuleContext
import com.accrua.rules.RuleEngine
import com.accrua.rules.RuleRepository
import com.accrua.rules.UsageStats
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Timer
import org.slf4j.LoggerFactory
import org.springframework.stereotype.Service
import org.springframework.transaction.reactive.TransactionalOperator
import org.springframework.transaction.reactive.executeAndAwait
import java.math.BigDecimal
import java.time.Clock
import java.time.Instant
import java.util.UUID

data class IngestCommand(
    val allocationId: UUID,
    val meterId: UUID,
    val endUserId: String,
    val eventType: String,
    val amount: BigDecimal,
    val occurredAt: Instant?,
    val idempotencyKey: String?,
    val metadata: Map<String, Any>,
)

/**
 * The synchronous write path of the metering pipeline.
 *
 * For each event, inside ONE database transaction:
 *  1. lock the allocation row (`SELECT … FOR UPDATE`) to serialise balance changes,
 *  2. deduplicate on (tenant, idempotency key),
 *  3. validate meter, allocation status and expiry,
 *  4. evaluate the tenant's rules,
 *  5. insert the event, debit the allocation, append a USAGE ledger entry,
 *  6. write a `usage.recorded` message to the outbox.
 *
 * Either all of it commits or none of it does: there is no window in which an event is
 * stored but not debited, or debited but not announced. Rejections happen before any
 * write, so a rejected event leaves no trace and can be retried after the cause is fixed.
 */
@Service
class IngestionService(
    private val allocations: AllocationRepository,
    private val meters: MeterRepository,
    private val events: UsageEventRepository,
    private val rules: RuleRepository,
    private val ledger: LedgerWriter,
    private val publisher: DomainEventPublisher,
    private val cache: IdempotencyCache,
    private val tx: TransactionalOperator,
    private val properties: AccruaProperties,
    private val clock: Clock,
    private val meterRegistry: MeterRegistry,
) {
    private val log = LoggerFactory.getLogger(javaClass)
    private val ruleEngine = RuleEngine()
    private val latency = Timer.builder("accrua.events.ingest.latency")
        .description("End-to-end latency of ingesting one usage event")
        .register(meterRegistry)

    suspend fun ingest(tenantId: String, command: IngestCommand): EventReceipt {
        val sample = Timer.start(meterRegistry)
        val receipt = ingestInternal(tenantId, command)
        sample.stop(latency)
        meterRegistry.counter(
            "accrua.events.ingested",
            "status", receipt.status.name.lowercase(),
            "reason", receipt.reason ?: "none",
        ).increment()
        if (receipt.status == EventStatus.ACCEPTED) {
            meterRegistry.counter("accrua.events.units", "meter", command.meterId.toString()).increment(command.amount.toDouble())
        }
        return receipt
    }

    /** Ingests up to `accrua.ingestion.max-batch-size` events; each event commits independently. */
    suspend fun ingestBatch(tenantId: String, commands: List<IngestCommand>): BatchReceipt {
        if (commands.isEmpty()) throw BadRequestException("empty_batch", "A batch must contain at least one event")
        if (commands.size > properties.ingestion.maxBatchSize) {
            throw BadRequestException("batch_too_large", "A batch may contain at most ${properties.ingestion.maxBatchSize} events")
        }
        val receipts = commands.map { ingest(tenantId, it) }
        return BatchReceipt(
            total = receipts.size,
            accepted = receipts.count { it.status == EventStatus.ACCEPTED },
            duplicates = receipts.count { it.status == EventStatus.DUPLICATE },
            rejected = receipts.count { it.status == EventStatus.REJECTED },
            receipts = receipts,
        )
    }

    private suspend fun ingestInternal(tenantId: String, cmd: IngestCommand): EventReceipt {
        val now = clock.instant()
        val key = cmd.idempotencyKey?.takeIf { it.isNotBlank() } ?: UUID.randomUUID().toString()
        val occurredAt = cmd.occurredAt ?: now
        val fingerprint = UsageEvent.fingerprint(cmd.allocationId, cmd.meterId, cmd.endUserId, cmd.eventType, cmd.amount)

        if (occurredAt.isAfter(now.plus(properties.ingestion.maxFutureSkew))) {
            return rejected(key, RejectionReason.EVENT_IN_FUTURE, "occurred_at is in the future")
        }
        if (occurredAt.isBefore(now.minus(properties.ingestion.maxEventAge))) {
            return rejected(key, RejectionReason.EVENT_TOO_OLD, "occurred_at is older than ${properties.ingestion.maxEventAge.toDays()} days")
        }

        cache.get(tenantId, key)?.let { cached -> return duplicate(key, cached.eventId, cached.fingerprint, fingerprint) }

        val receipt = tx.executeAndAwait { process(tenantId, cmd, key, occurredAt, fingerprint, now) }

        if (receipt.status == EventStatus.ACCEPTED && receipt.eventId != null) {
            cache.put(tenantId, key, CachedReceipt(receipt.eventId, fingerprint))
        }
        return receipt
    }

    private suspend fun process(
        tenantId: String,
        cmd: IngestCommand,
        key: String,
        occurredAt: Instant,
        fingerprint: String,
        now: Instant,
    ): EventReceipt {
        val allocation = allocations.findByIdForUpdate(tenantId, cmd.allocationId)
            ?: return rejected(key, RejectionReason.ALLOCATION_NOT_FOUND, "Allocation ${cmd.allocationId} not found")

        events.findByIdempotencyKey(tenantId, key)?.let { existing ->
            return duplicate(key, existing.id, existing.fingerprint, fingerprint)
        }

        validate(tenantId, allocation, cmd, key, now)?.let { return it }

        val evaluation = ruleEngine.evaluate(
            rules.findApplicable(tenantId, allocation.id, cmd.meterId),
            RuleContext(cmd.amount, allocation.totalAmount, occurredAt),
            statsFor(tenantId, allocation.id, cmd.endUserId),
        )
        evaluation.rejection?.let { return rejected(key, RejectionReason.RULE_VIOLATION, it.message) }

        if (allocation.remainingAmount < cmd.amount) {
            return rejected(
                key,
                RejectionReason.INSUFFICIENT_BALANCE,
                "Requested ${cmd.amount.toPlainString()} but only ${allocation.remainingAmount.toPlainString()} remaining",
            )
        }

        val event = UsageEvent(
            id = UUID.randomUUID(),
            tenantId = tenantId,
            allocationId = allocation.id,
            meterId = cmd.meterId,
            endUserId = cmd.endUserId,
            eventType = cmd.eventType,
            amount = cmd.amount,
            occurredAt = occurredAt,
            receivedAt = now,
            idempotencyKey = key,
            metadata = cmd.metadata,
        )
        if (!events.insertIfAbsent(event)) {
            // Lost a race with a concurrent request carrying the same key (e.g. on another allocation).
            val winner = events.findByIdempotencyKey(tenantId, key)
                ?: error("Idempotency conflict without a stored event for key $key")
            return duplicate(key, winner.id, winner.fingerprint, fingerprint)
        }

        val updated = allocations.update(allocation.consume(cmd.amount, now))
        ledger.record(updated, LedgerEntryType.USAGE, cmd.amount.negate(), event.id, cmd.eventType, cmd.endUserId)
        publisher.publish(
            tenantId = tenantId,
            aggregateType = "usage_event",
            aggregateId = event.id,
            eventType = "usage.recorded",
            topic = properties.kafka.topics.usageEvents,
            // Keyed by allocation: all events of an allocation land on one partition, in order.
            messageKey = allocation.id.toString(),
            data = UsageRecorded(
                eventId = event.id,
                allocationId = allocation.id,
                meterId = cmd.meterId,
                sponsorId = allocation.sponsorId,
                endUserId = cmd.endUserId,
                eventType = cmd.eventType,
                amount = cmd.amount,
                occurredAt = occurredAt,
                remainingBalance = updated.remainingAmount,
            ),
        )
        log.debug("Accepted event {} on allocation {} ({} remaining)", event.id, allocation.id, updated.remainingAmount)
        return EventReceipt(
            eventId = event.id,
            idempotencyKey = key,
            status = EventStatus.ACCEPTED,
            remainingBalance = updated.remainingAmount,
            warnings = evaluation.warnings,
        )
    }

    private suspend fun validate(tenantId: String, allocation: Allocation, cmd: IngestCommand, key: String, now: Instant): EventReceipt? {
        if (allocation.meterId != cmd.meterId) {
            return rejected(key, RejectionReason.METER_MISMATCH, "Allocation ${allocation.id} is not for meter ${cmd.meterId}")
        }
        val meter = meters.findById(tenantId, cmd.meterId)
        if (meter == null || !meter.active) {
            return rejected(key, RejectionReason.METER_INACTIVE, "Meter ${cmd.meterId} is inactive")
        }
        if (allocation.isExpired(now)) {
            return rejected(key, RejectionReason.ALLOCATION_EXPIRED, "Allocation ${allocation.id} expired at ${allocation.expiresAt}")
        }
        if (allocation.status != AllocationStatus.ACTIVE) {
            return rejected(key, RejectionReason.ALLOCATION_NOT_ACTIVE, "Allocation ${allocation.id} is ${allocation.status}")
        }
        return null
    }

    private fun statsFor(tenantId: String, allocationId: UUID, endUserId: String) = object : UsageStats {
        override suspend fun endUserUsage(from: Instant, to: Instant) =
            events.sumForEndUser(tenantId, allocationId, endUserId, from, to)

        override suspend fun endUserLifetimeUsage() =
            events.sumForEndUser(tenantId, allocationId, endUserId, Instant.EPOCH, FAR_FUTURE)

        override suspend fun allocationUsage(from: Instant, to: Instant) =
            events.sumForAllocation(tenantId, allocationId, from, to)
    }

    private fun duplicate(key: String, originalId: UUID, originalFingerprint: String, fingerprint: String): EventReceipt =
        if (originalFingerprint == fingerprint) {
            EventReceipt(eventId = originalId, idempotencyKey = key, status = EventStatus.DUPLICATE, message = "Event already recorded")
        } else {
            rejected(key, RejectionReason.IDEMPOTENCY_KEY_REUSED, "Idempotency key was already used for a different event")
        }

    private fun rejected(key: String, reason: RejectionReason, message: String) =
        EventReceipt(eventId = null, idempotencyKey = key, status = EventStatus.REJECTED, reason = reason.code, message = message)

    companion object {
        private val FAR_FUTURE: Instant = Instant.parse("9999-12-31T00:00:00Z")
    }
}
