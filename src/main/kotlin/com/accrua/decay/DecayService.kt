package com.accrua.decay

import com.accrua.allocation.Allocation
import com.accrua.allocation.AllocationRepository
import com.accrua.allocation.AllocationService
import com.accrua.config.AccruaProperties
import com.accrua.ledger.LedgerEntryType
import com.accrua.ledger.LedgerWriter
import io.micrometer.core.instrument.MeterRegistry
import kotlinx.coroutines.runBlocking
import org.slf4j.LoggerFactory
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.scheduling.annotation.Scheduled
import org.springframework.stereotype.Component
import org.springframework.stereotype.Service
import org.springframework.transaction.reactive.TransactionalOperator
import org.springframework.transaction.reactive.executeAndAwait
import java.math.BigDecimal
import java.time.Clock
import java.time.Duration
import java.time.Instant
import java.util.UUID

data class DecayRunResult(
    val decayedAllocations: Int,
    val unitsDecayed: BigDecimal,
    val expiredAllocations: Int,
    val unitsExpired: BigDecimal,
    val startedAt: Instant,
    val finishedAt: Instant,
)

/**
 * Applies time-based decay and expiry ("breakage").
 *
 * Work is processed in batches, each in its own transaction. Rows are claimed with
 * `FOR UPDATE SKIP LOCKED` and visited in id order (keyset pagination), so:
 *  - several instances can run the job concurrently without double-processing,
 *  - an allocation that is being debited by ingestion is simply picked up next run,
 *  - a crash mid-run loses at most one uncommitted batch, which the next run redoes.
 */
@Service
class DecayService(
    private val allocations: AllocationRepository,
    private val allocationService: AllocationService,
    private val ledger: LedgerWriter,
    private val tx: TransactionalOperator,
    private val properties: AccruaProperties,
    private val clock: Clock,
    meterRegistry: MeterRegistry,
) {
    private val log = LoggerFactory.getLogger(javaClass)
    private val decayedUnits = meterRegistry.counter("accrua.breakage.units", "kind", "decay")
    private val expiredUnits = meterRegistry.counter("accrua.breakage.units", "kind", "expiration")

    suspend fun run(): DecayRunResult {
        val started = clock.instant()
        val (expiredCount, expired) = runExpiry(started)
        val (decayedCount, decayed) = runDecay(started)
        val result = DecayRunResult(decayedCount, decayed, expiredCount, expired, started, clock.instant())
        if (decayedCount + expiredCount > 0) log.info("Decay run finished: {}", result)
        return result
    }

    private suspend fun runDecay(now: Instant): Pair<Int, BigDecimal> {
        // Allocations decayed less than a minute ago are skipped to avoid churning tiny amounts.
        val cutoff = now.minus(MIN_DECAY_INTERVAL)
        var afterId: UUID? = null
        var count = 0
        var units = BigDecimal.ZERO
        while (true) {
            val batch = tx.executeAndAwait {
                val due = allocations.lockDecayDue(cutoff, afterId, properties.decay.batchSize)
                due.map { allocation -> allocation.id to decayOne(allocation, now) }
            }
            if (batch.isEmpty()) break
            afterId = batch.last().first
            batch.map { it.second }.filter { it.signum() > 0 }.forEach {
                count++
                units += it
            }
        }
        decayedUnits.increment(units.toDouble())
        return count to units
    }

    private suspend fun decayOne(allocation: Allocation, now: Instant): BigDecimal {
        val amount = allocation.decayPolicy.amountToDecay(allocation, now)
        // Amounts that round to zero are not persisted, so fractional decay keeps accruing
        // from the original last_decayed_at instead of being lost to rounding.
        if (amount.signum() == 0) return BigDecimal.ZERO
        val updated = allocations.update(allocation.decay(amount, now))
        ledger.record(updated, LedgerEntryType.DECAY, amount.negate(), description = "${allocation.decayPolicy.type} decay")
        allocationService.publish(updated, "allocation.decayed")
        return amount
    }

    private suspend fun runExpiry(now: Instant): Pair<Int, BigDecimal> {
        var afterId: UUID? = null
        var count = 0
        var units = BigDecimal.ZERO
        while (true) {
            val batch = tx.executeAndAwait {
                allocations.lockExpiryDue(now, afterId, properties.decay.batchSize).map { allocation ->
                    val forfeited = allocation.remainingAmount
                    val expired = allocations.update(allocation.expire(now))
                    ledger.record(expired, LedgerEntryType.EXPIRATION, forfeited.negate(), description = "Expired at ${allocation.expiresAt}")
                    allocationService.publish(expired, "allocation.expired")
                    allocation.id to forfeited
                }
            }
            if (batch.isEmpty()) break
            afterId = batch.last().first
            count += batch.size
            units = batch.fold(units) { acc, (_, forfeited) -> acc + forfeited }
        }
        expiredUnits.increment(units.toDouble())
        return count to units
    }

    companion object {
        private val MIN_DECAY_INTERVAL: Duration = Duration.ofMinutes(1)
    }
}

@Component
@ConditionalOnProperty("accrua.decay.enabled", havingValue = "true", matchIfMissing = true)
class DecayScheduler(private val decayService: DecayService) {
    private val log = LoggerFactory.getLogger(javaClass)

    @Scheduled(cron = "\${accrua.decay.cron}", zone = "UTC")
    fun scheduledRun() = runBlocking {
        try {
            decayService.run()
        } catch (e: Exception) {
            log.error("Scheduled decay run failed", e)
        }
    }
}
