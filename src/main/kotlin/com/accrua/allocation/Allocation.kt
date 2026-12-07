package com.accrua.allocation

import com.accrua.common.InvalidStateException
import java.math.BigDecimal
import java.math.RoundingMode
import java.time.Duration
import java.time.Instant
import java.util.UUID
import kotlin.math.pow

/**
 * A balance of meter units that a provider grants to a sponsor, consumed by the
 * sponsor's end users.
 *
 * Invariant (also enforced by a CHECK constraint):
 *     remaining = total - used - forfeited >= 0
 *
 * `forfeited` is breakage: units that decayed or expired unused.
 * The class is immutable; every transition returns a new instance.
 */
data class Allocation(
    val id: UUID,
    val tenantId: String,
    val sponsorId: String,
    val providerId: String,
    val meterId: UUID,
    val totalAmount: BigDecimal,
    val usedAmount: BigDecimal,
    val forfeitedAmount: BigDecimal,
    val status: AllocationStatus,
    val decayPolicy: DecayPolicy,
    val lastDecayedAt: Instant,
    val expiresAt: Instant?,
    val metadata: Map<String, Any>,
    val createdAt: Instant,
    val updatedAt: Instant,
    val version: Long,
) {
    val remainingAmount: BigDecimal
        get() = totalAmount - usedAmount - forfeitedAmount

    val utilization: BigDecimal
        get() = if (totalAmount.signum() == 0) BigDecimal.ZERO else usedAmount.divide(totalAmount, 4, RoundingMode.HALF_UP)

    fun isExpired(now: Instant): Boolean = expiresAt != null && !now.isBefore(expiresAt)

    /** Debits usage. Callers must have checked status and balance; violations here are bugs. */
    fun consume(amount: BigDecimal, now: Instant): Allocation {
        require(amount > BigDecimal.ZERO) { "amount must be positive" }
        check(status == AllocationStatus.ACTIVE) { "allocation $id is $status" }
        check(amount <= remainingAmount) { "insufficient balance on allocation $id" }
        val next = copy(usedAmount = usedAmount + amount, updatedAt = now)
        return if (next.remainingAmount.signum() == 0) next.copy(status = AllocationStatus.DEPLETED) else next
    }

    /** Forfeits [amount] (capped to the remaining balance) because of time-based decay. */
    fun decay(amount: BigDecimal, now: Instant): Allocation {
        require(amount >= BigDecimal.ZERO) { "decay amount must not be negative" }
        val forfeited = amount.min(remainingAmount)
        val next = copy(forfeitedAmount = forfeitedAmount + forfeited, lastDecayedAt = now, updatedAt = now)
        return if (next.remainingAmount.signum() == 0 && status == AllocationStatus.ACTIVE) {
            next.copy(status = AllocationStatus.EXPIRED)
        } else {
            next
        }
    }

    /** Forfeits the whole remaining balance and closes the allocation because it reached `expires_at`. */
    fun expire(now: Instant): Allocation {
        if (status !in EXPIRABLE) throw InvalidStateException("Allocation $id cannot expire from $status")
        return copy(
            forfeitedAmount = forfeitedAmount + remainingAmount,
            status = AllocationStatus.EXPIRED,
            updatedAt = now,
        )
    }

    fun suspend(now: Instant): Allocation {
        if (status != AllocationStatus.ACTIVE) throw InvalidStateException("Only ACTIVE allocations can be suspended (current: $status)")
        return copy(status = AllocationStatus.SUSPENDED, updatedAt = now)
    }

    fun reactivate(now: Instant): Allocation {
        if (status != AllocationStatus.SUSPENDED) throw InvalidStateException("Only SUSPENDED allocations can be reactivated (current: $status)")
        if (isExpired(now)) throw InvalidStateException("Allocation $id has passed its expiry date")
        val target = if (remainingAmount.signum() == 0) AllocationStatus.DEPLETED else AllocationStatus.ACTIVE
        return copy(status = target, updatedAt = now)
    }

    /** Cancels the allocation, forfeiting whatever balance is left. */
    fun cancel(now: Instant): Allocation {
        if (status in TERMINAL) throw InvalidStateException("Allocation $id is already $status")
        return copy(
            forfeitedAmount = forfeitedAmount + remainingAmount,
            status = AllocationStatus.CANCELLED,
            updatedAt = now,
        )
    }

    /**
     * Grants (positive) or claws back (negative) units. A top-up revives a DEPLETED allocation;
     * a claw-back can never take the balance below zero.
     */
    fun adjust(delta: BigDecimal, now: Instant): Allocation {
        require(delta.signum() != 0) { "adjustment amount must not be zero" }
        if (status in TERMINAL) throw InvalidStateException("Allocation $id is $status and can no longer be adjusted")
        if (delta < BigDecimal.ZERO && delta.abs() > remainingAmount) {
            throw InvalidStateException("Cannot remove ${delta.abs().toPlainString()} units: only ${remainingAmount.toPlainString()} remaining")
        }
        val next = copy(totalAmount = totalAmount + delta, updatedAt = now)
        return when {
            next.status == AllocationStatus.DEPLETED && next.remainingAmount > BigDecimal.ZERO -> next.copy(status = AllocationStatus.ACTIVE)
            next.status == AllocationStatus.ACTIVE && next.remainingAmount.signum() == 0 -> next.copy(status = AllocationStatus.DEPLETED)
            else -> next
        }
    }

    companion object {
        val TERMINAL = setOf(AllocationStatus.EXPIRED, AllocationStatus.CANCELLED)
        val EXPIRABLE = setOf(AllocationStatus.ACTIVE, AllocationStatus.SUSPENDED, AllocationStatus.DEPLETED)

        fun create(
            tenantId: String,
            sponsorId: String,
            providerId: String,
            meterId: UUID,
            totalAmount: BigDecimal,
            decayPolicy: DecayPolicy,
            expiresAt: Instant?,
            metadata: Map<String, Any>,
            now: Instant,
        ): Allocation {
            require(totalAmount > BigDecimal.ZERO) { "total_amount must be positive" }
            require(expiresAt == null || expiresAt.isAfter(now)) { "expires_at must be in the future" }
            return Allocation(
                id = UUID.randomUUID(),
                tenantId = tenantId,
                sponsorId = sponsorId,
                providerId = providerId,
                meterId = meterId,
                totalAmount = totalAmount,
                usedAmount = BigDecimal.ZERO,
                forfeitedAmount = BigDecimal.ZERO,
                status = AllocationStatus.ACTIVE,
                decayPolicy = decayPolicy,
                lastDecayedAt = now,
                expiresAt = expiresAt,
                metadata = metadata,
                createdAt = now,
                updatedAt = now,
                version = 0,
            )
        }
    }
}

/**
 * Allocation lifecycle:
 * ```
 * ACTIVE    ── usage drains balance ──▶ DEPLETED ── top-up ──▶ ACTIVE
 * ACTIVE    ── suspend ──▶ SUSPENDED ── reactivate ──▶ ACTIVE
 * ACTIVE    ── decay drains balance ──▶ EXPIRED
 * ACTIVE | SUSPENDED | DEPLETED ── expires_at reached ──▶ EXPIRED   (terminal)
 * any non-terminal ── cancel ──▶ CANCELLED                          (terminal)
 * ```
 */
enum class AllocationStatus { ACTIVE, DEPLETED, EXPIRED, SUSPENDED, CANCELLED }

enum class DecayType {
    /** Balance never decays. */
    NONE,

    /** A fixed fraction of the *granted* amount decays per day (e.g. 0.01 = 1% of the grant per day). */
    LINEAR,

    /** A fixed fraction of the *remaining* balance decays per day (half-life style). */
    EXPONENTIAL,
}

/** Time-based decay ("use it or lose it") of an allocation's unused balance. */
data class DecayPolicy(
    val type: DecayType = DecayType.NONE,
    val ratePerDay: BigDecimal = BigDecimal.ZERO,
) {
    init {
        require(ratePerDay >= BigDecimal.ZERO && ratePerDay <= BigDecimal.ONE) { "decay rate_per_day must be between 0 and 1" }
        require(type == DecayType.NONE || ratePerDay > BigDecimal.ZERO) { "decay rate_per_day must be positive for $type decay" }
    }

    /** Units to forfeit for the time elapsed since the last decay, rounded down to 4 decimals. */
    fun amountToDecay(allocation: Allocation, now: Instant): BigDecimal {
        if (type == DecayType.NONE || allocation.remainingAmount.signum() <= 0) return BigDecimal.ZERO
        val elapsed = Duration.between(allocation.lastDecayedAt, now)
        if (elapsed.isNegative || elapsed.isZero) return BigDecimal.ZERO
        val days = elapsed.toMillis().toDouble() / Duration.ofDays(1).toMillis()
        val raw = when (type) {
            DecayType.LINEAR -> allocation.totalAmount * ratePerDay * BigDecimal.valueOf(days)
            DecayType.EXPONENTIAL -> {
                val retained = (1.0 - ratePerDay.toDouble()).pow(days)
                allocation.remainingAmount * BigDecimal.valueOf(1.0 - retained)
            }
            DecayType.NONE -> BigDecimal.ZERO
        }
        return raw.setScale(4, RoundingMode.DOWN).min(allocation.remainingAmount)
    }

    companion object {
        val NONE = DecayPolicy()
    }
}
