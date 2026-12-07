package com.accrua.metering

import java.math.BigDecimal
import java.security.MessageDigest
import java.time.Instant
import java.util.UUID

/** An immutable fact: an end user consumed [amount] units of a meter against an allocation. */
data class UsageEvent(
    val id: UUID,
    val tenantId: String,
    val allocationId: UUID,
    val meterId: UUID,
    val endUserId: String,
    val eventType: String,
    val amount: BigDecimal,
    val occurredAt: Instant,
    val receivedAt: Instant,
    val idempotencyKey: String,
    val metadata: Map<String, Any>,
) {
    /**
     * Identifies the business content of the event. A retry with the same idempotency key
     * but a different fingerprint is a client bug and is rejected instead of silently deduplicated.
     */
    val fingerprint: String
        get() = fingerprint(allocationId, meterId, endUserId, eventType, amount)

    companion object {
        fun fingerprint(allocationId: UUID, meterId: UUID, endUserId: String, eventType: String, amount: BigDecimal): String {
            val canonical = listOf(allocationId, meterId, endUserId, eventType, amount.stripTrailingZeros().toPlainString()).joinToString("|")
            val digest = MessageDigest.getInstance("SHA-256").digest(canonical.toByteArray())
            return digest.joinToString("") { "%02x".format(it) }
        }
    }
}

enum class EventStatus {
    /** Recorded and debited from the allocation. */
    ACCEPTED,

    /** Already ingested earlier under the same idempotency key; nothing was debited again. */
    DUPLICATE,

    /** Refused; nothing was recorded. See [RejectionReason]. */
    REJECTED,
}

enum class RejectionReason(val code: String) {
    ALLOCATION_NOT_FOUND("allocation_not_found"),
    METER_MISMATCH("meter_mismatch"),
    METER_INACTIVE("meter_inactive"),
    ALLOCATION_NOT_ACTIVE("allocation_not_active"),
    ALLOCATION_EXPIRED("allocation_expired"),
    INSUFFICIENT_BALANCE("insufficient_balance"),
    RULE_VIOLATION("rule_violation"),
    EVENT_TOO_OLD("event_too_old"),
    EVENT_IN_FUTURE("event_in_future"),
    IDEMPOTENCY_KEY_REUSED("idempotency_key_reused"),
}

/** Outcome of ingesting one event. Returned to the client and cached for idempotent retries. */
data class EventReceipt(
    val eventId: UUID?,
    val idempotencyKey: String,
    val status: EventStatus,
    val reason: String? = null,
    val message: String? = null,
    val remainingBalance: BigDecimal? = null,
    val warnings: List<String> = emptyList(),
    val fingerprint: String? = null,
)

data class BatchReceipt(
    val total: Int,
    val accepted: Int,
    val duplicates: Int,
    val rejected: Int,
    val receipts: List<EventReceipt>,
)

/** Published to Kafka (via the outbox) for every accepted event. */
data class UsageRecorded(
    val eventId: UUID,
    val allocationId: UUID,
    val meterId: UUID,
    val sponsorId: String,
    val endUserId: String,
    val eventType: String,
    val amount: BigDecimal,
    val occurredAt: Instant,
    val remainingBalance: BigDecimal,
)
