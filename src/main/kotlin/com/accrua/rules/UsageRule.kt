package com.accrua.rules

import java.math.BigDecimal
import java.time.Instant
import java.util.UUID

/**
 * A consumption policy evaluated synchronously on every usage event.
 * A rule with null scopes applies to every allocation / meter of the tenant.
 */
data class UsageRule(
    val id: UUID,
    val tenantId: String,
    val name: String,
    val type: RuleType,
    val threshold: BigDecimal,
    val action: RuleAction,
    val priority: Int,
    val scopeAllocationId: UUID?,
    val scopeMeterId: UUID?,
    val active: Boolean,
    val createdAt: Instant,
) {
    init {
        require(threshold > BigDecimal.ZERO) { "threshold must be positive" }
        require(type != RuleType.END_USER_SHARE_LIMIT || threshold <= BigDecimal.ONE) {
            "END_USER_SHARE_LIMIT threshold is a ratio and must be <= 1"
        }
    }

    fun appliesTo(allocationId: UUID, meterId: UUID): Boolean =
        active && (scopeAllocationId == null || scopeAllocationId == allocationId) &&
            (scopeMeterId == null || scopeMeterId == meterId)
}

enum class RuleType(val description: String) {
    MAX_EVENT_AMOUNT("a single event may not exceed the threshold"),
    END_USER_DAILY_LIMIT("an end user may not consume more than the threshold per UTC day on the allocation"),
    END_USER_MONTHLY_LIMIT("an end user may not consume more than the threshold per UTC calendar month on the allocation"),
    ALLOCATION_DAILY_LIMIT("all end users together may not consume more than the threshold per UTC day on the allocation"),
    END_USER_SHARE_LIMIT("an end user may not consume more than the threshold ratio (0-1] of the allocation's granted amount"),
}

enum class RuleAction {
    /** Refuse the event. */
    REJECT,

    /** Accept the event but return a warning (soft limit / alerting). */
    FLAG,
}
