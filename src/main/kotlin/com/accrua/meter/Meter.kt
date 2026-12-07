package com.accrua.meter

import java.math.BigDecimal
import java.time.Instant
import java.util.UUID

/** Defines what is measured (unit), how events roll up (aggregation) and how usage is priced. */
data class Meter(
    val id: UUID,
    val tenantId: String,
    val code: String,
    val name: String,
    val description: String?,
    val unit: String,
    val aggregation: Aggregation,
    val pricing: PricingModel,
    val currency: String,
    val active: Boolean,
    val createdAt: Instant,
    val updatedAt: Instant,
)

/** How a billing period's events are reduced to a single billable quantity. */
enum class Aggregation {
    /** Sum of event amounts (tokens, GB transferred). */
    SUM,

    /** Number of events (API calls, SMS sent). */
    COUNT,

    /** Peak event amount (concurrent seats, max storage). */
    MAX,

    /** Mean event amount. */
    AVERAGE,

    /** Most recent event amount (gauges). */
    LATEST,
    ;

    fun select(stats: UsageAggregate): BigDecimal = when (this) {
        SUM -> stats.sum
        COUNT -> BigDecimal.valueOf(stats.count)
        MAX -> stats.max
        AVERAGE -> stats.average
        LATEST -> stats.latest
    }
}

/** Pre-computed aggregates of a set of usage events. */
data class UsageAggregate(
    val sum: BigDecimal,
    val count: Long,
    val max: BigDecimal,
    val average: BigDecimal,
    val latest: BigDecimal,
)
