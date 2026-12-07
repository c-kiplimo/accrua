package com.accrua.rules

import java.math.BigDecimal
import java.time.Instant
import java.time.YearMonth
import java.time.ZoneOffset
import java.time.temporal.ChronoUnit

/** Usage aggregates the engine may need. Implementations are queried lazily. */
interface UsageStats {
    suspend fun endUserUsage(from: Instant, to: Instant): BigDecimal
    suspend fun endUserLifetimeUsage(): BigDecimal
    suspend fun allocationUsage(from: Instant, to: Instant): BigDecimal
}

data class RuleContext(
    val amount: BigDecimal,
    val allocationTotal: BigDecimal,
    val occurredAt: Instant,
)

data class RuleViolation(
    val rule: UsageRule,
    val observed: BigDecimal,
    val message: String,
)

data class RuleEvaluation(val violations: List<RuleViolation>) {
    /** The highest-priority violation of a REJECT rule, if any. */
    val rejection: RuleViolation? get() = violations.firstOrNull { it.rule.action == RuleAction.REJECT }
    val warnings: List<String> get() = violations.filter { it.rule.action == RuleAction.FLAG }.map { it.message }
}

/**
 * Evaluates rules in ascending priority. Evaluation stops at the first REJECT
 * violation (no point computing the rest); FLAG violations are collected as warnings.
 * Each aggregate is fetched at most once per evaluation.
 *
 * Windows are UTC calendar periods containing the event's `occurred_at`, so late
 * events count against the day/month they actually happened in.
 */
class RuleEngine {

    suspend fun evaluate(rules: List<UsageRule>, context: RuleContext, stats: UsageStats): RuleEvaluation {
        val memo = MemoizedStats(stats)
        val violations = mutableListOf<RuleViolation>()
        for (rule in rules.sortedWith(compareBy({ it.priority }, { it.createdAt }))) {
            val violation = check(rule, context, memo) ?: continue
            violations += violation
            if (rule.action == RuleAction.REJECT) break
        }
        return RuleEvaluation(violations)
    }

    private suspend fun check(rule: UsageRule, ctx: RuleContext, stats: MemoizedStats): RuleViolation? {
        val dayStart = ctx.occurredAt.truncatedTo(ChronoUnit.DAYS)
        val dayEnd = dayStart.plus(1, ChronoUnit.DAYS)
        val observed: BigDecimal = when (rule.type) {
            RuleType.MAX_EVENT_AMOUNT -> ctx.amount
            RuleType.END_USER_DAILY_LIMIT -> stats.endUserUsage(dayStart, dayEnd) + ctx.amount
            RuleType.END_USER_MONTHLY_LIMIT -> {
                val month = YearMonth.from(ctx.occurredAt.atZone(ZoneOffset.UTC))
                val from = month.atDay(1).atStartOfDay().toInstant(ZoneOffset.UTC)
                val to = month.plusMonths(1).atDay(1).atStartOfDay().toInstant(ZoneOffset.UTC)
                stats.endUserUsage(from, to) + ctx.amount
            }
            RuleType.ALLOCATION_DAILY_LIMIT -> stats.allocationUsage(dayStart, dayEnd) + ctx.amount
            RuleType.END_USER_SHARE_LIMIT -> {
                if (ctx.allocationTotal.signum() == 0) return null
                (stats.endUserLifetimeUsage() + ctx.amount).divide(ctx.allocationTotal, 6, java.math.RoundingMode.HALF_UP)
            }
        }
        if (observed <= rule.threshold) return null
        val message = "Rule '${rule.name}' (${rule.type}): ${observed.stripTrailingZeros().toPlainString()} exceeds " +
            "${rule.threshold.stripTrailingZeros().toPlainString()}"
        return RuleViolation(rule, observed, message)
    }

    private class MemoizedStats(private val delegate: UsageStats) {
        private val cache = HashMap<String, BigDecimal>()

        suspend fun endUserUsage(from: Instant, to: Instant) = cache.getOrPutSuspend("eu:$from:$to") { delegate.endUserUsage(from, to) }
        suspend fun endUserLifetimeUsage() = cache.getOrPutSuspend("eu:lifetime") { delegate.endUserLifetimeUsage() }
        suspend fun allocationUsage(from: Instant, to: Instant) = cache.getOrPutSuspend("al:$from:$to") { delegate.allocationUsage(from, to) }

        private suspend fun HashMap<String, BigDecimal>.getOrPutSuspend(key: String, compute: suspend () -> BigDecimal): BigDecimal =
            this[key] ?: compute().also { this[key] = it }
    }
}
