package com.accrua.rules

import io.kotest.matchers.collections.shouldBeEmpty
import io.kotest.matchers.collections.shouldHaveSize
import io.kotest.matchers.nulls.shouldBeNull
import io.kotest.matchers.nulls.shouldNotBeNull
import io.kotest.matchers.shouldBe
import io.kotest.matchers.string.shouldContain
import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import java.math.BigDecimal
import java.time.Instant
import java.util.UUID

class RuleEngineTest {

    private val engine = RuleEngine()
    private val allocationId = UUID.randomUUID()
    private val meterId = UUID.randomUUID()
    private val occurredAt = Instant.parse("2026-03-15T10:00:00Z")

    private fun d(value: String) = BigDecimal(value)

    private fun rule(
        type: RuleType,
        threshold: String,
        action: RuleAction = RuleAction.REJECT,
        priority: Int = 100,
        name: String = type.name,
    ) = UsageRule(UUID.randomUUID(), "t1", name, type, d(threshold), action, priority, null, null, true, Instant.EPOCH)

    /** Records which windows were queried so tests can assert on them. */
    private class FakeStats(
        val endUser: BigDecimal = BigDecimal.ZERO,
        val lifetime: BigDecimal = BigDecimal.ZERO,
        val allocation: BigDecimal = BigDecimal.ZERO,
    ) : UsageStats {
        val calls = mutableListOf<String>()
        override suspend fun endUserUsage(from: Instant, to: Instant) = endUser.also { calls += "endUser:$from..$to" }
        override suspend fun endUserLifetimeUsage() = lifetime.also { calls += "lifetime" }
        override suspend fun allocationUsage(from: Instant, to: Instant) = allocation.also { calls += "allocation:$from..$to" }
    }

    private fun context(amount: String, total: String = "1000") = RuleContext(d(amount), d(total), occurredAt)

    @Test
    fun `no rules means no violations`() = runTest {
        engine.evaluate(emptyList(), context("5"), FakeStats()).violations.shouldBeEmpty()
    }

    @Test
    fun `max event amount`() = runTest {
        val rules = listOf(rule(RuleType.MAX_EVENT_AMOUNT, "10"))
        engine.evaluate(rules, context("10"), FakeStats()).rejection.shouldBeNull()
        engine.evaluate(rules, context("10.01"), FakeStats()).rejection.shouldNotBeNull()
    }

    @Test
    fun `end user daily limit includes the incoming event and uses the UTC day of occurrence`() = runTest {
        val stats = FakeStats(endUser = d("95"))
        val result = engine.evaluate(listOf(rule(RuleType.END_USER_DAILY_LIMIT, "100")), context("6"), stats)

        result.rejection.shouldNotBeNull().observed shouldBe d("101")
        stats.calls shouldBe listOf("endUser:2026-03-15T00:00:00Z..2026-03-16T00:00:00Z")
    }

    @Test
    fun `end user monthly limit uses the calendar month`() = runTest {
        val stats = FakeStats(endUser = d("10"))
        engine.evaluate(listOf(rule(RuleType.END_USER_MONTHLY_LIMIT, "100")), context("5"), stats).rejection.shouldBeNull()
        stats.calls shouldBe listOf("endUser:2026-03-01T00:00:00Z..2026-04-01T00:00:00Z")
    }

    @Test
    fun `allocation daily limit`() = runTest {
        val result = engine.evaluate(listOf(rule(RuleType.ALLOCATION_DAILY_LIMIT, "500")), context("1"), FakeStats(allocation = d("500")))
        result.rejection.shouldNotBeNull()
    }

    @Test
    fun `end user share limit compares lifetime usage to the grant`() = runTest {
        val rules = listOf(rule(RuleType.END_USER_SHARE_LIMIT, "0.25"))
        engine.evaluate(rules, context("50", total = "1000"), FakeStats(lifetime = d("200"))).rejection.shouldBeNull()
        engine.evaluate(rules, context("51", total = "1000"), FakeStats(lifetime = d("200"))).rejection.shouldNotBeNull()
    }

    @Test
    fun `flag rules produce warnings without rejecting`() = runTest {
        val result = engine.evaluate(listOf(rule(RuleType.MAX_EVENT_AMOUNT, "10", RuleAction.FLAG, name = "big event")), context("20"), FakeStats())

        result.rejection.shouldBeNull()
        result.warnings shouldHaveSize 1
        result.warnings.first() shouldContain "big event"
    }

    @Test
    fun `rules are evaluated by priority and stop at the first rejection`() = runTest {
        val stats = FakeStats(allocation = d("1000"))
        val rules = listOf(
            rule(RuleType.ALLOCATION_DAILY_LIMIT, "10", priority = 50, name = "daily"),
            rule(RuleType.MAX_EVENT_AMOUNT, "1", RuleAction.FLAG, priority = 10, name = "flag first"),
            rule(RuleType.MAX_EVENT_AMOUNT, "2", priority = 20, name = "reject second"),
        )

        val result = engine.evaluate(rules, context("5"), stats)

        result.violations.map { it.rule.name } shouldBe listOf("flag first", "reject second")
        result.rejection.shouldNotBeNull().rule.name shouldBe "reject second"
        stats.calls.shouldBeEmpty()
    }

    @Test
    fun `each aggregate is fetched once per evaluation`() = runTest {
        val stats = FakeStats(endUser = d("1"))
        val rules = listOf(
            rule(RuleType.END_USER_DAILY_LIMIT, "100", RuleAction.FLAG),
            rule(RuleType.END_USER_DAILY_LIMIT, "200", RuleAction.FLAG),
        )
        engine.evaluate(rules, context("1"), stats)
        stats.calls shouldHaveSize 1
    }

    @Test
    fun `scoping and validation`() {
        val scoped = rule(RuleType.MAX_EVENT_AMOUNT, "1").copy(scopeAllocationId = allocationId)
        scoped.appliesTo(allocationId, meterId) shouldBe true
        scoped.appliesTo(UUID.randomUUID(), meterId) shouldBe false
        scoped.copy(active = false).appliesTo(allocationId, meterId) shouldBe false

        assertThrows<IllegalArgumentException> { rule(RuleType.END_USER_SHARE_LIMIT, "1.5") }
        assertThrows<IllegalArgumentException> { rule(RuleType.MAX_EVENT_AMOUNT, "0") }
    }
}
