package com.accrua.allocation

import com.accrua.common.InvalidStateException
import io.kotest.matchers.comparables.shouldBeEqualComparingTo
import io.kotest.matchers.shouldBe
import org.junit.jupiter.api.Nested
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import java.math.BigDecimal
import java.time.Duration
import java.time.Instant
import java.util.UUID

class AllocationTest {

    private val now: Instant = Instant.parse("2026-06-01T12:00:00Z")

    private fun d(value: String) = BigDecimal(value)

    private fun allocation(
        total: String = "100",
        decay: DecayPolicy = DecayPolicy.NONE,
        expiresAt: Instant? = null,
    ) = Allocation.create(
        tenantId = "t1",
        sponsorId = "sponsor",
        providerId = "provider",
        meterId = UUID.randomUUID(),
        totalAmount = d(total),
        decayPolicy = decay,
        expiresAt = expiresAt,
        metadata = emptyMap(),
        now = now,
    )

    @Nested
    inner class Creation {
        @Test
        fun `starts active with the full balance`() {
            val a = allocation()
            a.status shouldBe AllocationStatus.ACTIVE
            a.remainingAmount shouldBeEqualComparingTo d("100")
            a.utilization shouldBeEqualComparingTo BigDecimal.ZERO
        }

        @Test
        fun `rejects non-positive totals and past expiry`() {
            assertThrows<IllegalArgumentException> { allocation(total = "0") }
            assertThrows<IllegalArgumentException> { allocation(expiresAt = now.minusSeconds(1)) }
        }
    }

    @Nested
    inner class Consumption {
        @Test
        fun `debits usage and tracks utilization`() {
            val a = allocation().consume(d("25"), now)
            a.usedAmount shouldBeEqualComparingTo d("25")
            a.remainingAmount shouldBeEqualComparingTo d("75")
            a.utilization shouldBeEqualComparingTo d("0.25")
        }

        @Test
        fun `becomes depleted when the balance reaches zero`() {
            allocation(total = "10").consume(d("10"), now).status shouldBe AllocationStatus.DEPLETED
        }

        @Test
        fun `never overdraws`() {
            assertThrows<IllegalStateException> { allocation(total = "10").consume(d("10.0001"), now) }
        }

        @Test
        fun `cannot consume while suspended`() {
            assertThrows<IllegalStateException> { allocation().suspend(now).consume(d("1"), now) }
        }
    }

    @Nested
    inner class Lifecycle {
        @Test
        fun `suspend and reactivate`() {
            val suspended = allocation().suspend(now)
            suspended.status shouldBe AllocationStatus.SUSPENDED
            suspended.reactivate(now).status shouldBe AllocationStatus.ACTIVE
        }

        @Test
        fun `reactivating a drained allocation lands in DEPLETED`() {
            val drained = allocation(total = "5").consume(d("4"), now).suspend(now).copy(usedAmount = d("5"))
            drained.reactivate(now).status shouldBe AllocationStatus.DEPLETED
        }

        @Test
        fun `cannot reactivate an active or expired allocation`() {
            assertThrows<InvalidStateException> { allocation().reactivate(now) }
            val expiring = allocation(expiresAt = now.plusSeconds(60)).suspend(now)
            assertThrows<InvalidStateException> { expiring.reactivate(now.plusSeconds(120)) }
        }

        @Test
        fun `cancel forfeits the remaining balance and is terminal`() {
            val cancelled = allocation().consume(d("30"), now).cancel(now)
            cancelled.status shouldBe AllocationStatus.CANCELLED
            cancelled.forfeitedAmount shouldBeEqualComparingTo d("70")
            cancelled.remainingAmount shouldBeEqualComparingTo BigDecimal.ZERO
            assertThrows<InvalidStateException> { cancelled.cancel(now) }
            assertThrows<InvalidStateException> { cancelled.suspend(now) }
        }

        @Test
        fun `expire forfeits the remaining balance`() {
            val expired = allocation(expiresAt = now.plusSeconds(10)).consume(d("40"), now).expire(now.plusSeconds(10))
            expired.status shouldBe AllocationStatus.EXPIRED
            expired.forfeitedAmount shouldBeEqualComparingTo d("60")
            expired.isExpired(now.plusSeconds(10)) shouldBe true
            assertThrows<InvalidStateException> { expired.expire(now) }
        }
    }

    @Nested
    inner class Adjustments {
        @Test
        fun `top-up revives a depleted allocation`() {
            val depleted = allocation(total = "10").consume(d("10"), now)
            val topped = depleted.adjust(d("5"), now)
            topped.status shouldBe AllocationStatus.ACTIVE
            topped.totalAmount shouldBeEqualComparingTo d("15")
            topped.remainingAmount shouldBeEqualComparingTo d("5")
        }

        @Test
        fun `claw-back cannot exceed the remaining balance`() {
            val a = allocation(total = "10").consume(d("8"), now)
            assertThrows<InvalidStateException> { a.adjust(d("-3"), now) }
            a.adjust(d("-2"), now).status shouldBe AllocationStatus.DEPLETED
        }

        @Test
        fun `zero adjustments and adjustments on terminal allocations are refused`() {
            assertThrows<IllegalArgumentException> { allocation().adjust(BigDecimal.ZERO, now) }
            assertThrows<InvalidStateException> { allocation().cancel(now).adjust(d("1"), now) }
        }
    }

    @Nested
    inner class Decay {
        @Test
        fun `linear decay forfeits a fraction of the grant per day`() {
            val a = allocation(total = "1000", decay = DecayPolicy(DecayType.LINEAR, d("0.01")))
            val amount = a.decayPolicy.amountToDecay(a, now.plus(Duration.ofDays(3)))
            amount shouldBeEqualComparingTo d("30")
        }

        @Test
        fun `linear decay is proportional to partial days`() {
            val a = allocation(total = "1000", decay = DecayPolicy(DecayType.LINEAR, d("0.01")))
            a.decayPolicy.amountToDecay(a, now.plus(Duration.ofHours(12))) shouldBeEqualComparingTo d("5")
        }

        @Test
        fun `exponential decay compounds on the remaining balance`() {
            val a = allocation(total = "1000", decay = DecayPolicy(DecayType.EXPONENTIAL, d("0.5")))
            a.decayPolicy.amountToDecay(a, now.plus(Duration.ofDays(1))) shouldBeEqualComparingTo d("500")
            a.decayPolicy.amountToDecay(a, now.plus(Duration.ofDays(2))) shouldBeEqualComparingTo d("750")
        }

        @Test
        fun `decay never exceeds the remaining balance and drains to EXPIRED`() {
            val a = allocation(total = "100", decay = DecayPolicy(DecayType.LINEAR, d("0.5"))).consume(d("60"), now)
            val amount = a.decayPolicy.amountToDecay(a, now.plus(Duration.ofDays(10)))
            amount shouldBeEqualComparingTo d("40")
            val decayed = a.decay(amount, now.plus(Duration.ofDays(10)))
            decayed.status shouldBe AllocationStatus.EXPIRED
            decayed.forfeitedAmount shouldBeEqualComparingTo d("40")
        }

        @Test
        fun `no decay without a policy or elapsed time`() {
            val none = allocation()
            none.decayPolicy.amountToDecay(none, now.plus(Duration.ofDays(30))) shouldBeEqualComparingTo BigDecimal.ZERO
            val linear = allocation(decay = DecayPolicy(DecayType.LINEAR, d("0.1")))
            linear.decayPolicy.amountToDecay(linear, now) shouldBeEqualComparingTo BigDecimal.ZERO
        }

        @Test
        fun `policy validation`() {
            assertThrows<IllegalArgumentException> { DecayPolicy(DecayType.LINEAR, BigDecimal.ZERO) }
            assertThrows<IllegalArgumentException> { DecayPolicy(DecayType.LINEAR, d("1.5")) }
            assertThrows<IllegalArgumentException> { DecayPolicy(DecayType.NONE, d("-0.1")) }
        }
    }
}
