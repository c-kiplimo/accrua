package com.accrua.metering

import com.accrua.support.IntegrationTest
import io.kotest.matchers.comparables.shouldBeEqualComparingTo
import io.kotest.matchers.shouldBe
import org.junit.jupiter.api.Test
import org.springframework.http.MediaType
import java.math.BigDecimal
import java.util.UUID
import java.util.concurrent.Callable
import java.util.concurrent.Executors

/**
 * Proves the two guarantees that matter most for a billing system under real concurrency:
 * an allocation is never overdrawn, and an idempotency key is never counted twice.
 */
class ConcurrencyIT : IntegrationTest() {

    private fun fire(bodies: List<Map<String, Any?>>): List<String> {
        val token = token(tenant, "events:write")
        val pool = Executors.newFixedThreadPool(32)
        try {
            val tasks = bodies.map { body ->
                Callable {
                    webTestClient.post().uri("/api/v1/events")
                        .headers { it.setBearerAuth(token) }
                        .contentType(MediaType.APPLICATION_JSON)
                        .bodyValue(body)
                        .exchange()
                        .returnResult(EventReceipt::class.java)
                        .responseBody.blockFirst()!!.let { it.reason ?: it.status.name }
                }
            }
            return pool.invokeAll(tasks).map { it.get() }
        } finally {
            pool.shutdown()
        }
    }

    @Test
    fun `parallel events never overdraw an allocation`() {
        val allocation = createAllocation(createMeter()["id"].asText(), total = "50")

        val outcomes = fire((1..120).map { event(allocation, amount = "1", endUser = "user-${it % 7}") })

        outcomes.count { it == "ACCEPTED" } shouldBe 50
        outcomes.count { it == "insufficient_balance" || it == "allocation_not_active" } shouldBe 70

        val final = allocation(allocation["id"].asText())
        final.decimal("used_amount") shouldBeEqualComparingTo BigDecimal("50")
        final.decimal("remaining_amount") shouldBeEqualComparingTo BigDecimal.ZERO
        final["status"].asText() shouldBe "DEPLETED"
        admin.get("/api/v1/allocations/${allocation["id"].asText()}/reconciliation")["balanced"].asBoolean() shouldBe true
    }

    @Test
    fun `parallel retries of the same idempotency key are counted exactly once`() {
        val allocation = createAllocation(createMeter()["id"].asText(), total = "1000")
        val body = event(allocation, amount = "7", key = "retry-${UUID.randomUUID()}")

        val outcomes = fire(List(40) { body })

        outcomes.count { it == "ACCEPTED" } shouldBe 1
        outcomes.count { it == "DUPLICATE" } shouldBe 39
        allocation(allocation["id"].asText()).decimal("used_amount") shouldBeEqualComparingTo BigDecimal("7")
    }
}
