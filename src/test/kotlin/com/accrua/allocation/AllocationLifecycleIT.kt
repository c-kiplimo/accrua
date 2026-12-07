package com.accrua.allocation

import com.accrua.support.IntegrationTest
import io.kotest.assertions.throwables.shouldThrowAny
import io.kotest.matchers.comparables.shouldBeEqualComparingTo
import io.kotest.matchers.comparables.shouldBeGreaterThan
import io.kotest.matchers.comparables.shouldBeGreaterThanOrEqualTo
import io.kotest.matchers.comparables.shouldBeLessThan
import io.kotest.matchers.shouldBe
import io.kotest.matchers.string.shouldContain
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Test
import org.springframework.http.HttpStatus
import org.springframework.r2dbc.core.await
import java.math.BigDecimal
import java.time.Duration
import java.time.Instant
import java.time.ZoneOffset
import java.util.UUID

class AllocationLifecycleIT : IntegrationTest() {

    private val ops get() = api(tenant, "ops")

    private fun backdate(sql: String, id: String, at: Instant) = runBlocking {
        db.sql(sql).bind("at", at.atOffset(ZoneOffset.UTC)).bind("id", UUID.fromString(id)).await()
    }

    @Test
    fun `top-ups, claw-backs and cancellation keep the ledger reconciled`() {
        val allocation = createAllocation(createMeter()["id"].asText(), total = "10")
        val id = allocation["id"].asText()
        ingest(event(allocation, amount = "10"))
        allocation(id)["status"].asText() shouldBe "DEPLETED"

        val topped = admin.post("/api/v1/allocations/$id/adjustments", mapOf("amount" to "5", "reason" to "goodwill credit"))
        topped["status"].asText() shouldBe "ACTIVE"
        topped.decimal("remaining_amount") shouldBeEqualComparingTo BigDecimal("5")

        admin.post("/api/v1/allocations/$id/adjustments", mapOf("amount" to "-6", "reason" to "too much"), HttpStatus.UNPROCESSABLE_ENTITY)
        admin.post("/api/v1/allocations/$id/adjustments", mapOf("amount" to "-2", "reason" to "correction"))

        val cancelled = admin.post("/api/v1/allocations/$id/cancel")
        cancelled["status"].asText() shouldBe "CANCELLED"
        cancelled.decimal("forfeited_amount") shouldBeEqualComparingTo BigDecimal("3")
        admin.post("/api/v1/allocations/$id/suspend", expected = HttpStatus.UNPROCESSABLE_ENTITY)["code"].asText() shouldBe "invalid_state"

        val ledger = admin.get("/api/v1/allocations/$id/ledger")
        ledger.map { it["entry_type"].asText() } shouldBe listOf("ALLOCATION", "USAGE", "ADJUSTMENT", "ADJUSTMENT", "CANCELLATION")
        admin.get("/api/v1/allocations/$id/reconciliation")["balanced"].asBoolean() shouldBe true

        val page = admin.get("/api/v1/allocations/$id/ledger?after_seq=${ledger[2]["seq"].asLong()}&limit=1")
        page.size() shouldBe 1
        page[0]["entry_type"].asText() shouldBe "ADJUSTMENT"
    }

    @Test
    fun `statement summarises movements over a period`() {
        val allocation = createAllocation(createMeter()["id"].asText(), total = "100")
        val id = allocation["id"].asText()
        ingest(event(allocation, amount = "30"))
        ingest(event(allocation, amount = "20"))

        val from = Instant.now().minus(Duration.ofHours(1))
        val to = Instant.now().plus(Duration.ofHours(1))
        val statement = admin.get("/api/v1/allocations/$id/statement?from=$from&to=$to")

        statement.decimal("opening_balance") shouldBeEqualComparingTo BigDecimal.ZERO
        statement.decimal("credits") shouldBeEqualComparingTo BigDecimal("100")
        statement.decimal("debits") shouldBeEqualComparingTo BigDecimal("50")
        statement.decimal("closing_balance") shouldBeEqualComparingTo BigDecimal("50")
        statement["entry_count"].asLong() shouldBe 3
    }

    @Test
    fun `decay job forfeits unused balance according to the policy`() {
        val allocation = createAllocation(
            createMeter()["id"].asText(),
            total = "1000",
            extra = mapOf("decay" to mapOf("type" to "LINEAR", "rate_per_day" to "0.01")),
        )
        val id = allocation["id"].asText()
        backdate("UPDATE allocations SET last_decayed_at = :at WHERE id = :id", id, Instant.now().minus(Duration.ofDays(10)))

        val run = ops.post("/api/v1/operations/decay-runs")
        run["decayed_allocations"].asInt() shouldBe 1

        val decayed = allocation(id)
        // 1% of 1000 per day for 10 days (plus the few milliseconds the test itself takes)
        val forfeited = decayed.decimal("forfeited_amount")
        forfeited shouldBeGreaterThanOrEqualTo BigDecimal("100")
        forfeited shouldBeLessThan BigDecimal("100.01")
        decayed.decimal("remaining_amount") shouldBeEqualComparingTo BigDecimal("1000") - forfeited
        admin.get("/api/v1/allocations/$id/ledger").last()["entry_type"].asText() shouldBe "DECAY"
        admin.get("/api/v1/allocations/$id/reconciliation")["balanced"].asBoolean() shouldBe true

        // A second run right away has nothing left to decay.
        ops.post("/api/v1/operations/decay-runs")["decayed_allocations"].asInt() shouldBe 0
    }

    @Test
    fun `expiry job forfeits the remaining balance and blocks further usage`() {
        val allocation = createAllocation(
            createMeter()["id"].asText(),
            total = "50",
            extra = mapOf("expires_at" to Instant.now().plus(Duration.ofDays(1)).toString()),
        )
        val id = allocation["id"].asText()
        ingest(event(allocation, amount = "20"))
        backdate("UPDATE allocations SET expires_at = :at WHERE id = :id", id, Instant.now().minusSeconds(5))

        ingest(event(allocation, amount = "1"), HttpStatus.UNPROCESSABLE_ENTITY)["reason"].asText() shouldBe "allocation_expired"

        ops.post("/api/v1/operations/decay-runs")["expired_allocations"].asInt() shouldBe 1
        val expired = allocation(id)
        expired["status"].asText() shouldBe "EXPIRED"
        expired.decimal("forfeited_amount") shouldBeEqualComparingTo BigDecimal("30")

        val provider = admin.get("/api/v1/views/providers/provider-1")
        provider["meters"][0].decimal("breakage") shouldBeEqualComparingTo BigDecimal("30")
        provider["meters"][0].decimal("breakage_rate") shouldBeGreaterThan BigDecimal.ZERO
    }

    @Test
    fun `ledger entries are append-only at the database level`() {
        val allocation = createAllocation(createMeter()["id"].asText())
        val error = shouldThrowAny {
            runBlocking {
                db.sql("UPDATE ledger_entries SET amount = 0 WHERE allocation_id = :id")
                    .bind("id", UUID.fromString(allocation["id"].asText()))
                    .await()
            }
        }
        (error.message ?: error.cause?.message ?: "") shouldContain "append-only"
    }

    @Test
    fun `allocations are invisible to other tenants`() {
        val allocation = createAllocation(createMeter()["id"].asText())
        val intruder = api("other-${UUID.randomUUID()}", "admin")

        intruder.get("/api/v1/allocations/${allocation["id"].asText()}", HttpStatus.NOT_FOUND)
        intruder.get("/api/v1/allocations").size() shouldBe 0
        intruder.post("/api/v1/events", event(allocation), HttpStatus.UNPROCESSABLE_ENTITY)["reason"].asText() shouldBe "allocation_not_found"
    }

    @Test
    fun `creation validates its inputs`() {
        val meter = createMeter()["id"].asText()
        admin.post(
            "/api/v1/allocations",
            mapOf("sponsor_id" to "s", "provider_id" to "p", "meter_id" to meter, "total_amount" to "0"),
            HttpStatus.BAD_REQUEST,
        )
        admin.post(
            "/api/v1/allocations",
            mapOf("sponsor_id" to "s", "provider_id" to "p", "meter_id" to UUID.randomUUID().toString(), "total_amount" to "1"),
            HttpStatus.NOT_FOUND,
        )
        admin.post(
            "/api/v1/allocations",
            mapOf("sponsor_id" to "s", "provider_id" to "p", "meter_id" to meter, "total_amount" to "1", "decay" to mapOf("type" to "LINEAR", "rate_per_day" to "2")),
            HttpStatus.BAD_REQUEST,
        )
        admin.get("/api/v1/allocations?limit=0", HttpStatus.BAD_REQUEST)["code"].asText() shouldBe "validation_failed"

        val filtered = admin.get("/api/v1/allocations?sponsor_id=nobody&status=ACTIVE")
        filtered.size() shouldBe 0
    }
}
