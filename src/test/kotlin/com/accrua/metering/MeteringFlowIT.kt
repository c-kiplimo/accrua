package com.accrua.metering

import com.accrua.support.IntegrationTest
import io.kotest.matchers.collections.shouldHaveSize
import io.kotest.matchers.comparables.shouldBeEqualComparingTo
import io.kotest.matchers.shouldBe
import io.kotest.matchers.string.shouldContain
import org.junit.jupiter.api.Test
import org.springframework.http.HttpStatus
import java.math.BigDecimal
import java.time.Duration
import java.time.Instant
import java.util.UUID

class MeteringFlowIT : IntegrationTest() {

    @Test
    fun `accepted event debits the allocation and writes a balanced ledger`() {
        val meter = createMeter()
        val allocation = createAllocation(meter["id"].asText(), total = "100")

        val receipt = ingest(event(allocation, amount = "12.5"))

        receipt["status"].asText() shouldBe "ACCEPTED"
        receipt.decimal("remaining_balance") shouldBeEqualComparingTo BigDecimal("87.5")

        val updated = allocation(allocation["id"].asText())
        updated.decimal("used_amount") shouldBeEqualComparingTo BigDecimal("12.5")
        updated["status"].asText() shouldBe "ACTIVE"

        val ledger = admin.get("/api/v1/allocations/${allocation["id"].asText()}/ledger")
        ledger.map { it["entry_type"].asText() } shouldBe listOf("ALLOCATION", "USAGE")
        ledger[1].decimal("amount") shouldBeEqualComparingTo BigDecimal("-12.5")
        ledger[1].decimal("balance_after") shouldBeEqualComparingTo BigDecimal("87.5")

        val reconciliation = admin.get("/api/v1/allocations/${allocation["id"].asText()}/reconciliation")
        reconciliation["balanced"].asBoolean() shouldBe true
    }

    @Test
    fun `retrying with the same idempotency key is a duplicate and debits nothing`() {
        val allocation = createAllocation(createMeter()["id"].asText(), total = "10")
        val body = event(allocation, amount = "3", key = "order-42")

        val first = ingest(body)
        val second = ingest(body, HttpStatus.OK)

        second["status"].asText() shouldBe "DUPLICATE"
        second["event_id"].asText() shouldBe first["event_id"].asText()
        allocation(allocation["id"].asText()).decimal("used_amount") shouldBeEqualComparingTo BigDecimal("3")
    }

    @Test
    fun `reusing an idempotency key for a different payload is rejected`() {
        val allocation = createAllocation(createMeter()["id"].asText())
        ingest(event(allocation, amount = "1", key = "k-1"))

        val reused = ingest(event(allocation, amount = "2", key = "k-1"), HttpStatus.UNPROCESSABLE_ENTITY)

        reused["reason"].asText() shouldBe "idempotency_key_reused"
    }

    @Test
    fun `events beyond the remaining balance are rejected and the allocation depletes at zero`() {
        val allocation = createAllocation(createMeter()["id"].asText(), total = "5")

        ingest(event(allocation, amount = "4"))
        val rejected = ingest(event(allocation, amount = "2"), HttpStatus.UNPROCESSABLE_ENTITY)
        rejected["reason"].asText() shouldBe "insufficient_balance"

        ingest(event(allocation, amount = "1"))["remaining_balance"].asText().toBigDecimal() shouldBeEqualComparingTo BigDecimal.ZERO
        allocation(allocation["id"].asText())["status"].asText() shouldBe "DEPLETED"

        val afterDepletion = ingest(event(allocation, amount = "1"), HttpStatus.UNPROCESSABLE_ENTITY)
        afterDepletion["reason"].asText() shouldBe "allocation_not_active"
    }

    @Test
    fun `invalid references and timestamps are rejected with stable reason codes`() {
        val meter = createMeter()
        val other = createMeter()
        val allocation = createAllocation(meter["id"].asText())

        ingest(event(allocation) + ("allocation_id" to UUID.randomUUID().toString()), HttpStatus.UNPROCESSABLE_ENTITY)["reason"]
            .asText() shouldBe "allocation_not_found"
        ingest(event(allocation) + ("meter_id" to other["id"].asText()), HttpStatus.UNPROCESSABLE_ENTITY)["reason"]
            .asText() shouldBe "meter_mismatch"
        ingest(event(allocation, occurredAt = Instant.now().plus(Duration.ofHours(1))), HttpStatus.UNPROCESSABLE_ENTITY)["reason"]
            .asText() shouldBe "event_in_future"
        ingest(event(allocation, occurredAt = Instant.now().minus(Duration.ofDays(60))), HttpStatus.UNPROCESSABLE_ENTITY)["reason"]
            .asText() shouldBe "event_too_old"

        admin.post("/api/v1/meters/${meter["id"].asText()}/deactivate")
        ingest(event(allocation), HttpStatus.UNPROCESSABLE_ENTITY)["reason"].asText() shouldBe "meter_inactive"
    }

    @Test
    fun `malformed requests are rejected with problem details`() {
        val allocation = createAllocation(createMeter()["id"].asText())

        val negative = admin.post("/api/v1/events", event(allocation, amount = "-1"), HttpStatus.BAD_REQUEST)
        negative["code"].asText() shouldBe "validation_failed"
        negative["errors"]["amount"].asText() shouldContain "greater than 0"

        val missing = admin.post("/api/v1/events", mapOf("amount" to "1"), HttpStatus.BAD_REQUEST)
        missing["code"].asText() shouldBe "malformed_request"
    }

    @Test
    fun `batch ingestion reports per-event outcomes`() {
        val allocation = createAllocation(createMeter()["id"].asText(), total = "3")
        val duplicate = event(allocation, amount = "1", key = "dup")

        val receipt = admin.post(
            "/api/v1/events/batch",
            mapOf("events" to listOf(duplicate, duplicate, event(allocation, amount = "1"), event(allocation, amount = "5"))),
        )

        receipt["total"].asInt() shouldBe 4
        receipt["accepted"].asInt() shouldBe 2
        receipt["duplicates"].asInt() shouldBe 1
        receipt["rejected"].asInt() shouldBe 1
        receipt["receipts"].map { it["status"].asText() } shouldBe listOf("ACCEPTED", "DUPLICATE", "ACCEPTED", "REJECTED")
    }

    @Test
    fun `usage history and summary reflect ingested events`() {
        val allocation = createAllocation(createMeter()["id"].asText(), total = "1000")
        listOf("10", "20", "30").forEach { ingest(event(allocation, amount = it)) }
        val id = allocation["id"].asText()

        admin.get("/api/v1/allocations/$id/usage").toList() shouldHaveSize 3

        val summary = admin.get("/api/v1/allocations/$id/usage/summary")
        summary["event_count"].asLong() shouldBe 3
        summary.decimal("total_amount") shouldBeEqualComparingTo BigDecimal("60")
        summary.decimal("average_amount") shouldBeEqualComparingTo BigDecimal("20")
        summary.decimal("max_amount") shouldBeEqualComparingTo BigDecimal("30")
    }

    @Test
    fun `a suspended allocation rejects usage until reactivated`() {
        val allocation = createAllocation(createMeter()["id"].asText())
        val id = allocation["id"].asText()

        admin.post("/api/v1/allocations/$id/suspend")["status"].asText() shouldBe "SUSPENDED"
        ingest(event(allocation), HttpStatus.UNPROCESSABLE_ENTITY)["reason"].asText() shouldBe "allocation_not_active"

        admin.post("/api/v1/allocations/$id/reactivate")["status"].asText() shouldBe "ACTIVE"
        ingest(event(allocation))["status"].asText() shouldBe "ACCEPTED"
    }
}
