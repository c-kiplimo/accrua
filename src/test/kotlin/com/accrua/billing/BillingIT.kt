package com.accrua.billing

import com.accrua.support.IntegrationTest
import io.kotest.matchers.collections.shouldHaveSize
import io.kotest.matchers.comparables.shouldBeEqualComparingTo
import io.kotest.matchers.nulls.shouldNotBeNull
import io.kotest.matchers.shouldBe
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Test
import org.springframework.http.HttpStatus
import org.springframework.r2dbc.core.await
import java.math.BigDecimal
import java.time.Duration
import java.time.Instant
import java.time.ZoneOffset
import java.util.UUID

class BillingIT : IntegrationTest() {

    private val tiered = mapOf(
        "type" to "tiered",
        "tiers" to listOf(
            mapOf("up_to" to "100", "unit_price" to "0.10"),
            mapOf("up_to" to null, "unit_price" to "0.05"),
        ),
    )

    private fun period(): Pair<Instant, Instant> {
        val end = Instant.now()
        return end.minus(Duration.ofDays(1)) to end
    }

    @Test
    fun `invoices price aggregated usage per meter and currency`() {
        val tokens = createMeter(code = "tokens", pricing = tiered)
        val calls = createMeter(code = "calls", pricing = mapOf("type" to "flat", "unit_price" to "0.50"), aggregation = "COUNT")
        val euro = createMeter(code = "storage", pricing = mapOf("type" to "package", "package_size" to "10", "package_price" to "3"), aggregation = "MAX", currency = "EUR")

        val tokenAllocation = createAllocation(tokens["id"].asText(), total = "10000", sponsor = "acme")
        val callAllocation = createAllocation(calls["id"].asText(), total = "100", sponsor = "acme")
        val storageAllocation = createAllocation(euro["id"].asText(), total = "100", sponsor = "acme")
        val otherSponsor = createAllocation(tokens["id"].asText(), total = "10000", sponsor = "globex")

        ingest(event(tokenAllocation, amount = "80"))
        ingest(event(tokenAllocation, amount = "70")) // 150 tokens: 100 * 0.10 + 50 * 0.05 = 12.50
        repeat(3) { ingest(event(callAllocation, amount = "1")) } // 3 calls * 0.50 = 1.50
        ingest(event(storageAllocation, amount = "12"))
        ingest(event(storageAllocation, amount = "25")) // max 25 -> 3 packages * 3 = 9.00 EUR
        ingest(event(otherSponsor, amount = "999"))

        val (start, end) = period()
        val invoices = admin.post(
            "/api/v1/invoices/generate",
            mapOf("sponsor_id" to "acme", "period_start" to start.toString(), "period_end" to end.toString()),
        )

        invoices.toList() shouldHaveSize 2
        val usd = invoices.first { it["currency"].asText() == "USD" }
        usd.decimal("total_amount") shouldBeEqualComparingTo BigDecimal("14.00")
        usd["status"].asText() shouldBe "DRAFT"
        usd["line_items"].map { it["meter_code"].asText() } shouldBe listOf("calls", "tokens")
        usd["line_items"][1]["breakdown"].toList() shouldHaveSize 2

        val eur = invoices.first { it["currency"].asText() == "EUR" }
        eur.decimal("total_amount") shouldBeEqualComparingTo BigDecimal("9.00")
        eur["line_items"][0].decimal("quantity") shouldBeEqualComparingTo BigDecimal("25")
    }

    @Test
    fun `generation is idempotent per sponsor and period`() {
        val allocation = createAllocation(createMeter()["id"].asText(), sponsor = "acme")
        ingest(event(allocation, amount = "10"))
        val (start, end) = period()
        val request = mapOf("sponsor_id" to "acme", "period_start" to start.toString(), "period_end" to end.toString())

        val first = admin.post("/api/v1/invoices/generate", request)
        val second = admin.post("/api/v1/invoices/generate", request)

        second[0]["id"].asText() shouldBe first[0]["id"].asText()
        admin.get("/api/v1/invoices?sponsor_id=acme").toList() shouldHaveSize 1
    }

    @Test
    fun `no usage means no invoice and open periods cannot be billed`() {
        val (start, end) = period()
        admin.post("/api/v1/invoices/generate", mapOf("sponsor_id" to "nobody", "period_start" to start.toString(), "period_end" to end.toString()))
            .toList() shouldHaveSize 0
        admin.post(
            "/api/v1/invoices/generate",
            mapOf("sponsor_id" to "acme", "period_start" to start.toString(), "period_end" to Instant.now().plus(Duration.ofDays(1)).toString()),
            HttpStatus.BAD_REQUEST,
        )
    }

    @Test
    fun `invoice lifecycle issue, overdue, pay and void`() {
        val allocation = createAllocation(createMeter()["id"].asText(), sponsor = "acme")
        ingest(event(allocation, amount = "100"))
        val (start, end) = period()
        val invoice = admin.post(
            "/api/v1/invoices/generate",
            mapOf("sponsor_id" to "acme", "period_start" to start.toString(), "period_end" to end.toString()),
        )[0]
        val id = invoice["id"].asText()

        admin.post("/api/v1/invoices/$id/pay", mapOf("payment_reference" to "early"), HttpStatus.UNPROCESSABLE_ENTITY)

        val issued = admin.post("/api/v1/invoices/$id/issue")
        issued["status"].asText() shouldBe "ISSUED"
        issued["due_at"].shouldNotBeNull()

        runBlocking {
            db.sql("UPDATE invoices SET due_at = :at WHERE id = :id")
                .bind("at", Instant.now().minus(Duration.ofDays(1)).atOffset(ZoneOffset.UTC))
                .bind("id", UUID.fromString(id))
                .await()
        }
        api(tenant, "ops").post("/api/v1/operations/overdue-runs")["invoices_marked_overdue"].asInt() shouldBe 1
        admin.get("/api/v1/invoices/$id")["status"].asText() shouldBe "OVERDUE"

        val paid = admin.post("/api/v1/invoices/$id/pay", mapOf("payment_reference" to "pi_123"))
        paid["status"].asText() shouldBe "PAID"
        paid["payment_reference"].asText() shouldBe "pi_123"
        admin.post("/api/v1/invoices/$id/void", expected = HttpStatus.UNPROCESSABLE_ENTITY)

        val sponsor = admin.get("/api/v1/views/sponsors/acme")
        sponsor["spend"][0].decimal("paid") shouldBeEqualComparingTo BigDecimal("1.00")
        sponsor["spend"][0].decimal("outstanding") shouldBeEqualComparingTo BigDecimal.ZERO

        admin.get("/api/v1/invoices?status=PAID").toList() shouldHaveSize 1
        admin.get("/api/v1/invoices/${UUID.randomUUID()}", HttpStatus.NOT_FOUND)
    }

    @Test
    fun `meter pricing can be quoted and replaced`() {
        val meter = createMeter(pricing = tiered)
        val id = meter["id"].asText()

        admin.post("/api/v1/meters/$id/quote", mapOf("quantity" to "150")).decimal("total") shouldBeEqualComparingTo BigDecimal("12.50")

        admin.put("/api/v1/meters/$id/pricing", mapOf("pricing" to mapOf("type" to "flat", "unit_price" to "1")))
        admin.post("/api/v1/meters/$id/quote", mapOf("quantity" to "150")).decimal("total") shouldBeEqualComparingTo BigDecimal("150.00")

        admin.put("/api/v1/meters/$id/pricing", mapOf("pricing" to mapOf("type" to "tiered", "tiers" to emptyList<Any>())), HttpStatus.BAD_REQUEST)
        admin.get("/api/v1/meters").toList() shouldHaveSize 1
        admin.post(
            "/api/v1/meters",
            mapOf("code" to meter["code"].asText(), "name" to "dup", "unit" to "x", "pricing" to mapOf("type" to "flat", "unit_price" to "1")),
            HttpStatus.CONFLICT,
        )["code"].asText() shouldBe "meter_code_taken"
    }
}
