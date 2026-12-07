package com.accrua.views

import com.accrua.support.IntegrationTest
import io.kotest.matchers.collections.shouldHaveSize
import io.kotest.matchers.comparables.shouldBeEqualComparingTo
import io.kotest.matchers.nulls.shouldNotBeNull
import io.kotest.matchers.shouldBe
import org.junit.jupiter.api.Test
import java.math.BigDecimal

class ViewsIT : IntegrationTest() {

    @Test
    fun `provider, sponsor and end-user views tell the same story from three angles`() {
        val meter = createMeter(code = "gpu_minutes")
        val a1 = createAllocation(meter["id"].asText(), total = "100", sponsor = "acme", provider = "cloudco")
        val a2 = createAllocation(meter["id"].asText(), total = "50", sponsor = "acme", provider = "cloudco")
        ingest(event(a1, amount = "30", endUser = "alice"))
        ingest(event(a1, amount = "10", endUser = "bob"))
        ingest(event(a2, amount = "5", endUser = "alice"))

        val provider = admin.get("/api/v1/views/providers/cloudco")
        val position = provider["meters"][0]
        position["meter_code"].asText() shouldBe "gpu_minutes"
        position["allocations"].asInt() shouldBe 2
        position.decimal("granted") shouldBeEqualComparingTo BigDecimal("150")
        position.decimal("consumed") shouldBeEqualComparingTo BigDecimal("45")
        position.decimal("outstanding") shouldBeEqualComparingTo BigDecimal("105")
        position.decimal("utilization") shouldBeEqualComparingTo BigDecimal("0.3")

        val sponsor = admin.get("/api/v1/views/sponsors/acme")
        sponsor["top_consumers"].map { it["end_user_id"].asText() } shouldBe listOf("alice", "bob")
        sponsor["top_consumers"][0].decimal("consumed") shouldBeEqualComparingTo BigDecimal("35")
        val forecast = sponsor["forecasts"][0]
        forecast.decimal("average_daily_burn") shouldBeEqualComparingTo BigDecimal("45").divide(BigDecimal("7"), 4, java.math.RoundingMode.HALF_UP)
        forecast["projected_depletion_at"].shouldNotBeNull()

        val alice = admin.get("/api/v1/views/end-users/alice")
        alice.decimal("used_today") shouldBeEqualComparingTo BigDecimal("35")
        alice.decimal("used_this_month") shouldBeEqualComparingTo BigDecimal("35")
        alice["by_allocation"].toList() shouldHaveSize 2
        alice["recent_events"].toList() shouldHaveSize 2
    }

    @Test
    fun `read-only tokens can use the views`() {
        api(tenant, "usage:read").get("/api/v1/views/sponsors/nobody")["meters"].toList() shouldHaveSize 0
    }
}
