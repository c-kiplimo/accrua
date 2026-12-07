package com.accrua.rules

import com.accrua.support.IntegrationTest
import io.kotest.matchers.collections.shouldHaveSize
import io.kotest.matchers.shouldBe
import io.kotest.matchers.string.shouldContain
import org.junit.jupiter.api.Test
import org.springframework.http.HttpStatus
import java.util.UUID

class RulesIT : IntegrationTest() {

    private fun createRule(body: Map<String, Any?>) = admin.post("/api/v1/rules", body, HttpStatus.CREATED)

    @Test
    fun `reject rule blocks oversized events`() {
        val allocation = createAllocation(createMeter()["id"].asText(), total = "1000")
        createRule(mapOf("name" to "max 10 per call", "type" to "MAX_EVENT_AMOUNT", "threshold" to "10"))

        val rejected = ingest(event(allocation, amount = "11"), HttpStatus.UNPROCESSABLE_ENTITY)
        rejected["reason"].asText() shouldBe "rule_violation"
        rejected["message"].asText() shouldContain "max 10 per call"

        ingest(event(allocation, amount = "10"))["status"].asText() shouldBe "ACCEPTED"
    }

    @Test
    fun `end user daily limit is enforced across events`() {
        val allocation = createAllocation(createMeter()["id"].asText(), total = "1000")
        createRule(mapOf("name" to "daily cap", "type" to "END_USER_DAILY_LIMIT", "threshold" to "25"))

        ingest(event(allocation, amount = "20", endUser = "alice"))
        ingest(event(allocation, amount = "6", endUser = "alice"), HttpStatus.UNPROCESSABLE_ENTITY)["reason"].asText() shouldBe "rule_violation"
        // other end users have their own budget
        ingest(event(allocation, amount = "20", endUser = "bob"))["status"].asText() shouldBe "ACCEPTED"
    }

    @Test
    fun `flag rules accept the event with a warning`() {
        val allocation = createAllocation(createMeter()["id"].asText(), total = "1000")
        createRule(mapOf("name" to "heavy usage", "type" to "ALLOCATION_DAILY_LIMIT", "threshold" to "5", "action" to "FLAG"))

        val receipt = ingest(event(allocation, amount = "8"))

        receipt["status"].asText() shouldBe "ACCEPTED"
        receipt["warnings"].toList() shouldHaveSize 1
    }

    @Test
    fun `scoped rules only apply to their allocation and deactivated rules stop applying`() {
        val meter = createMeter()["id"].asText()
        val restricted = createAllocation(meter, total = "1000")
        val free = createAllocation(meter, total = "1000")
        val rule = createRule(
            mapOf("name" to "share", "type" to "END_USER_SHARE_LIMIT", "threshold" to "0.01", "scope_allocation_id" to restricted["id"].asText()),
        )

        ingest(event(restricted, amount = "11"), HttpStatus.UNPROCESSABLE_ENTITY)
        ingest(event(free, amount = "11"))

        admin.delete("/api/v1/rules/${rule["id"].asText()}")
        ingest(event(restricted, amount = "11"))["status"].asText() shouldBe "ACCEPTED"
        admin.get("/api/v1/rules").toList() shouldHaveSize 0
        admin.get("/api/v1/rules?active_only=false").toList() shouldHaveSize 1
    }

    @Test
    fun `rule validation`() {
        admin.post("/api/v1/rules", mapOf("name" to "bad", "type" to "END_USER_SHARE_LIMIT", "threshold" to "2"), HttpStatus.BAD_REQUEST)
        admin.post(
            "/api/v1/rules",
            mapOf("name" to "x", "type" to "MAX_EVENT_AMOUNT", "threshold" to "1", "scope_allocation_id" to UUID.randomUUID().toString()),
            HttpStatus.NOT_FOUND,
        )
        admin.get("/api/v1/rules/${UUID.randomUUID()}", HttpStatus.NOT_FOUND)
    }
}
