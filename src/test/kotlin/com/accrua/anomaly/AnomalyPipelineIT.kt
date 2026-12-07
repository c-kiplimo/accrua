package com.accrua.anomaly

import com.accrua.support.IntegrationTest
import io.kotest.matchers.collections.shouldContain
import io.kotest.matchers.shouldBe
import org.awaitility.kotlin.atMost
import org.awaitility.kotlin.await
import org.awaitility.kotlin.untilAsserted
import org.awaitility.kotlin.withPollInterval
import org.junit.jupiter.api.Test
import java.time.Duration
import java.time.Instant

/**
 * End-to-end event pipeline: ingestion -> outbox -> Kafka -> consumer -> anomaly -> outbox.
 */
class AnomalyPipelineIT : IntegrationTest() {

    @Test
    fun `a usage burst is detected asynchronously through Kafka`() {
        val allocation = createAllocation(createMeter()["id"].asText(), total = "100000")
        val now = Instant.now()

        // Ten days of steady, slightly varying usage...
        for (day in 10 downTo 1) {
            listOf(9, 10, 11).forEach { amount ->
                ingest(event(allocation, amount = (amount + day % 3).toString(), endUser = "steady-user", occurredAt = now.minus(Duration.ofDays(day.toLong()))))
            }
        }
        // ...then one huge event today.
        ingest(event(allocation, amount = "5000", endUser = "steady-user"))

        val id = allocation["id"].asText()
        await withPollInterval Duration.ofMillis(250) atMost Duration.ofSeconds(60) untilAsserted {
            val types = admin.get("/api/v1/anomalies?allocation_id=$id").map { it["type"].asText() }
            types shouldContain "DAILY_USAGE_SPIKE"
            types shouldContain "LARGE_EVENT"
        }

        val anomaly = admin.get("/api/v1/anomalies?allocation_id=$id").first { it["type"].asText() == "LARGE_EVENT" }
        anomaly["end_user_id"].asText() shouldBe "steady-user"
        anomaly["severity"].asText() shouldBe "HIGH"
    }
}
