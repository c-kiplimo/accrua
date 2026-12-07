package com.accrua.config

import org.springframework.boot.context.properties.ConfigurationProperties
import java.time.Duration

/**
 * Type-safe view of the `accrua.*` configuration tree (see application.yml for documentation).
 */
@ConfigurationProperties("accrua")
data class AccruaProperties(
    val security: Security = Security(),
    val kafka: Kafka = Kafka(),
    val outbox: Outbox = Outbox(),
    val ingestion: Ingestion = Ingestion(),
    val idempotency: Idempotency = Idempotency(),
    val rateLimit: RateLimit = RateLimit(),
    val decay: Decay = Decay(),
    val billing: Billing = Billing(),
    val anomaly: Anomaly = Anomaly(),
) {
    data class Security(
        val tenantClaim: String = "tenant_id",
        val jwtHmacSecret: String = "",
        val devTokenEndpointEnabled: Boolean = false,
    )

    data class Kafka(
        val enabled: Boolean = true,
        val partitions: Int = 3,
        val replicationFactor: Short = 1,
        val topics: Topics = Topics(),
    )

    data class Topics(
        val usageEvents: String = "accrua.usage.recorded",
        val allocationEvents: String = "accrua.allocation.changed",
        val invoiceEvents: String = "accrua.invoice.changed",
        val anomalyEvents: String = "accrua.anomaly.detected",
    ) {
        fun all(): List<String> = listOf(usageEvents, allocationEvents, invoiceEvents, anomalyEvents)
    }

    data class Outbox(
        val publishInterval: Duration = Duration.ofMillis(500),
        val batchSize: Int = 200,
    )

    data class Ingestion(
        val maxEventAge: Duration = Duration.ofDays(7),
        val maxFutureSkew: Duration = Duration.ofMinutes(5),
        val maxBatchSize: Int = 1000,
    )

    data class Idempotency(
        val cacheEnabled: Boolean = true,
        val cacheTtl: Duration = Duration.ofHours(24),
    )

    data class RateLimit(
        val enabled: Boolean = true,
        val requestsPerSecond: Long = 2000,
    )

    data class Decay(
        val enabled: Boolean = true,
        val cron: String = "0 */15 * * * *",
        val batchSize: Int = 500,
    )

    data class Billing(
        val invoiceGenerationEnabled: Boolean = true,
        val invoiceGenerationCron: String = "0 30 0 1 * *",
        val overdueCron: String = "0 0 * * * *",
        val paymentTerms: Duration = Duration.ofDays(30),
    )

    data class Anomaly(
        val lookbackDays: Int = 30,
        val minHistoryDays: Int = 7,
        val zScoreThreshold: Double = 3.0,
        val spikeRatio: Double = 5.0,
        val minEventsForSpike: Int = 10,
    )
}
