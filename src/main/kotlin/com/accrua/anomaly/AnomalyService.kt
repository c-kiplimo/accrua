package com.accrua.anomaly

import com.accrua.common.decimal
import com.accrua.common.instant
import com.accrua.common.localDate
import com.accrua.common.string
import com.accrua.common.toDb
import com.accrua.common.uuid
import com.accrua.config.AccruaProperties
import com.accrua.metering.UsageEventRepository
import com.accrua.metering.UsageRecorded
import com.accrua.outbox.DomainEvent
import com.accrua.outbox.DomainEventPublisher
import com.fasterxml.jackson.core.type.TypeReference
import com.fasterxml.jackson.databind.ObjectMapper
import io.micrometer.core.instrument.MeterRegistry
import io.r2dbc.spi.Readable
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking
import org.slf4j.LoggerFactory
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.kafka.annotation.KafkaListener
import org.springframework.r2dbc.core.DatabaseClient
import org.springframework.r2dbc.core.awaitOneOrNull
import org.springframework.r2dbc.core.flow
import org.springframework.stereotype.Component
import org.springframework.stereotype.Repository
import org.springframework.stereotype.Service
import org.springframework.transaction.reactive.TransactionalOperator
import org.springframework.transaction.reactive.executeAndAwait
import java.math.BigDecimal
import java.time.Clock
import java.time.Instant
import java.time.LocalDate
import java.time.ZoneOffset
import java.util.UUID

data class Anomaly(
    val id: UUID,
    val tenantId: String,
    val allocationId: UUID,
    val endUserId: String,
    val type: AnomalyType,
    val severity: Severity,
    val observedValue: BigDecimal,
    val baselineValue: BigDecimal,
    val score: BigDecimal,
    val detectedOn: LocalDate,
    val eventId: UUID,
    val createdAt: Instant,
)

@Repository
class AnomalyRepository(private val db: DatabaseClient) {

    /** At most one anomaly per (allocation, end user, type, day): redelivered events are harmless. */
    suspend fun insertIfAbsent(a: Anomaly): Boolean =
        db.sql(
            """
            INSERT INTO anomalies (id, tenant_id, allocation_id, end_user_id, anomaly_type, severity, observed_value, baseline_value,
                                   score, detected_on, event_id, created_at)
            VALUES (:id, :tenantId, :allocationId, :endUserId, :type, :severity, :observed, :baseline, :score, :detectedOn, :eventId, :createdAt)
            ON CONFLICT (tenant_id, allocation_id, end_user_id, anomaly_type, detected_on) DO NOTHING
            RETURNING id
            """,
        )
            .bind("id", a.id)
            .bind("tenantId", a.tenantId)
            .bind("allocationId", a.allocationId)
            .bind("endUserId", a.endUserId)
            .bind("type", a.type.name)
            .bind("severity", a.severity.name)
            .bind("observed", a.observedValue)
            .bind("baseline", a.baselineValue)
            .bind("score", a.score)
            .bind("detectedOn", a.detectedOn)
            .bind("eventId", a.eventId)
            .bind("createdAt", a.createdAt.toDb())
            .map { row, _ -> row.uuid("id") }
            .awaitOneOrNull() != null

    suspend fun find(tenantId: String, allocationId: UUID?, limit: Int): List<Anomaly> =
        db.sql(
            """
            SELECT * FROM anomalies
            WHERE tenant_id = :tenantId AND (CAST(:allocationId AS UUID) IS NULL OR allocation_id = :allocationId)
            ORDER BY created_at DESC LIMIT :limit
            """,
        )
            .bind("tenantId", tenantId)
            .let { if (allocationId == null) it.bindNull("allocationId", UUID::class.java) else it.bind("allocationId", allocationId) }
            .bind("limit", limit)
            .map { row, _ -> map(row) }
            .flow().toList()

    private fun map(row: Readable) = Anomaly(
        id = row.uuid("id"),
        tenantId = row.string("tenant_id"),
        allocationId = row.uuid("allocation_id"),
        endUserId = row.string("end_user_id"),
        type = AnomalyType.valueOf(row.string("anomaly_type")),
        severity = Severity.valueOf(row.string("severity")),
        observedValue = row.decimal("observed_value"),
        baselineValue = row.decimal("baseline_value"),
        score = row.decimal("score"),
        detectedOn = row.localDate("detected_on"),
        eventId = row.uuid("event_id"),
        createdAt = row.instant("created_at"),
    )
}

/**
 * Asynchronous consumer side of the pipeline: analyses every recorded usage event
 * off the request path, so detection cost never adds ingestion latency.
 */
@Service
class AnomalyService(
    private val usage: UsageEventRepository,
    private val anomalies: AnomalyRepository,
    private val events: DomainEventPublisher,
    private val tx: TransactionalOperator,
    private val properties: AccruaProperties,
    private val clock: Clock,
    private val meterRegistry: MeterRegistry,
) {
    private val log = LoggerFactory.getLogger(javaClass)

    suspend fun analyze(tenantId: String, event: UsageRecorded): List<Anomaly> {
        val config = properties.anomaly
        val day = event.occurredAt.atZone(ZoneOffset.UTC).toLocalDate()
        val dayStart = day.atStartOfDay().toInstant(ZoneOffset.UTC)
        val historyStart = day.minusDays(config.lookbackDays.toLong()).atStartOfDay().toInstant(ZoneOffset.UTC)
        val dayEnd = day.plusDays(1).atStartOfDay().toInstant(ZoneOffset.UTC)

        val daily = usage.dailyTotals(tenantId, event.allocationId, event.endUserId, historyStart, dayEnd).associate { it.day to it.total }
        val firstActiveDay = daily.keys.filter { it.isBefore(day) }.minOrNull()
        val history = if (firstActiveDay == null) {
            emptyList()
        } else {
            // Zero-fill days without usage between the first active day and yesterday.
            generateSequence(firstActiveDay) { it.plusDays(1) }.takeWhile { it.isBefore(day) }
                .map { daily[it] ?: BigDecimal.ZERO }.toList()
        }
        val today = daily[day] ?: BigDecimal.ZERO

        val (recentCount, recentMean) = usage.recentEventStats(tenantId, event.allocationId, event.eventId, RECENT_WINDOW)

        val findings = listOfNotNull(
            AnomalyDetector.dailySpike(history, today, config.minHistoryDays, config.zScoreThreshold, config.spikeRatio),
            AnomalyDetector.largeEvent(event.amount, recentCount, recentMean, config.minEventsForSpike, config.spikeRatio),
        )
        if (findings.isEmpty()) return emptyList()

        val now = clock.instant()
        return tx.executeAndAwait {
            findings.mapNotNull { finding ->
                val anomaly = Anomaly(
                    id = UUID.randomUUID(),
                    tenantId = tenantId,
                    allocationId = event.allocationId,
                    endUserId = event.endUserId,
                    type = finding.type,
                    severity = finding.severity,
                    observedValue = finding.observed,
                    baselineValue = finding.baseline,
                    score = BigDecimal.valueOf(finding.score),
                    detectedOn = day,
                    eventId = event.eventId,
                    createdAt = now,
                )
                if (!anomalies.insertIfAbsent(anomaly)) return@mapNotNull null
                events.publish(
                    tenantId = tenantId,
                    aggregateType = "anomaly",
                    aggregateId = anomaly.id,
                    eventType = "anomaly.detected",
                    topic = properties.kafka.topics.anomalyEvents,
                    messageKey = event.allocationId.toString(),
                    data = anomaly,
                )
                meterRegistry.counter("accrua.anomalies.detected", "type", finding.type.name, "severity", finding.severity.name).increment()
                log.info("Anomaly {} ({}) on allocation {} for end user {}: score {}", finding.type, finding.severity, event.allocationId, event.endUserId, finding.score)
                anomaly
            }
        }
    }

    suspend fun list(tenantId: String, allocationId: UUID?, limit: Int): List<Anomaly> = anomalies.find(tenantId, allocationId, limit)

    companion object {
        private const val RECENT_WINDOW = 100
    }
}

@Component
@ConditionalOnProperty("accrua.kafka.enabled", havingValue = "true", matchIfMissing = true)
class UsageRecordedConsumer(
    private val anomalyService: AnomalyService,
    private val objectMapper: ObjectMapper,
) {
    @KafkaListener(
        id = "accrua-anomaly-detector",
        groupId = "accrua-anomaly-detector",
        topics = ["\${accrua.kafka.topics.usage-events}"],
    )
    fun onUsageRecorded(payload: String) = runBlocking {
        val envelope = objectMapper.readValue(payload, ENVELOPE)
        anomalyService.analyze(envelope.tenantId, envelope.data)
        Unit
    }

    companion object {
        private val ENVELOPE = object : TypeReference<DomainEvent<UsageRecorded>>() {}
    }
}
