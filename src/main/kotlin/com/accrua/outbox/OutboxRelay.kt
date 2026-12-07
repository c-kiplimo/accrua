package com.accrua.outbox

import com.accrua.config.AccruaProperties
import io.micrometer.core.instrument.MeterRegistry
import kotlinx.coroutines.future.await
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.slf4j.LoggerFactory
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.scheduling.annotation.Scheduled
import org.springframework.stereotype.Component
import org.springframework.transaction.reactive.TransactionalOperator
import org.springframework.transaction.reactive.executeAndAwait
import java.time.Clock
import java.util.UUID
import java.util.concurrent.atomic.AtomicLong

/**
 * Relays committed outbox rows to Kafka (at-least-once delivery).
 *
 * Messages are claimed with `FOR UPDATE SKIP LOCKED`, published in creation order and
 * marked as published in the same transaction. If the broker is unavailable the batch
 * stops at the first failure and is retried on the next tick, preserving ordering.
 * Consumers deduplicate on the envelope's `event_id`.
 */
@Component
@ConditionalOnProperty("accrua.kafka.enabled", havingValue = "true", matchIfMissing = true)
class OutboxRelay(
    private val outbox: OutboxRepository,
    private val kafkaTemplate: KafkaTemplate<String, String>,
    private val tx: TransactionalOperator,
    private val properties: AccruaProperties,
    private val clock: Clock,
    meterRegistry: MeterRegistry,
) {
    private val log = LoggerFactory.getLogger(javaClass)
    private val published = meterRegistry.counter("accrua.outbox.published")
    private val failed = meterRegistry.counter("accrua.outbox.failures")
    private val pending = AtomicLong(0).also { meterRegistry.gauge("accrua.outbox.pending", it) }

    @Scheduled(fixedDelayString = "\${accrua.outbox.publish-interval:500ms}")
    fun scheduledRelay() = runBlocking {
        try {
            relayOnce()
            pending.set(outbox.countPending())
        } catch (e: Exception) {
            log.warn("Outbox relay iteration failed: {}", e.message)
        }
    }

    /** Publishes one batch; returns the number of messages delivered. */
    suspend fun relayOnce(): Int = tx.executeAndAwait {
        val batch = outbox.claimBatch(properties.outbox.batchSize)
        val delivered = mutableListOf<UUID>()
        for (message in batch) {
            try {
                withTimeout(SEND_TIMEOUT_MS) {
                    kafkaTemplate.send(message.topic, message.messageKey, message.payload).await()
                }
                delivered += message.id
            } catch (e: Exception) {
                failed.increment()
                log.warn("Failed to publish outbox message {} to {}: {}", message.id, message.topic, e.message)
                outbox.markFailed(message.id, e.message ?: e.javaClass.simpleName)
                break
            }
        }
        outbox.markPublished(delivered, clock.instant())
        published.increment(delivered.size.toDouble())
        delivered.size
    }

    companion object {
        private const val SEND_TIMEOUT_MS = 10_000L
    }
}
