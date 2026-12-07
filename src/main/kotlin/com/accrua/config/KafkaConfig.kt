package com.accrua.config

import org.apache.kafka.clients.admin.NewTopic
import org.slf4j.LoggerFactory
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.kafka.config.TopicBuilder
import org.springframework.kafka.core.KafkaAdmin
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.kafka.listener.CommonErrorHandler
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer
import org.springframework.kafka.listener.DefaultErrorHandler
import org.springframework.util.backoff.ExponentialBackOff

@Configuration
@ConditionalOnProperty("accrua.kafka.enabled", havingValue = "true", matchIfMissing = true)
class KafkaConfig(private val properties: AccruaProperties) {
    private val log = LoggerFactory.getLogger(javaClass)

    /** Declares the topics (and their dead-letter topics) Accrua owns. */
    @Bean
    fun accruaTopics(): KafkaAdmin.NewTopics {
        val kafka = properties.kafka
        val topics = kafka.topics.all().flatMap { name ->
            listOf(
                topic(name, kafka.partitions, kafka.replicationFactor),
                topic("$name.DLT", 1, kafka.replicationFactor),
            )
        }
        return KafkaAdmin.NewTopics(*topics.toTypedArray())
    }

    /**
     * Consumer failures are retried with exponential back-off; poison messages are then
     * parked on `<topic>.DLT` instead of blocking the partition forever.
     */
    @Bean
    fun kafkaErrorHandler(kafkaTemplate: KafkaTemplate<String, String>): CommonErrorHandler {
        val recoverer = DeadLetterPublishingRecoverer(kafkaTemplate)
        val backOff = ExponentialBackOff(500, 2.0).apply { maxElapsedTime = 10_000 }
        return DefaultErrorHandler(recoverer, backOff).apply {
            setRetryListeners({ record, ex, attempt ->
                log.warn("Retrying record {}-{}@{} (attempt {}): {}", record.topic(), record.partition(), record.offset(), attempt, ex.message)
            })
        }
    }

    private fun topic(name: String, partitions: Int, replicas: Short): NewTopic =
        TopicBuilder.name(name).partitions(partitions).replicas(replicas.toInt()).build()
}
