package com.accrua.outbox

import com.accrua.common.instant
import com.accrua.common.int
import com.accrua.common.long
import com.accrua.common.string
import com.accrua.common.toDb
import com.accrua.common.uuid
import com.fasterxml.jackson.databind.ObjectMapper
import io.r2dbc.postgresql.codec.Json
import kotlinx.coroutines.flow.toList
import org.springframework.r2dbc.core.DatabaseClient
import org.springframework.r2dbc.core.awaitOne
import org.springframework.r2dbc.core.awaitRowsUpdated
import org.springframework.r2dbc.core.flow
import org.springframework.stereotype.Component
import org.springframework.stereotype.Repository
import java.time.Clock
import java.time.Instant
import java.util.UUID

/** Envelope for every event Accrua publishes; consumers can rely on this shape. */
data class DomainEvent<T>(
    val eventId: UUID,
    val eventType: String,
    val tenantId: String,
    val occurredAt: Instant,
    val data: T,
)

data class OutboxMessage(
    val id: UUID,
    val tenantId: String,
    val aggregateType: String,
    val aggregateId: UUID,
    val eventType: String,
    val topic: String,
    val messageKey: String,
    val payload: String,
    val createdAt: Instant,
    val attempts: Int,
)

@Repository
class OutboxRepository(private val db: DatabaseClient) {

    suspend fun insert(message: OutboxMessage) {
        db.sql(
            """
            INSERT INTO outbox_events (id, tenant_id, aggregate_type, aggregate_id, event_type, topic, message_key, payload, created_at)
            VALUES (:id, :tenantId, :aggregateType, :aggregateId, :eventType, :topic, :messageKey, :payload, :createdAt)
            """,
        )
            .bind("id", message.id)
            .bind("tenantId", message.tenantId)
            .bind("aggregateType", message.aggregateType)
            .bind("aggregateId", message.aggregateId)
            .bind("eventType", message.eventType)
            .bind("topic", message.topic)
            .bind("messageKey", message.messageKey)
            .bind("payload", Json.of(message.payload))
            .bind("createdAt", message.createdAt.toDb())
            .fetch().awaitRowsUpdated()
    }

    /**
     * Claims the oldest unpublished messages. `FOR UPDATE SKIP LOCKED` lets several
     * application instances relay concurrently without publishing a message twice.
     */
    suspend fun claimBatch(limit: Int): List<OutboxMessage> =
        db.sql(
            """
            SELECT * FROM outbox_events
            WHERE published_at IS NULL
            ORDER BY created_at
            LIMIT :limit
            FOR UPDATE SKIP LOCKED
            """,
        )
            .bind("limit", limit)
            .map { row, _ ->
                OutboxMessage(
                    id = row.uuid("id"),
                    tenantId = row.string("tenant_id"),
                    aggregateType = row.string("aggregate_type"),
                    aggregateId = row.uuid("aggregate_id"),
                    eventType = row.string("event_type"),
                    topic = row.string("topic"),
                    messageKey = row.string("message_key"),
                    payload = row.get("payload", Json::class.java)!!.asString(),
                    createdAt = row.instant("created_at"),
                    attempts = row.int("attempts"),
                )
            }
            .flow().toList()

    suspend fun markPublished(ids: Collection<UUID>, at: Instant) {
        if (ids.isEmpty()) return
        db.sql("UPDATE outbox_events SET published_at = :at, attempts = attempts + 1 WHERE id IN (:ids)")
            .bind("at", at.toDb())
            .bind("ids", ids.toList())
            .fetch().awaitRowsUpdated()
    }

    suspend fun markFailed(id: UUID, error: String) {
        db.sql("UPDATE outbox_events SET attempts = attempts + 1, last_error = :error WHERE id = :id")
            .bind("id", id)
            .bind("error", error.take(2000))
            .fetch().awaitRowsUpdated()
    }

    suspend fun countPending(): Long =
        db.sql("SELECT COUNT(*) AS c FROM outbox_events WHERE published_at IS NULL")
            .map { row, _ -> row.long("c") }
            .awaitOne()
}

/**
 * Records domain events in the outbox table. Must be called inside the same database
 * transaction as the state change it describes: either both commit or neither does.
 */
@Component
class DomainEventPublisher(
    private val outbox: OutboxRepository,
    private val objectMapper: ObjectMapper,
    private val clock: Clock,
) {
    suspend fun publish(
        tenantId: String,
        aggregateType: String,
        aggregateId: UUID,
        eventType: String,
        topic: String,
        messageKey: String,
        data: Any,
    ): UUID {
        val now = clock.instant()
        val eventId = UUID.randomUUID()
        val envelope = DomainEvent(eventId, eventType, tenantId, now, data)
        outbox.insert(
            OutboxMessage(
                id = eventId,
                tenantId = tenantId,
                aggregateType = aggregateType,
                aggregateId = aggregateId,
                eventType = eventType,
                topic = topic,
                messageKey = messageKey,
                payload = objectMapper.writeValueAsString(envelope),
                createdAt = now,
                attempts = 0,
            ),
        )
        return eventId
    }
}
