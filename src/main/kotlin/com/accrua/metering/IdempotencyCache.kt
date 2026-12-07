package com.accrua.metering

import com.accrua.config.AccruaProperties
import com.fasterxml.jackson.databind.ObjectMapper
import kotlinx.coroutines.reactor.awaitSingleOrNull
import org.slf4j.LoggerFactory
import org.springframework.data.redis.core.ReactiveStringRedisTemplate
import org.springframework.stereotype.Component
import java.util.UUID

/** What is remembered about an accepted event: enough to answer a retry without touching Postgres. */
data class CachedReceipt(val eventId: UUID, val fingerprint: String)

/**
 * Redis fast path for idempotent retries.
 *
 * This cache is an optimisation only. The `(tenant_id, idempotency_key)` unique constraint
 * in Postgres is the source of truth, so every Redis failure is swallowed (fail-open):
 * a Redis outage costs latency, never correctness.
 */
@Component
class IdempotencyCache(
    private val redis: ReactiveStringRedisTemplate,
    private val objectMapper: ObjectMapper,
    private val properties: AccruaProperties,
) {
    private val log = LoggerFactory.getLogger(javaClass)

    suspend fun get(tenantId: String, idempotencyKey: String): CachedReceipt? {
        if (!properties.idempotency.cacheEnabled) return null
        return try {
            redis.opsForValue().get(key(tenantId, idempotencyKey)).awaitSingleOrNull()
                ?.let { objectMapper.readValue(it, CachedReceipt::class.java) }
        } catch (e: Exception) {
            log.debug("Idempotency cache read failed (falling back to database): {}", e.message)
            null
        }
    }

    suspend fun put(tenantId: String, idempotencyKey: String, receipt: CachedReceipt) {
        if (!properties.idempotency.cacheEnabled) return
        try {
            redis.opsForValue()
                .set(key(tenantId, idempotencyKey), objectMapper.writeValueAsString(receipt), properties.idempotency.cacheTtl)
                .awaitSingleOrNull()
        } catch (e: Exception) {
            log.debug("Idempotency cache write failed: {}", e.message)
        }
    }

    private fun key(tenantId: String, idempotencyKey: String) = "accrua:idem:$tenantId:$idempotencyKey"
}
