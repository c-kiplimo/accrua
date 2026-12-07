package com.accrua.metering

import com.accrua.common.TenantArgumentResolver
import com.accrua.config.AccruaProperties
import io.micrometer.core.instrument.MeterRegistry
import org.slf4j.LoggerFactory
import org.springframework.data.redis.core.ReactiveStringRedisTemplate
import org.springframework.http.HttpMethod
import org.springframework.http.HttpStatus
import org.springframework.http.MediaType
import org.springframework.stereotype.Component
import org.springframework.web.server.ServerWebExchange
import org.springframework.web.server.WebFilter
import org.springframework.web.server.WebFilterChain
import reactor.core.publisher.Mono
import java.security.Principal
import java.time.Clock
import java.time.Duration

/**
 * Per-tenant fixed-window rate limit on the ingestion endpoints, shared across all
 * instances through Redis (`INCR` + `EXPIRE`). Protects the database from a single
 * noisy tenant. Fails open: if Redis is unavailable requests are let through.
 */
@Component
class RateLimitFilter(
    private val redis: ReactiveStringRedisTemplate,
    private val properties: AccruaProperties,
    private val tenantResolver: TenantArgumentResolver,
    private val clock: Clock,
    meterRegistry: MeterRegistry,
) : WebFilter {
    private val log = LoggerFactory.getLogger(javaClass)
    private val throttled = meterRegistry.counter("accrua.ratelimit.throttled")

    override fun filter(exchange: ServerWebExchange, chain: WebFilterChain): Mono<Void> {
        val limit = properties.rateLimit.requestsPerSecond
        val request = exchange.request
        if (!properties.rateLimit.enabled || limit <= 0 || request.method != HttpMethod.POST ||
            !request.path.value().startsWith("/api/v1/events")
        ) {
            return chain.filter(exchange)
        }
        return exchange.getPrincipal<Principal>()
            .flatMap { principal ->
                val tenant = runCatching { tenantResolver.tenantOf(principal) }.getOrNull()
                    ?: return@flatMap Mono.just(true)
                val window = clock.millis() / 1000
                val key = "accrua:rl:$tenant:$window"
                redis.opsForValue().increment(key)
                    .flatMap { count ->
                        val allowed = count <= limit
                        if (count == 1L) redis.expire(key, Duration.ofSeconds(2)).thenReturn(allowed) else Mono.just(allowed)
                    }
                    .onErrorResume { e ->
                        log.debug("Rate limiter unavailable, allowing request: {}", e.message)
                        Mono.just(true)
                    }
            }
            .defaultIfEmpty(true)
            .flatMap { allowed ->
                if (allowed) {
                    chain.filter(exchange)
                } else {
                    throttled.increment()
                    reject(exchange)
                }
            }
    }

    private fun reject(exchange: ServerWebExchange): Mono<Void> {
        val response = exchange.response
        response.statusCode = HttpStatus.TOO_MANY_REQUESTS
        response.headers.contentType = MediaType.APPLICATION_PROBLEM_JSON
        response.headers.set("Retry-After", "1")
        val body = """{"type":"about:blank","title":"Too Many Requests","status":429,"code":"rate_limited","detail":"Tenant ingestion rate limit exceeded"}"""
        return response.writeWith(Mono.just(response.bufferFactory().wrap(body.toByteArray())))
    }
}
