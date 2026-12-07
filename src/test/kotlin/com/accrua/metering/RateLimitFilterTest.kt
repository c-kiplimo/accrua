package com.accrua.metering

import com.accrua.common.TenantArgumentResolver
import com.accrua.config.AccruaProperties
import io.kotest.matchers.shouldBe
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import io.mockk.every
import io.mockk.mockk
import io.mockk.verify
import org.junit.jupiter.api.Test
import org.springframework.data.redis.core.ReactiveStringRedisTemplate
import org.springframework.data.redis.core.ReactiveValueOperations
import org.springframework.http.HttpStatus
import org.springframework.mock.http.server.reactive.MockServerHttpRequest
import org.springframework.mock.web.server.MockServerWebExchange
import org.springframework.security.oauth2.jwt.Jwt
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken
import org.springframework.web.server.ServerWebExchange
import org.springframework.web.server.WebFilterChain
import reactor.core.publisher.Mono
import java.time.Clock
import java.time.Instant
import java.time.ZoneOffset

class RateLimitFilterTest {

    private val values = mockk<ReactiveValueOperations<String, String>>()
    private val redis = mockk<ReactiveStringRedisTemplate> {
        every { opsForValue() } returns values
        every { expire(any(), any()) } returns Mono.just(true)
    }
    private val properties = AccruaProperties(rateLimit = AccruaProperties.RateLimit(enabled = true, requestsPerSecond = 2))
    private val clock = Clock.fixed(Instant.parse("2026-01-01T00:00:00Z"), ZoneOffset.UTC)
    private val filter = RateLimitFilter(redis, properties, TenantArgumentResolver(properties), clock, SimpleMeterRegistry())

    private var chainCalled = false
    private val chain = WebFilterChain { chainCalled = true; Mono.empty() }

    private fun exchange(path: String = "/api/v1/events", tenant: String? = "t1"): ServerWebExchange {
        val base = MockServerWebExchange.from(MockServerHttpRequest.post(path))
        if (tenant == null) return base
        val jwt = Jwt.withTokenValue("x").header("alg", "none").claim("tenant_id", tenant).build()
        return base.mutate().principal(Mono.just(JwtAuthenticationToken(jwt))).build()
    }

    @Test
    fun `allows requests within the limit and sets the window expiry once`() {
        every { values.increment(any<String>()) } returns Mono.just(1L)

        filter.filter(exchange(), chain).block()

        chainCalled shouldBe true
        verify(exactly = 1) { redis.expire("accrua:rl:t1:${clock.millis() / 1000}", any()) }
    }

    @Test
    fun `throttles requests over the limit with 429 and Retry-After`() {
        every { values.increment(any<String>()) } returns Mono.just(3L)
        val exchange = exchange()

        filter.filter(exchange, chain).block()

        chainCalled shouldBe false
        exchange.response.statusCode shouldBe HttpStatus.TOO_MANY_REQUESTS
        exchange.response.headers.getFirst("Retry-After") shouldBe "1"
    }

    @Test
    fun `fails open when Redis is unavailable`() {
        every { values.increment(any<String>()) } returns Mono.error(IllegalStateException("redis down"))

        filter.filter(exchange(), chain).block()

        chainCalled shouldBe true
    }

    @Test
    fun `ignores non-ingestion paths and anonymous requests`() {
        filter.filter(exchange(path = "/api/v1/meters"), chain).block()
        chainCalled shouldBe true

        chainCalled = false
        filter.filter(exchange(tenant = null), chain).block()
        chainCalled shouldBe true
        verify(exactly = 0) { values.increment(any<String>()) }
    }
}
