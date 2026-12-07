package com.accrua.support

import com.accrua.config.SecurityConfig
import com.fasterxml.jackson.databind.JsonNode
import com.nimbusds.jose.jwk.source.ImmutableSecret
import org.junit.jupiter.api.BeforeEach
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.beans.factory.annotation.Value
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability
import org.springframework.boot.test.autoconfigure.web.reactive.AutoConfigureWebTestClient
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.http.HttpStatus
import org.springframework.r2dbc.core.DatabaseClient
import org.springframework.security.oauth2.jose.jws.MacAlgorithm
import org.springframework.security.oauth2.jwt.JwsHeader
import org.springframework.security.oauth2.jwt.JwtClaimsSet
import org.springframework.security.oauth2.jwt.JwtEncoderParameters
import org.springframework.security.oauth2.jwt.NimbusJwtEncoder
import org.springframework.test.context.ActiveProfiles
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.springframework.test.web.reactive.server.WebTestClient
import org.testcontainers.containers.GenericContainer
import org.testcontainers.containers.PostgreSQLContainer
import org.testcontainers.kafka.KafkaContainer
import org.testcontainers.utility.DockerImageName
import java.math.BigDecimal
import java.time.Duration
import java.time.Instant
import java.util.UUID

/**
 * Base class for integration tests: the full application against real PostgreSQL,
 * Redis and Kafka containers (started once per JVM and shared by all test classes).
 *
 * Every test gets its own random tenant, so tests are isolated without truncating tables,
 * which also exercises tenant isolation on every query.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@AutoConfigureWebTestClient(timeout = "30s")
@AutoConfigureObservability
@ActiveProfiles("test")
abstract class IntegrationTest {

    @Autowired
    lateinit var webTestClient: WebTestClient

    @Autowired
    lateinit var db: DatabaseClient

    @Value("\${accrua.security.jwt-hmac-secret}")
    lateinit var secret: String

    lateinit var tenant: String
    lateinit var admin: Api

    @BeforeEach
    fun setUpTenant() {
        tenant = "tenant-${UUID.randomUUID()}"
        admin = api(tenant, "admin")
    }

    fun token(tenant: String?, vararg scopes: String, ttl: Duration = Duration.ofMinutes(10)): String {
        val encoder = NimbusJwtEncoder(ImmutableSecret(SecurityConfig.hmacKey(secret)))
        val now = Instant.now()
        val expiresAt = now.plus(ttl)
        // Expired tokens (negative ttl) must still be well-formed: issued before they expire.
        val issuedAt = if (ttl.isNegative) expiresAt.minus(Duration.ofMinutes(5)) else now
        val claims = JwtClaimsSet.builder()
            .subject("test")
            .issuedAt(issuedAt)
            .expiresAt(expiresAt)
            .claim("scope", scopes.joinToString(" "))
            .apply { if (tenant != null) claim("tenant_id", tenant) }
            .build()
        return encoder.encode(JwtEncoderParameters.from(JwsHeader.with(MacAlgorithm.HS256).build(), claims)).tokenValue
    }

    fun api(tenant: String, vararg scopes: String) = Api(webTestClient, token(tenant, *scopes))

    // ---------------------------------------------------------------- fixtures

    fun createMeter(
        code: String = "api_calls_${UUID.randomUUID().toString().take(8)}",
        pricing: Map<String, Any> = mapOf("type" to "flat", "unit_price" to "0.01"),
        aggregation: String = "SUM",
        currency: String = "USD",
        api: Api = admin,
    ): JsonNode = api.post(
        "/api/v1/meters",
        mapOf("code" to code, "name" to "Meter $code", "unit" to "calls", "aggregation" to aggregation, "pricing" to pricing, "currency" to currency),
        HttpStatus.CREATED,
    )

    fun createAllocation(
        meterId: String,
        total: String = "100",
        sponsor: String = "sponsor-1",
        provider: String = "provider-1",
        extra: Map<String, Any?> = emptyMap(),
        api: Api = admin,
    ): JsonNode = api.post(
        "/api/v1/allocations",
        mapOf("sponsor_id" to sponsor, "provider_id" to provider, "meter_id" to meterId, "total_amount" to total) + extra,
        HttpStatus.CREATED,
    )

    fun event(
        allocation: JsonNode,
        amount: String = "1",
        endUser: String = "user-1",
        key: String? = UUID.randomUUID().toString(),
        occurredAt: Instant? = null,
        eventType: String = "api_call",
    ): Map<String, Any?> = mapOf(
        "allocation_id" to allocation["id"].asText(),
        "meter_id" to allocation["meter_id"].asText(),
        "end_user_id" to endUser,
        "event_type" to eventType,
        "amount" to amount,
        "idempotency_key" to key,
        "occurred_at" to occurredAt?.toString(),
    ).filterValues { it != null }

    fun ingest(body: Map<String, Any?>, expected: HttpStatus = HttpStatus.CREATED, api: Api = admin): JsonNode =
        api.post("/api/v1/events", body, expected)

    fun allocation(id: String, api: Api = admin): JsonNode = api.get("/api/v1/allocations/$id")

    fun JsonNode.decimal(field: String): BigDecimal = BigDecimal(this[field].asText())

    companion object {
        private val postgres = PostgreSQLContainer(DockerImageName.parse("postgres:16"))
            .withDatabaseName("accrua")
            .withUsername("accrua")
            .withPassword("accrua")

        private val redis = GenericContainer(DockerImageName.parse("redis:7-alpine")).withExposedPorts(6379)

        private val kafka = KafkaContainer(DockerImageName.parse("apache/kafka:3.8.0"))

        init {
            listOf(postgres, redis, kafka).forEach { it.start() }
        }

        @JvmStatic
        @DynamicPropertySource
        fun properties(registry: DynamicPropertyRegistry) {
            registry.add("spring.r2dbc.url") { "r2dbc:postgresql://${postgres.host}:${postgres.firstMappedPort}/accrua" }
            registry.add("spring.r2dbc.username") { postgres.username }
            registry.add("spring.r2dbc.password") { postgres.password }
            registry.add("spring.flyway.url") { postgres.jdbcUrl }
            registry.add("spring.flyway.user") { postgres.username }
            registry.add("spring.flyway.password") { postgres.password }
            registry.add("spring.data.redis.host") { redis.host }
            registry.add("spring.data.redis.port") { redis.firstMappedPort }
            registry.add("spring.kafka.bootstrap-servers") { kafka.bootstrapServers }
        }
    }
}
