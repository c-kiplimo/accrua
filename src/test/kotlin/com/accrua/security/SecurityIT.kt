package com.accrua.security

import com.accrua.support.Api
import com.accrua.support.IntegrationTest
import io.kotest.matchers.shouldBe
import io.kotest.matchers.string.shouldNotBeBlank
import org.junit.jupiter.api.Test
import org.springframework.http.HttpStatus
import java.time.Duration

class SecurityIT : IntegrationTest() {

    @Test
    fun `requests without a valid token are unauthorized`() {
        Api(webTestClient, null).status("GET", "/api/v1/meters") shouldBe HttpStatus.UNAUTHORIZED
        Api(webTestClient, "not-a-jwt").status("GET", "/api/v1/meters") shouldBe HttpStatus.UNAUTHORIZED
        Api(webTestClient, token(tenant, "admin", ttl = Duration.ofSeconds(-120))).status("GET", "/api/v1/meters") shouldBe HttpStatus.UNAUTHORIZED
    }

    @Test
    fun `scopes restrict what a token can do`() {
        val reader = api(tenant, "usage:read")
        val writer = api(tenant, "events:write")

        reader.status("GET", "/api/v1/meters") shouldBe HttpStatus.OK
        reader.status("POST", "/api/v1/meters", mapOf("code" to "x")) shouldBe HttpStatus.FORBIDDEN
        reader.status("POST", "/api/v1/events", mapOf("amount" to "1")) shouldBe HttpStatus.FORBIDDEN

        writer.status("GET", "/api/v1/meters") shouldBe HttpStatus.FORBIDDEN
        writer.status("POST", "/api/v1/allocations", mapOf("x" to "y")) shouldBe HttpStatus.FORBIDDEN

        // Tenant admins cannot run cross-tenant jobs.
        admin.status("POST", "/api/v1/operations/decay-runs") shouldBe HttpStatus.FORBIDDEN
    }

    @Test
    fun `machine clients with events write scope can ingest`() {
        val allocation = createAllocation(createMeter()["id"].asText())
        ingest(event(allocation), api = api(tenant, "events:write"))["status"].asText() shouldBe "ACCEPTED"
    }

    @Test
    fun `tokens without a tenant claim are forbidden`() {
        Api(webTestClient, token(null, "admin")).status("GET", "/api/v1/meters") shouldBe HttpStatus.FORBIDDEN
    }

    @Test
    fun `health, metrics and API docs are public and requests are traced`() {
        val anonymous = Api(webTestClient, null)
        anonymous.get("/actuator/health")["status"].asText() shouldBe "UP"
        anonymous.status("GET", "/actuator/health/readiness") shouldBe HttpStatus.OK
        anonymous.status("GET", "/actuator/prometheus") shouldBe HttpStatus.OK
        anonymous.get("/v3/api-docs")["info"]["title"].asText() shouldBe "Accrua API"

        val requestId = webTestClient.get().uri("/actuator/health").exchange()
            .returnResult(String::class.java).responseHeaders.getFirst("X-Request-Id")
        requestId!!.shouldNotBeBlank()

        webTestClient.get().uri("/actuator/health").header("X-Request-Id", "abc-123").exchange()
            .expectHeader().valueEquals("X-Request-Id", "abc-123")
    }

    @Test
    fun `the dev token endpoint is not available outside the local profile`() {
        Api(webTestClient, null).status("POST", "/dev/token", mapOf("tenant_id" to "t")) shouldBe HttpStatus.NOT_FOUND
    }
}
