package com.accrua.config

import com.nimbusds.jose.jwk.source.ImmutableSecret
import io.swagger.v3.oas.annotations.Operation
import io.swagger.v3.oas.annotations.tags.Tag
import jakarta.validation.Valid
import jakarta.validation.constraints.Max
import jakarta.validation.constraints.Min
import jakarta.validation.constraints.NotBlank
import jakarta.validation.constraints.NotEmpty
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.security.oauth2.jose.jws.MacAlgorithm
import org.springframework.security.oauth2.jwt.JwsHeader
import org.springframework.security.oauth2.jwt.JwtClaimsSet
import org.springframework.security.oauth2.jwt.JwtEncoderParameters
import org.springframework.security.oauth2.jwt.NimbusJwtEncoder
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.RequestBody
import org.springframework.web.bind.annotation.RestController
import java.time.Clock
import java.time.Duration

/**
 * Mints HS256 tokens for local development and demos so the API can be explored
 * without running an identity provider. Only registered when
 * `accrua.security.dev-token-endpoint-enabled=true` (the `local` profile).
 */
@RestController
@Tag(name = "Development")
@ConditionalOnProperty("accrua.security.dev-token-endpoint-enabled", havingValue = "true")
class DevTokenController(
    private val properties: AccruaProperties,
    private val clock: Clock,
) {
    private val encoder = NimbusJwtEncoder(ImmutableSecret(SecurityConfig.hmacKey(properties.security.jwtHmacSecret)))

    @PostMapping("/dev/token")
    @Operation(summary = "Mint a development JWT (local profile only)")
    fun issue(@Valid @RequestBody request: DevTokenRequest): DevTokenResponse {
        val now = clock.instant()
        val ttl = Duration.ofSeconds(request.ttlSeconds)
        val claims = JwtClaimsSet.builder()
            .issuer("accrua-dev")
            .subject(request.subject)
            .issuedAt(now)
            .expiresAt(now.plus(ttl))
            .claim(properties.security.tenantClaim, request.tenantId)
            .claim("scope", request.scopes.joinToString(" "))
            .build()
        val header = JwsHeader.with(MacAlgorithm.HS256).build()
        val token = encoder.encode(JwtEncoderParameters.from(header, claims)).tokenValue
        return DevTokenResponse(accessToken = token, expiresIn = ttl.seconds)
    }
}

data class DevTokenRequest(
    @field:NotBlank val tenantId: String,
    @field:NotEmpty val scopes: List<String> = listOf("admin"),
    val subject: String = "dev-user",
    @field:Min(60) @field:Max(86_400) val ttlSeconds: Long = 3600,
)

data class DevTokenResponse(
    val accessToken: String,
    val tokenType: String = "Bearer",
    val expiresIn: Long,
)
