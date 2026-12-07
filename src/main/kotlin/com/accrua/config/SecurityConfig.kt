package com.accrua.config

import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.http.HttpMethod
import org.springframework.security.config.annotation.web.reactive.EnableWebFluxSecurity
import org.springframework.security.config.web.server.ServerHttpSecurity
import org.springframework.security.oauth2.jose.jws.MacAlgorithm
import org.springframework.security.oauth2.jwt.NimbusReactiveJwtDecoder
import org.springframework.security.oauth2.jwt.ReactiveJwtDecoder
import org.springframework.security.web.server.SecurityWebFilterChain
import javax.crypto.spec.SecretKeySpec

/**
 * Stateless OAuth2 resource server.
 *
 * Authorization is scope based (JWT `scope` claim):
 *  - `events:write` ingest usage events (machine-to-machine clients)
 *  - `usage:read`   read-only access to balances, ledgers, invoices and views
 *  - `admin`        everything within the tenant, including meter/allocation/rule/invoice management
 *  - `ops`          platform operators: trigger cross-tenant background jobs
 */
@Configuration
@EnableWebFluxSecurity
class SecurityConfig {

    @Bean
    fun securityWebFilterChain(http: ServerHttpSecurity): SecurityWebFilterChain = http
        .csrf { it.disable() }
        .httpBasic { it.disable() }
        .formLogin { it.disable() }
        .logout { it.disable() }
        .authorizeExchange {
            it.pathMatchers("/actuator/health/**", "/actuator/info", "/actuator/prometheus").permitAll()
            it.pathMatchers("/v3/api-docs/**", "/swagger-ui.html", "/swagger-ui/**", "/webjars/**").permitAll()
            it.pathMatchers(HttpMethod.POST, "/dev/token").permitAll()
            it.pathMatchers(HttpMethod.POST, "/api/v1/events", "/api/v1/events/batch")
                .hasAnyAuthority(SCOPE_EVENTS_WRITE, SCOPE_ADMIN)
            // Background jobs span all tenants, so they need a platform-operator scope, not a tenant admin.
            it.pathMatchers("/api/v1/operations/**").hasAuthority(SCOPE_OPS)
            it.pathMatchers(HttpMethod.GET, "/api/v1/**").hasAnyAuthority(SCOPE_USAGE_READ, SCOPE_ADMIN)
            it.pathMatchers("/api/v1/**").hasAuthority(SCOPE_ADMIN)
            it.anyExchange().denyAll()
        }
        .oauth2ResourceServer { it.jwt { } }
        .build()

    /**
     * Symmetric (HS256) token validation, used for local development and tests. In production
     * leave `accrua.security.jwt-hmac-secret` empty and configure
     * `spring.security.oauth2.resourceserver.jwt.issuer-uri` so keys are fetched from the IdP.
     */
    @Bean
    @ConditionalOnExpression("'\${accrua.security.jwt-hmac-secret:}' != ''")
    fun hmacJwtDecoder(properties: AccruaProperties): ReactiveJwtDecoder =
        NimbusReactiveJwtDecoder.withSecretKey(hmacKey(properties.security.jwtHmacSecret))
            .macAlgorithm(MacAlgorithm.HS256)
            .build()

    companion object {
        const val SCOPE_EVENTS_WRITE = "SCOPE_events:write"
        const val SCOPE_USAGE_READ = "SCOPE_usage:read"
        const val SCOPE_ADMIN = "SCOPE_admin"
        const val SCOPE_OPS = "SCOPE_ops"

        fun hmacKey(secret: String): SecretKeySpec {
            val bytes = secret.toByteArray(Charsets.UTF_8)
            require(bytes.size >= 32) { "accrua.security.jwt-hmac-secret must be at least 32 bytes for HS256" }
            return SecretKeySpec(bytes, "HmacSHA256")
        }
    }
}
