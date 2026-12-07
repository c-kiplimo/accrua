package com.accrua.config

import com.accrua.common.TenantArgumentResolver
import io.swagger.v3.oas.models.Components
import io.swagger.v3.oas.models.OpenAPI
import io.swagger.v3.oas.models.info.Info
import io.swagger.v3.oas.models.info.License
import io.swagger.v3.oas.models.security.SecurityRequirement
import io.swagger.v3.oas.models.security.SecurityScheme
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.core.Ordered
import org.springframework.core.annotation.Order
import org.springframework.transaction.ReactiveTransactionManager
import org.springframework.transaction.reactive.TransactionalOperator
import org.springframework.web.reactive.config.WebFluxConfigurer
import org.springframework.web.reactive.result.method.annotation.ArgumentResolverConfigurer
import org.springframework.web.server.ServerWebExchange
import org.springframework.web.server.WebFilter
import org.springframework.web.server.WebFilterChain
import java.time.Clock
import java.util.UUID

@Configuration
class WebConfig(private val tenantArgumentResolver: TenantArgumentResolver) : WebFluxConfigurer {

    override fun configureArgumentResolvers(configurer: ArgumentResolverConfigurer) {
        configurer.addCustomResolver(tenantArgumentResolver)
    }

    /** Single source of time so that time-dependent logic is deterministic in tests. */
    @Bean
    fun clock(): Clock = Clock.systemUTC()

    @Bean
    fun transactionalOperator(transactionManager: ReactiveTransactionManager): TransactionalOperator =
        TransactionalOperator.create(transactionManager)

    /** Propagates (or creates) an X-Request-Id so a request can be traced across logs and services. */
    @Bean
    @Order(Ordered.HIGHEST_PRECEDENCE)
    fun requestIdFilter(): WebFilter = WebFilter { exchange: ServerWebExchange, chain: WebFilterChain ->
        val requestId = exchange.request.headers.getFirst(REQUEST_ID_HEADER)
            ?.takeIf { it.isNotBlank() && it.length <= 128 }
            ?: UUID.randomUUID().toString()
        exchange.response.headers.set(REQUEST_ID_HEADER, requestId)
        chain.filter(exchange).contextWrite { it.put(REQUEST_ID_HEADER, requestId) }
    }

    @Bean
    fun openApi(): OpenAPI = OpenAPI()
        .info(
            Info()
                .title("Accrua API")
                .version("v1")
                .description(
                    "Event-driven usage metering, entitlement and billing engine. " +
                        "Authenticate with a JWT bearer token carrying a `tenant_id` claim and scopes " +
                        "(`events:write`, `usage:read`, `admin`).",
                )
                .license(License().name("Apache 2.0").url("https://www.apache.org/licenses/LICENSE-2.0")),
        )
        .components(
            Components().addSecuritySchemes(
                BEARER,
                SecurityScheme().type(SecurityScheme.Type.HTTP).scheme("bearer").bearerFormat("JWT"),
            ),
        )
        .addSecurityItem(SecurityRequirement().addList(BEARER))

    companion object {
        const val REQUEST_ID_HEADER = "X-Request-Id"
        private const val BEARER = "bearer-jwt"
    }
}
