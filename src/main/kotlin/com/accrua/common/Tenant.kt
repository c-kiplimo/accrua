package com.accrua.common

import com.accrua.config.AccruaProperties
import io.swagger.v3.oas.annotations.Parameter
import org.springframework.core.MethodParameter
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken
import org.springframework.stereotype.Component
import org.springframework.web.reactive.BindingContext
import org.springframework.web.reactive.result.method.HandlerMethodArgumentResolver
import org.springframework.web.server.ServerWebExchange
import reactor.core.publisher.Mono
import java.security.Principal

/**
 * Injects the id of the tenant on whose behalf a request runs.
 *
 * The value is always taken from the verified JWT, never from a client-supplied
 * header or body field, so one tenant cannot read or write another tenant's data.
 */
@Target(AnnotationTarget.VALUE_PARAMETER)
@Retention(AnnotationRetention.RUNTIME)
@Parameter(hidden = true)
annotation class CurrentTenant

@Component
class TenantArgumentResolver(private val properties: AccruaProperties) : HandlerMethodArgumentResolver {

    override fun supportsParameter(parameter: MethodParameter): Boolean =
        parameter.hasParameterAnnotation(CurrentTenant::class.java) && parameter.parameterType == String::class.java

    override fun resolveArgument(
        parameter: MethodParameter,
        bindingContext: BindingContext,
        exchange: ServerWebExchange,
    ): Mono<Any> =
        exchange.getPrincipal<Principal>()
            .map<Any> { principal -> tenantOf(principal) }
            .switchIfEmpty(Mono.error(ForbiddenException("Authentication required")))

    fun tenantOf(principal: Principal): String {
        val token = principal as? JwtAuthenticationToken
            ?: throw ForbiddenException("A JWT bearer token is required")
        val tenant = token.token.getClaimAsString(properties.security.tenantClaim)
        if (tenant.isNullOrBlank()) {
            throw ForbiddenException("Token has no '${properties.security.tenantClaim}' claim")
        }
        return tenant
    }
}
