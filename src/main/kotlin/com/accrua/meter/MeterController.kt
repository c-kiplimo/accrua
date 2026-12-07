package com.accrua.meter

import com.accrua.common.CurrentTenant
import io.swagger.v3.oas.annotations.Operation
import io.swagger.v3.oas.annotations.tags.Tag
import jakarta.validation.Valid
import jakarta.validation.constraints.DecimalMin
import jakarta.validation.constraints.NotBlank
import jakarta.validation.constraints.Pattern
import jakarta.validation.constraints.Size
import org.springframework.http.HttpStatus
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.PathVariable
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.PutMapping
import org.springframework.web.bind.annotation.RequestBody
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RequestParam
import org.springframework.web.bind.annotation.ResponseStatus
import org.springframework.web.bind.annotation.RestController
import java.math.BigDecimal
import java.util.UUID

@RestController
@RequestMapping("/api/v1/meters")
@Tag(name = "Meters", description = "What is measured and how it is priced")
class MeterController(private val service: MeterService) {

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    @Operation(summary = "Create a meter")
    suspend fun create(@CurrentTenant tenant: String, @Valid @RequestBody request: CreateMeterRequest): Meter =
        service.create(tenant, request)

    @GetMapping
    @Operation(summary = "List meters")
    suspend fun list(
        @CurrentTenant tenant: String,
        @RequestParam(name = "active_only", defaultValue = "false") activeOnly: Boolean,
    ): List<Meter> = service.list(tenant, activeOnly)

    @GetMapping("/{id}")
    @Operation(summary = "Get a meter")
    suspend fun get(@CurrentTenant tenant: String, @PathVariable id: UUID): Meter = service.get(tenant, id)

    @PutMapping("/{id}/pricing")
    @Operation(summary = "Replace a meter's pricing model (applies to invoices generated afterwards)")
    suspend fun updatePricing(
        @CurrentTenant tenant: String,
        @PathVariable id: UUID,
        @Valid @RequestBody request: UpdatePricingRequest,
    ): Meter = service.updatePricing(tenant, id, request.pricing)

    @PostMapping("/{id}/deactivate")
    @Operation(summary = "Deactivate a meter; new usage against it is rejected")
    suspend fun deactivate(@CurrentTenant tenant: String, @PathVariable id: UUID): Meter = service.deactivate(tenant, id)

    @PostMapping("/{id}/quote")
    @Operation(summary = "Price a hypothetical quantity with the meter's pricing model")
    suspend fun quote(
        @CurrentTenant tenant: String,
        @PathVariable id: UUID,
        @Valid @RequestBody request: QuoteRequest,
    ): Quote = service.quote(tenant, id, request.quantity)
}

data class CreateMeterRequest(
    @field:Pattern(regexp = "^[a-z0-9][a-z0-9_.-]{0,99}$", message = "must be lowercase alphanumeric with _ . - (max 100)")
    val code: String,
    @field:NotBlank @field:Size(max = 255)
    val name: String,
    @field:Size(max = 2000)
    val description: String? = null,
    @field:NotBlank @field:Size(max = 50)
    val unit: String,
    val aggregation: Aggregation = Aggregation.SUM,
    val pricing: PricingModel,
    @field:Pattern(regexp = "^[A-Za-z]{3}$", message = "must be an ISO-4217 currency code")
    val currency: String = "USD",
)

data class UpdatePricingRequest(val pricing: PricingModel)

data class QuoteRequest(
    @field:DecimalMin("0")
    val quantity: BigDecimal,
)
