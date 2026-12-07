package com.accrua.billing

import com.accrua.common.CurrentTenant
import io.swagger.v3.oas.annotations.Operation
import io.swagger.v3.oas.annotations.tags.Tag
import jakarta.validation.Valid
import jakarta.validation.constraints.Max
import jakarta.validation.constraints.Min
import jakarta.validation.constraints.NotBlank
import jakarta.validation.constraints.Size
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.PathVariable
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.RequestBody
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RequestParam
import org.springframework.web.bind.annotation.RestController
import java.time.Instant
import java.util.UUID

@RestController
@RequestMapping("/api/v1/invoices")
@Tag(name = "Billing", description = "Invoice generation and lifecycle")
class InvoiceController(private val billing: BillingService) {

    @PostMapping("/generate")
    @Operation(summary = "Generate DRAFT invoices for a sponsor and a closed period (idempotent)")
    suspend fun generate(@CurrentTenant tenant: String, @Valid @RequestBody request: GenerateInvoicesRequest): List<Invoice> =
        billing.generate(tenant, request.sponsorId, request.periodStart, request.periodEnd)

    @GetMapping
    @Operation(summary = "List invoices (headers only; fetch one invoice for its line items)")
    suspend fun list(
        @CurrentTenant tenant: String,
        @RequestParam(name = "sponsor_id", required = false) sponsorId: String?,
        @RequestParam(required = false) status: InvoiceStatus?,
        @RequestParam(defaultValue = "50") @Min(1) @Max(500) limit: Int,
        @RequestParam(defaultValue = "0") @Min(0) offset: Int,
    ): List<Invoice> = billing.list(tenant, sponsorId, status, limit, offset)

    @GetMapping("/{id}")
    @Operation(summary = "Get an invoice with its line items and pricing breakdown")
    suspend fun get(@CurrentTenant tenant: String, @PathVariable id: UUID): Invoice = billing.get(tenant, id)

    @PostMapping("/{id}/issue")
    @Operation(summary = "Issue a DRAFT invoice; sets the due date from the payment terms")
    suspend fun issue(@CurrentTenant tenant: String, @PathVariable id: UUID): Invoice = billing.issue(tenant, id)

    @PostMapping("/{id}/pay")
    @Operation(summary = "Record payment of an ISSUED or OVERDUE invoice")
    suspend fun pay(@CurrentTenant tenant: String, @PathVariable id: UUID, @Valid @RequestBody request: PaymentRequest): Invoice =
        billing.pay(tenant, id, request.paymentReference)

    @PostMapping("/{id}/void")
    @Operation(summary = "Void an unpaid invoice")
    suspend fun void(@CurrentTenant tenant: String, @PathVariable id: UUID): Invoice = billing.void(tenant, id)
}

data class GenerateInvoicesRequest(
    @field:NotBlank
    val sponsorId: String,
    val periodStart: Instant,
    val periodEnd: Instant,
)

data class PaymentRequest(
    @field:NotBlank @field:Size(max = 255)
    val paymentReference: String,
)
