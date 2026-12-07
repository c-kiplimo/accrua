package com.accrua.allocation

import com.accrua.common.CurrentTenant
import com.accrua.ledger.LedgerEntry
import io.swagger.v3.oas.annotations.Operation
import io.swagger.v3.oas.annotations.tags.Tag
import jakarta.validation.Valid
import jakarta.validation.constraints.DecimalMin
import jakarta.validation.constraints.Digits
import jakarta.validation.constraints.Max
import jakarta.validation.constraints.Min
import jakarta.validation.constraints.NotBlank
import jakarta.validation.constraints.Size
import org.springframework.format.annotation.DateTimeFormat
import org.springframework.http.HttpStatus
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.PathVariable
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.RequestBody
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RequestParam
import org.springframework.web.bind.annotation.ResponseStatus
import org.springframework.web.bind.annotation.RestController
import java.math.BigDecimal
import java.time.Instant
import java.util.UUID

@RestController
@RequestMapping("/api/v1/allocations")
@Tag(name = "Allocations", description = "Balances granted by providers to sponsors, and their ledgers")
class AllocationController(private val service: AllocationService) {

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    @Operation(summary = "Grant an allocation (records an ALLOCATION ledger credit)")
    suspend fun create(@CurrentTenant tenant: String, @Valid @RequestBody request: CreateAllocationRequest): AllocationResponse =
        AllocationResponse.of(service.create(tenant, request))

    @GetMapping
    @Operation(summary = "List allocations")
    suspend fun list(
        @CurrentTenant tenant: String,
        @RequestParam(name = "sponsor_id", required = false) sponsorId: String?,
        @RequestParam(name = "provider_id", required = false) providerId: String?,
        @RequestParam(required = false) status: AllocationStatus?,
        @RequestParam(defaultValue = "50") @Min(1) @Max(500) limit: Int,
        @RequestParam(defaultValue = "0") @Min(0) offset: Int,
    ): List<AllocationResponse> =
        service.list(tenant, AllocationFilter(sponsorId, providerId, status, limit, offset)).map(AllocationResponse::of)

    @GetMapping("/{id}")
    @Operation(summary = "Get an allocation and its current balance")
    suspend fun get(@CurrentTenant tenant: String, @PathVariable id: UUID): AllocationResponse =
        AllocationResponse.of(service.get(tenant, id))

    @PostMapping("/{id}/suspend")
    @Operation(summary = "Suspend an allocation; usage is rejected until reactivated")
    suspend fun suspend(@CurrentTenant tenant: String, @PathVariable id: UUID): AllocationResponse =
        AllocationResponse.of(service.suspend(tenant, id))

    @PostMapping("/{id}/reactivate")
    @Operation(summary = "Reactivate a suspended allocation")
    suspend fun reactivate(@CurrentTenant tenant: String, @PathVariable id: UUID): AllocationResponse =
        AllocationResponse.of(service.reactivate(tenant, id))

    @PostMapping("/{id}/cancel")
    @Operation(summary = "Cancel an allocation, forfeiting its remaining balance")
    suspend fun cancel(@CurrentTenant tenant: String, @PathVariable id: UUID): AllocationResponse =
        AllocationResponse.of(service.cancel(tenant, id))

    @PostMapping("/{id}/adjustments")
    @Operation(summary = "Top up (positive) or claw back (negative) units")
    suspend fun adjust(
        @CurrentTenant tenant: String,
        @PathVariable id: UUID,
        @Valid @RequestBody request: AdjustmentRequest,
    ): AllocationResponse = AllocationResponse.of(service.adjust(tenant, id, request))

    @GetMapping("/{id}/ledger")
    @Operation(summary = "Ledger entries in posting order (keyset pagination via after_seq)")
    suspend fun ledger(
        @CurrentTenant tenant: String,
        @PathVariable id: UUID,
        @RequestParam(name = "after_seq", defaultValue = "0") afterSeq: Long,
        @RequestParam(defaultValue = "100") @Min(1) @Max(1000) limit: Int,
    ): List<LedgerEntry> = service.ledger(tenant, id, afterSeq, limit)

    @GetMapping("/{id}/statement")
    @Operation(summary = "Opening/closing balance and movements per entry type over a period")
    suspend fun statement(
        @CurrentTenant tenant: String,
        @PathVariable id: UUID,
        @RequestParam @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) from: Instant,
        @RequestParam @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) to: Instant,
    ): LedgerStatement = service.statement(tenant, id, from, to)

    @GetMapping("/{id}/reconciliation")
    @Operation(summary = "Check that the ledger replays to the stored balance")
    suspend fun reconcile(@CurrentTenant tenant: String, @PathVariable id: UUID): Reconciliation =
        service.reconcile(tenant, id)
}

data class CreateAllocationRequest(
    @field:NotBlank @field:Size(max = 255)
    val sponsorId: String,
    @field:NotBlank @field:Size(max = 255)
    val providerId: String,
    val meterId: UUID,
    @field:DecimalMin(value = "0", inclusive = false) @field:Digits(integer = 16, fraction = 4)
    val totalAmount: BigDecimal,
    val expiresAt: Instant? = null,
    val decay: DecayPolicy? = null,
    val metadata: Map<String, Any> = emptyMap(),
)

data class AdjustmentRequest(
    @field:Digits(integer = 16, fraction = 4)
    val amount: BigDecimal,
    @field:NotBlank @field:Size(max = 500)
    val reason: String,
)

data class AllocationResponse(
    val id: UUID,
    val sponsorId: String,
    val providerId: String,
    val meterId: UUID,
    val status: AllocationStatus,
    val totalAmount: BigDecimal,
    val usedAmount: BigDecimal,
    val forfeitedAmount: BigDecimal,
    val remainingAmount: BigDecimal,
    val utilization: BigDecimal,
    val decay: DecayPolicy,
    val lastDecayedAt: Instant,
    val expiresAt: Instant?,
    val metadata: Map<String, Any>,
    val createdAt: Instant,
    val updatedAt: Instant,
    val version: Long,
) {
    companion object {
        fun of(a: Allocation) = AllocationResponse(
            id = a.id,
            sponsorId = a.sponsorId,
            providerId = a.providerId,
            meterId = a.meterId,
            status = a.status,
            totalAmount = a.totalAmount,
            usedAmount = a.usedAmount,
            forfeitedAmount = a.forfeitedAmount,
            remainingAmount = a.remainingAmount,
            utilization = a.utilization,
            decay = a.decayPolicy,
            lastDecayedAt = a.lastDecayedAt,
            expiresAt = a.expiresAt,
            metadata = a.metadata,
            createdAt = a.createdAt,
            updatedAt = a.updatedAt,
            version = a.version,
        )
    }
}
