package com.accrua.metering

import com.accrua.allocation.AllocationService
import com.accrua.common.CurrentTenant
import io.swagger.v3.oas.annotations.Operation
import io.swagger.v3.oas.annotations.tags.Tag
import jakarta.validation.Valid
import jakarta.validation.constraints.DecimalMin
import jakarta.validation.constraints.Digits
import jakarta.validation.constraints.Max
import jakarta.validation.constraints.Min
import jakarta.validation.constraints.NotBlank
import jakarta.validation.constraints.NotEmpty
import jakarta.validation.constraints.Size
import org.springframework.format.annotation.DateTimeFormat
import org.springframework.http.HttpStatus
import org.springframework.http.ResponseEntity
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.PathVariable
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.RequestBody
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RequestParam
import org.springframework.web.bind.annotation.RestController
import java.math.BigDecimal
import java.time.Clock
import java.time.Duration
import java.time.Instant
import java.util.UUID

@RestController
@RequestMapping("/api/v1")
@Tag(name = "Metering", description = "Usage event ingestion and usage queries")
class MeteringController(
    private val ingestion: IngestionService,
    private val events: UsageEventRepository,
    private val allocations: AllocationService,
    private val clock: Clock,
) {

    @PostMapping("/events")
    @Operation(
        summary = "Ingest one usage event",
        description = "201 = accepted and debited, 200 = duplicate of an earlier event (nothing debited), " +
            "422 = rejected (see `reason`). Send an `idempotency_key` so retries are safe.",
    )
    suspend fun ingest(@CurrentTenant tenant: String, @Valid @RequestBody request: UsageEventRequest): ResponseEntity<EventReceipt> {
        val receipt = ingestion.ingest(tenant, request.toCommand())
        val status = when (receipt.status) {
            EventStatus.ACCEPTED -> HttpStatus.CREATED
            EventStatus.DUPLICATE -> HttpStatus.OK
            EventStatus.REJECTED -> HttpStatus.UNPROCESSABLE_ENTITY
        }
        return ResponseEntity.status(status).body(receipt)
    }

    @PostMapping("/events/batch")
    @Operation(summary = "Ingest up to 1000 events; each event is accepted or rejected independently")
    suspend fun ingestBatch(@CurrentTenant tenant: String, @Valid @RequestBody request: UsageEventBatchRequest): BatchReceipt =
        ingestion.ingestBatch(tenant, request.events.map { it.toCommand() })

    @GetMapping("/allocations/{id}/usage")
    @Operation(summary = "Usage events of an allocation, newest first (default: last 30 days)")
    suspend fun usage(
        @CurrentTenant tenant: String,
        @PathVariable id: UUID,
        @RequestParam(required = false) @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) from: Instant?,
        @RequestParam(required = false) @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) to: Instant?,
        @RequestParam(defaultValue = "100") @Min(1) @Max(1000) limit: Int,
    ): List<UsageEvent> {
        allocations.get(tenant, id)
        val (start, end) = window(from, to)
        return events.findByAllocation(tenant, id, start, end, limit)
    }

    @GetMapping("/allocations/{id}/usage/summary")
    @Operation(summary = "Event count, total, average and peak usage of an allocation over a period")
    suspend fun summary(
        @CurrentTenant tenant: String,
        @PathVariable id: UUID,
        @RequestParam(required = false) @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) from: Instant?,
        @RequestParam(required = false) @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) to: Instant?,
    ): UsageSummary {
        allocations.get(tenant, id)
        val (start, end) = window(from, to)
        return events.summarize(tenant, id, start, end)
    }

    private fun window(from: Instant?, to: Instant?): Pair<Instant, Instant> {
        val end = to ?: clock.instant().plusSeconds(1)
        val start = from ?: end.minus(Duration.ofDays(30))
        require(start.isBefore(end)) { "'from' must be before 'to'" }
        return start to end
    }
}

data class UsageEventRequest(
    val allocationId: UUID,
    val meterId: UUID,
    @field:NotBlank @field:Size(max = 255)
    val endUserId: String,
    @field:NotBlank @field:Size(max = 100)
    val eventType: String,
    @field:DecimalMin(value = "0", inclusive = false) @field:Digits(integer = 16, fraction = 4)
    val amount: BigDecimal,
    val occurredAt: Instant? = null,
    @field:Size(max = 255)
    val idempotencyKey: String? = null,
    val metadata: Map<String, Any> = emptyMap(),
) {
    fun toCommand() = IngestCommand(allocationId, meterId, endUserId, eventType, amount, occurredAt, idempotencyKey, metadata)
}

data class UsageEventBatchRequest(
    @field:NotEmpty @field:Size(max = 1000) @field:Valid
    val events: List<UsageEventRequest>,
)
