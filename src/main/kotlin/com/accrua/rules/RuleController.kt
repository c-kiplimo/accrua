package com.accrua.rules

import com.accrua.allocation.AllocationRepository
import com.accrua.common.CurrentTenant
import com.accrua.common.NotFoundException
import com.accrua.meter.MeterRepository
import io.swagger.v3.oas.annotations.Operation
import io.swagger.v3.oas.annotations.tags.Tag
import jakarta.validation.Valid
import jakarta.validation.constraints.DecimalMin
import jakarta.validation.constraints.Max
import jakarta.validation.constraints.Min
import jakarta.validation.constraints.NotBlank
import jakarta.validation.constraints.Size
import org.springframework.http.HttpStatus
import org.springframework.stereotype.Service
import org.springframework.web.bind.annotation.DeleteMapping
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.PathVariable
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.RequestBody
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RequestParam
import org.springframework.web.bind.annotation.ResponseStatus
import org.springframework.web.bind.annotation.RestController
import java.math.BigDecimal
import java.time.Clock
import java.util.UUID

@Service
class RuleService(
    private val rules: RuleRepository,
    private val allocations: AllocationRepository,
    private val meters: MeterRepository,
    private val clock: Clock,
) {
    suspend fun create(tenantId: String, request: CreateRuleRequest): UsageRule {
        request.scopeAllocationId?.let { allocations.findById(tenantId, it) ?: throw NotFoundException("Allocation", it) }
        request.scopeMeterId?.let { meters.findById(tenantId, it) ?: throw NotFoundException("Meter", it) }
        val rule = UsageRule(
            id = UUID.randomUUID(),
            tenantId = tenantId,
            name = request.name,
            type = request.type,
            threshold = request.threshold,
            action = request.action,
            priority = request.priority,
            scopeAllocationId = request.scopeAllocationId,
            scopeMeterId = request.scopeMeterId,
            active = true,
            createdAt = clock.instant(),
        )
        rules.insert(rule)
        return rule
    }

    suspend fun list(tenantId: String, activeOnly: Boolean): List<UsageRule> = rules.findAll(tenantId, activeOnly)

    suspend fun get(tenantId: String, id: UUID): UsageRule = rules.findById(tenantId, id) ?: throw NotFoundException("Rule", id)

    suspend fun deactivate(tenantId: String, id: UUID) {
        if (!rules.deactivate(tenantId, id)) throw NotFoundException("Rule", id)
    }
}

@RestController
@RequestMapping("/api/v1/rules")
@Tag(name = "Rules", description = "Dynamic consumption policies evaluated on every event")
class RuleController(private val service: RuleService) {

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    @Operation(summary = "Create a usage rule")
    suspend fun create(@CurrentTenant tenant: String, @Valid @RequestBody request: CreateRuleRequest): UsageRule =
        service.create(tenant, request)

    @GetMapping
    @Operation(summary = "List usage rules in evaluation order")
    suspend fun list(
        @CurrentTenant tenant: String,
        @RequestParam(name = "active_only", defaultValue = "true") activeOnly: Boolean,
    ): List<UsageRule> = service.list(tenant, activeOnly)

    @GetMapping("/{id}")
    @Operation(summary = "Get a usage rule")
    suspend fun get(@CurrentTenant tenant: String, @PathVariable id: UUID): UsageRule = service.get(tenant, id)

    @DeleteMapping("/{id}")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    @Operation(summary = "Deactivate a usage rule (kept for audit)")
    suspend fun deactivate(@CurrentTenant tenant: String, @PathVariable id: UUID) = service.deactivate(tenant, id)
}

data class CreateRuleRequest(
    @field:NotBlank @field:Size(max = 255)
    val name: String,
    val type: RuleType,
    @field:DecimalMin(value = "0", inclusive = false)
    val threshold: BigDecimal,
    val action: RuleAction = RuleAction.REJECT,
    @field:Min(0) @field:Max(10_000)
    val priority: Int = 100,
    val scopeAllocationId: UUID? = null,
    val scopeMeterId: UUID? = null,
)
