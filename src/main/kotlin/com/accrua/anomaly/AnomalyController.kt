package com.accrua.anomaly

import com.accrua.common.CurrentTenant
import io.swagger.v3.oas.annotations.Operation
import io.swagger.v3.oas.annotations.tags.Tag
import jakarta.validation.constraints.Max
import jakarta.validation.constraints.Min
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RequestParam
import org.springframework.web.bind.annotation.RestController
import java.util.UUID

@RestController
@RequestMapping("/api/v1/anomalies")
@Tag(name = "Anomalies", description = "Statistically unusual consumption detected asynchronously")
class AnomalyController(private val service: AnomalyService) {

    @GetMapping
    @Operation(summary = "List detected anomalies, newest first")
    suspend fun list(
        @CurrentTenant tenant: String,
        @RequestParam(name = "allocation_id", required = false) allocationId: UUID?,
        @RequestParam(defaultValue = "50") @Min(1) @Max(500) limit: Int,
    ): List<Anomaly> = service.list(tenant, allocationId, limit)
}
