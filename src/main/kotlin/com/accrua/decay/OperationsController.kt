package com.accrua.decay

import com.accrua.billing.BillingService
import io.swagger.v3.oas.annotations.Operation
import io.swagger.v3.oas.annotations.tags.Tag
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RestController

/**
 * Manual triggers for the background jobs (admin scope). Useful for backfills, incident
 * response and demos; the jobs also run on their own schedules.
 */
@RestController
@RequestMapping("/api/v1/operations")
@Tag(name = "Operations", description = "Run background jobs on demand")
class OperationsController(
    private val decay: DecayService,
    private val billing: BillingService,
) {
    @PostMapping("/decay-runs")
    @Operation(summary = "Apply decay and expiry to all due allocations now")
    suspend fun runDecay(): DecayRunResult = decay.run()

    @PostMapping("/overdue-runs")
    @Operation(summary = "Mark issued invoices past their due date as OVERDUE now")
    suspend fun runOverdue(): Map<String, Int> = mapOf("invoices_marked_overdue" to billing.markOverdue())
}
