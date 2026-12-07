package com.accrua.views

import com.accrua.billing.InvoiceRepository
import com.accrua.billing.InvoiceStatus
import com.accrua.common.CurrentTenant
import com.accrua.common.decimal
import com.accrua.common.long
import com.accrua.common.string
import com.accrua.common.toDb
import com.accrua.common.uuid
import com.accrua.metering.UsageEventRepository
import io.r2dbc.spi.Readable
import io.swagger.v3.oas.annotations.Operation
import io.swagger.v3.oas.annotations.tags.Tag
import kotlinx.coroutines.flow.toList
import org.springframework.r2dbc.core.DatabaseClient
import org.springframework.r2dbc.core.flow
import org.springframework.stereotype.Repository
import org.springframework.stereotype.Service
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.PathVariable
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RestController
import java.math.BigDecimal
import java.math.RoundingMode
import java.time.Clock
import java.time.Duration
import java.time.Instant
import java.time.ZoneOffset
import java.time.temporal.ChronoUnit
import java.util.UUID

/** Allocation balances rolled up per meter. Breakage = units that decayed or expired unused. */
data class MeterPosition(
    val meterId: UUID,
    val meterCode: String,
    val unit: String,
    val allocations: Long,
    val activeAllocations: Long,
    val granted: BigDecimal,
    val consumed: BigDecimal,
    val breakage: BigDecimal,
    val outstanding: BigDecimal,
) {
    val utilization: BigDecimal get() = ratio(consumed, granted)
    val breakageRate: BigDecimal get() = ratio(breakage, granted)
}

data class ProviderView(val providerId: String, val meters: List<MeterPosition>, val generatedAt: Instant)

data class Consumer(val endUserId: String, val consumed: BigDecimal, val events: Long, val share: BigDecimal)

data class Forecast(
    val meterId: UUID,
    val meterCode: String,
    val outstanding: BigDecimal,
    val averageDailyBurn: BigDecimal,
    val projectedDepletionAt: Instant?,
)

data class SpendSummary(val currency: String, val billed: BigDecimal, val paid: BigDecimal, val outstanding: BigDecimal)

data class SponsorView(
    val sponsorId: String,
    val meters: List<MeterPosition>,
    val topConsumers: List<Consumer>,
    val forecasts: List<Forecast>,
    val spend: List<SpendSummary>,
    val generatedAt: Instant,
)

data class EndUserAllocationUsage(val allocationId: UUID, val meterCode: String, val today: BigDecimal, val thisMonth: BigDecimal)

data class EndUserView(
    val endUserId: String,
    val usedToday: BigDecimal,
    val usedThisMonth: BigDecimal,
    val byAllocation: List<EndUserAllocationUsage>,
    val recentEvents: List<com.accrua.metering.UsageEvent>,
    val generatedAt: Instant,
)

private fun ratio(part: BigDecimal, whole: BigDecimal): BigDecimal =
    if (whole.signum() == 0) BigDecimal.ZERO else part.divide(whole, 4, RoundingMode.HALF_UP)

@Repository
class ViewRepository(private val db: DatabaseClient) {

    suspend fun positions(tenantId: String, column: String, party: String): List<MeterPosition> {
        require(column == "provider_id" || column == "sponsor_id")
        return db.sql(
            """
            SELECT a.meter_id, m.code, m.unit,
                   COUNT(*) AS allocations,
                   COUNT(*) FILTER (WHERE a.status = 'ACTIVE') AS active_allocations,
                   SUM(a.total_amount) AS granted,
                   SUM(a.used_amount) AS consumed,
                   SUM(a.forfeited_amount) AS breakage,
                   SUM(CASE WHEN a.status = 'ACTIVE' THEN a.total_amount - a.used_amount - a.forfeited_amount ELSE 0 END) AS outstanding
            FROM allocations a JOIN meters m ON m.id = a.meter_id
            WHERE a.tenant_id = :tenantId AND a.$column = :party
            GROUP BY a.meter_id, m.code, m.unit
            ORDER BY m.code
            """,
        )
            .bind("tenantId", tenantId)
            .bind("party", party)
            .map { row, _ -> position(row) }
            .flow().toList()
    }

    suspend fun topConsumers(tenantId: String, sponsorId: String, since: Instant, limit: Int): List<Pair<String, Pair<BigDecimal, Long>>> =
        db.sql(
            """
            SELECT e.end_user_id, SUM(e.amount) AS consumed, COUNT(*) AS events
            FROM usage_events e JOIN allocations a ON a.id = e.allocation_id
            WHERE e.tenant_id = :tenantId AND a.sponsor_id = :sponsorId AND e.occurred_at >= :since
            GROUP BY e.end_user_id ORDER BY consumed DESC LIMIT :limit
            """,
        )
            .bind("tenantId", tenantId)
            .bind("sponsorId", sponsorId)
            .bind("since", since.toDb())
            .bind("limit", limit)
            .map { row, _ -> row.string("end_user_id") to (row.decimal("consumed") to row.long("events")) }
            .flow().toList()

    suspend fun sponsorUsageByMeter(tenantId: String, sponsorId: String, since: Instant): Map<UUID, BigDecimal> =
        db.sql(
            """
            SELECT e.meter_id, SUM(e.amount) AS consumed
            FROM usage_events e JOIN allocations a ON a.id = e.allocation_id
            WHERE e.tenant_id = :tenantId AND a.sponsor_id = :sponsorId AND e.occurred_at >= :since
            GROUP BY e.meter_id
            """,
        )
            .bind("tenantId", tenantId)
            .bind("sponsorId", sponsorId)
            .bind("since", since.toDb())
            .map { row, _ -> row.uuid("meter_id") to row.decimal("consumed") }
            .flow().toList().toMap()

    suspend fun endUserByAllocation(tenantId: String, endUserId: String, dayStart: Instant, monthStart: Instant): List<EndUserAllocationUsage> =
        db.sql(
            """
            SELECT e.allocation_id, m.code,
                   COALESCE(SUM(e.amount) FILTER (WHERE e.occurred_at >= :dayStart), 0) AS today,
                   SUM(e.amount) AS month
            FROM usage_events e JOIN meters m ON m.id = e.meter_id
            WHERE e.tenant_id = :tenantId AND e.end_user_id = :endUserId AND e.occurred_at >= :monthStart
            GROUP BY e.allocation_id, m.code
            ORDER BY month DESC
            """,
        )
            .bind("tenantId", tenantId)
            .bind("endUserId", endUserId)
            .bind("dayStart", dayStart.toDb())
            .bind("monthStart", monthStart.toDb())
            .map { row, _ -> EndUserAllocationUsage(row.uuid("allocation_id"), row.string("code"), row.decimal("today"), row.decimal("month")) }
            .flow().toList()

    private fun position(row: Readable) = MeterPosition(
        meterId = row.uuid("meter_id"),
        meterCode = row.string("code"),
        unit = row.string("unit"),
        allocations = row.long("allocations"),
        activeAllocations = row.long("active_allocations"),
        granted = row.decimal("granted"),
        consumed = row.decimal("consumed"),
        breakage = row.decimal("breakage"),
        outstanding = row.decimal("outstanding"),
    )
}

/**
 * Role-specific read models over the same ledger data:
 *  - provider: what was granted, consumed and lost to breakage
 *  - sponsor:  remaining balances, who consumes them, when they will run out, what was billed
 *  - end user: personal consumption today / this month
 */
@Service
class ViewService(
    private val views: ViewRepository,
    private val usage: UsageEventRepository,
    private val invoices: InvoiceRepository,
    private val clock: Clock,
) {
    suspend fun provider(tenantId: String, providerId: String) =
        ProviderView(providerId, views.positions(tenantId, "provider_id", providerId), clock.instant())

    suspend fun sponsor(tenantId: String, sponsorId: String): SponsorView {
        val now = clock.instant()
        val positions = views.positions(tenantId, "sponsor_id", sponsorId)

        val consumers = views.topConsumers(tenantId, sponsorId, now.minus(Duration.ofDays(30)), TOP_CONSUMERS)
        val consumedTotal = consumers.fold(BigDecimal.ZERO) { acc, (_, stats) -> acc + stats.first }
        val topConsumers = consumers.map { (user, stats) -> Consumer(user, stats.first, stats.second, ratio(stats.first, consumedTotal)) }

        val burnWindowDays = BURN_WINDOW.toDays()
        val recent = views.sponsorUsageByMeter(tenantId, sponsorId, now.minus(BURN_WINDOW))
        val forecasts = positions.map { position ->
            val burn = (recent[position.meterId] ?: BigDecimal.ZERO).divide(BigDecimal.valueOf(burnWindowDays), 4, RoundingMode.HALF_UP)
            val depletion = if (burn.signum() > 0 && position.outstanding.signum() > 0) {
                val days = position.outstanding.divide(burn, 6, RoundingMode.HALF_UP).toDouble()
                now.plusSeconds((days * SECONDS_PER_DAY).toLong())
            } else {
                null
            }
            Forecast(position.meterId, position.meterCode, position.outstanding, burn, depletion)
        }

        val spend = invoices.totalsForSponsor(tenantId, sponsorId)
            .filter { it.status != InvoiceStatus.VOID && it.status != InvoiceStatus.DRAFT }
            .groupBy { it.currency }
            .map { (currency, totals) ->
                fun sum(vararg statuses: InvoiceStatus) =
                    totals.filter { it.status in statuses }.fold(BigDecimal.ZERO) { acc, t -> acc + t.total }
                SpendSummary(
                    currency = currency,
                    billed = sum(InvoiceStatus.ISSUED, InvoiceStatus.OVERDUE, InvoiceStatus.PAID),
                    paid = sum(InvoiceStatus.PAID),
                    outstanding = sum(InvoiceStatus.ISSUED, InvoiceStatus.OVERDUE),
                )
            }
        return SponsorView(sponsorId, positions, topConsumers, forecasts, spend, now)
    }

    suspend fun endUser(tenantId: String, endUserId: String): EndUserView {
        val now = clock.instant()
        val dayStart = now.truncatedTo(ChronoUnit.DAYS)
        val monthStart = now.atZone(ZoneOffset.UTC).withDayOfMonth(1).truncatedTo(ChronoUnit.DAYS).toInstant()
        val byAllocation = views.endUserByAllocation(tenantId, endUserId, dayStart, monthStart)
        return EndUserView(
            endUserId = endUserId,
            usedToday = byAllocation.fold(BigDecimal.ZERO) { acc, u -> acc + u.today },
            usedThisMonth = byAllocation.fold(BigDecimal.ZERO) { acc, u -> acc + u.thisMonth },
            byAllocation = byAllocation,
            recentEvents = usage.findByEndUser(tenantId, endUserId, RECENT_EVENTS),
            generatedAt = now,
        )
    }

    companion object {
        private const val TOP_CONSUMERS = 10
        private const val RECENT_EVENTS = 20
        private const val SECONDS_PER_DAY = 86_400.0
        private val BURN_WINDOW: Duration = Duration.ofDays(7)
    }
}

@RestController
@RequestMapping("/api/v1/views")
@Tag(name = "Views", description = "Provider, sponsor and end-user perspectives on the same ledger")
class ViewController(private val service: ViewService) {

    @GetMapping("/providers/{providerId}")
    @Operation(summary = "Provider view: granted, consumed, outstanding and breakage per meter")
    suspend fun provider(@CurrentTenant tenant: String, @PathVariable providerId: String): ProviderView =
        service.provider(tenant, providerId)

    @GetMapping("/sponsors/{sponsorId}")
    @Operation(summary = "Sponsor view: balances, top consumers, depletion forecast and spend")
    suspend fun sponsor(@CurrentTenant tenant: String, @PathVariable sponsorId: String): SponsorView =
        service.sponsor(tenant, sponsorId)

    @GetMapping("/end-users/{endUserId}")
    @Operation(summary = "End-user view: consumption today and this month")
    suspend fun endUser(@CurrentTenant tenant: String, @PathVariable endUserId: String): EndUserView =
        service.endUser(tenant, endUserId)
}
