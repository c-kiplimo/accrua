package com.accrua.billing

import com.accrua.common.NotFoundException
import com.accrua.config.AccruaProperties
import com.accrua.meter.Meter
import com.accrua.meter.MeterRepository
import com.accrua.metering.UsageEventRepository
import com.accrua.outbox.DomainEventPublisher
import io.micrometer.core.instrument.MeterRegistry
import kotlinx.coroutines.runBlocking
import org.slf4j.LoggerFactory
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.scheduling.annotation.Scheduled
import org.springframework.stereotype.Component
import org.springframework.stereotype.Service
import org.springframework.transaction.reactive.TransactionalOperator
import org.springframework.transaction.reactive.executeAndAwait
import java.math.BigDecimal
import java.time.Clock
import java.time.Instant
import java.time.YearMonth
import java.time.ZoneOffset
import java.util.UUID

/**
 * Turns metered usage into invoices.
 *
 * For a sponsor and a closed period, usage is aggregated per meter (SUM/COUNT/MAX/AVERAGE/LATEST),
 * priced with the meter's pricing model and grouped into one invoice per currency.
 * Generation is idempotent: the (tenant, sponsor, currency, period) unique constraint means
 * re-running it, manually or after a crash, returns the existing invoice instead of billing twice.
 */
@Service
class BillingService(
    private val invoices: InvoiceRepository,
    private val usage: UsageEventRepository,
    private val meters: MeterRepository,
    private val events: DomainEventPublisher,
    private val tx: TransactionalOperator,
    private val properties: AccruaProperties,
    private val clock: Clock,
    meterRegistry: MeterRegistry,
) {
    private val log = LoggerFactory.getLogger(javaClass)
    private val generated = meterRegistry.counter("accrua.invoices.generated")

    suspend fun generate(tenantId: String, sponsorId: String, periodStart: Instant, periodEnd: Instant): List<Invoice> {
        require(periodStart.isBefore(periodEnd)) { "period_start must be before period_end" }
        require(!periodEnd.isAfter(clock.instant())) { "period_end must not be in the future: only closed periods can be invoiced" }

        val aggregates = usage.aggregateForSponsor(tenantId, sponsorId, periodStart, periodEnd)
        if (aggregates.isEmpty()) return emptyList()
        val meterById = meters.findByIds(tenantId, aggregates.keys).associateBy(Meter::id)

        val now = clock.instant()
        return aggregates.entries
            .groupBy { (meterId, _) -> meterById.getValue(meterId).currency }
            .map { (currency, entries) ->
                val lines = entries
                    .map { (meterId, aggregate) ->
                        val meter = meterById.getValue(meterId)
                        val quantity = meter.aggregation.select(aggregate)
                        val price = meter.pricing.price(quantity)
                        InvoiceLineItem(
                            id = UUID.randomUUID(),
                            meterId = meter.id,
                            meterCode = meter.code,
                            description = "${meter.name} (${meter.aggregation.name.lowercase()} of ${meter.unit})",
                            quantity = quantity,
                            amount = price.total,
                            breakdown = price.lines,
                        )
                    }
                    .sortedBy { it.meterCode }
                val id = UUID.randomUUID()
                val invoice = Invoice(
                    id = id,
                    tenantId = tenantId,
                    number = Invoice.number(periodStart, id),
                    sponsorId = sponsorId,
                    currency = currency,
                    periodStart = periodStart,
                    periodEnd = periodEnd,
                    totalAmount = lines.fold(BigDecimal.ZERO) { acc, line -> acc + line.amount },
                    status = InvoiceStatus.DRAFT,
                    issuedAt = null,
                    dueAt = null,
                    paidAt = null,
                    paymentReference = null,
                    createdAt = now,
                    updatedAt = now,
                    lineItems = lines,
                )
                tx.executeAndAwait {
                    if (invoices.insertIfAbsent(invoice)) {
                        publish(invoice, "invoice.created")
                        generated.increment()
                        invoice
                    } else {
                        invoices.findForPeriod(tenantId, sponsorId, currency, periodStart, periodEnd)
                            ?: error("Invoice conflict for $sponsorId/$currency without an existing invoice")
                    }
                }
            }
    }

    /** Bills every sponsor with usage in the previous UTC calendar month. */
    suspend fun generateForPreviousMonth(): Int {
        val month = YearMonth.now(clock.withZone(ZoneOffset.UTC)).minusMonths(1)
        val from = month.atDay(1).atStartOfDay().toInstant(ZoneOffset.UTC)
        val to = month.plusMonths(1).atDay(1).atStartOfDay().toInstant(ZoneOffset.UTC)
        var count = 0
        for ((tenantId, sponsorId) in usage.sponsorsWithUsage(from, to)) {
            try {
                count += generate(tenantId, sponsorId, from, to).size
            } catch (e: Exception) {
                log.error("Invoice generation failed for tenant={} sponsor={} period={}", tenantId, sponsorId, month, e)
            }
        }
        log.info("Generated {} invoice(s) for {}", count, month)
        return count
    }

    suspend fun get(tenantId: String, id: UUID): Invoice = invoices.findById(tenantId, id) ?: throw NotFoundException("Invoice", id)

    suspend fun list(tenantId: String, sponsorId: String?, status: InvoiceStatus?, limit: Int, offset: Int): List<Invoice> =
        invoices.find(tenantId, sponsorId, status, limit, offset)

    suspend fun issue(tenantId: String, id: UUID): Invoice =
        transition(tenantId, id, "invoice.issued") { it.issue(clock.instant(), properties.billing.paymentTerms) }

    suspend fun pay(tenantId: String, id: UUID, reference: String): Invoice =
        transition(tenantId, id, "invoice.paid") { it.pay(reference, clock.instant()) }

    suspend fun void(tenantId: String, id: UUID): Invoice =
        transition(tenantId, id, "invoice.voided") { it.void(clock.instant()) }

    /** Flags issued invoices whose due date has passed. Returns how many were updated. */
    suspend fun markOverdue(): Int {
        var total = 0
        while (true) {
            val updated = tx.executeAndAwait {
                val now = clock.instant()
                invoices.lockOverdue(now, OVERDUE_BATCH).onEach { invoice ->
                    val overdue = invoice.markOverdue(now)
                    invoices.updateStatus(overdue)
                    publish(overdue, "invoice.overdue")
                }.size
            }
            total += updated
            if (updated < OVERDUE_BATCH) break
        }
        if (total > 0) log.info("Marked {} invoice(s) overdue", total)
        return total
    }

    private suspend fun transition(tenantId: String, id: UUID, eventType: String, change: (Invoice) -> Invoice): Invoice =
        tx.executeAndAwait {
            val current = invoices.findById(tenantId, id, forUpdate = true) ?: throw NotFoundException("Invoice", id)
            val next = change(current)
            invoices.updateStatus(next)
            publish(next, eventType)
            next
        }

    private suspend fun publish(invoice: Invoice, eventType: String) {
        events.publish(
            tenantId = invoice.tenantId,
            aggregateType = "invoice",
            aggregateId = invoice.id,
            eventType = eventType,
            topic = properties.kafka.topics.invoiceEvents,
            messageKey = invoice.sponsorId,
            data = InvoiceEvent(invoice.id, invoice.number, invoice.sponsorId, invoice.currency, invoice.totalAmount, invoice.status, invoice.dueAt),
        )
    }

    companion object {
        private const val OVERDUE_BATCH = 200
    }
}

data class InvoiceEvent(
    val invoiceId: UUID,
    val number: String,
    val sponsorId: String,
    val currency: String,
    val totalAmount: BigDecimal,
    val status: InvoiceStatus,
    val dueAt: Instant?,
)

@Component
@ConditionalOnProperty("accrua.billing.invoice-generation-enabled", havingValue = "true", matchIfMissing = true)
class BillingScheduler(private val billing: BillingService) {
    private val log = LoggerFactory.getLogger(javaClass)

    @Scheduled(cron = "\${accrua.billing.invoice-generation-cron}", zone = "UTC")
    fun monthlyInvoicing() = runBlocking {
        try {
            billing.generateForPreviousMonth()
        } catch (e: Exception) {
            log.error("Scheduled invoice generation failed", e)
        }
    }

    @Scheduled(cron = "\${accrua.billing.overdue-cron}", zone = "UTC")
    fun overdueSweep() = runBlocking {
        try {
            billing.markOverdue()
        } catch (e: Exception) {
            log.error("Scheduled overdue sweep failed", e)
        }
    }
}
