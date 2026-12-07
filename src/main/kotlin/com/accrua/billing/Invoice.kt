package com.accrua.billing

import com.accrua.common.InvalidStateException
import com.accrua.meter.PriceLine
import java.math.BigDecimal
import java.time.Duration
import java.time.Instant
import java.util.UUID

/**
 * Settlement of one sponsor's consumption for one billing period in one currency.
 *
 * Lifecycle:
 * ```
 * DRAFT ── issue ──▶ ISSUED ── pay ──▶ PAID
 *   │                  │  └── due date passes ──▶ OVERDUE ── pay ──▶ PAID
 *   └──── void ────────┴──────────── void ─────────┘──▶ VOID
 * ```
 * DRAFT invoices can be reviewed before they are issued; issued invoices are immutable
 * apart from their status.
 */
data class Invoice(
    val id: UUID,
    val tenantId: String,
    val number: String,
    val sponsorId: String,
    val currency: String,
    val periodStart: Instant,
    val periodEnd: Instant,
    val totalAmount: BigDecimal,
    val status: InvoiceStatus,
    val issuedAt: Instant?,
    val dueAt: Instant?,
    val paidAt: Instant?,
    val paymentReference: String?,
    val createdAt: Instant,
    val updatedAt: Instant,
    val lineItems: List<InvoiceLineItem>,
) {
    fun issue(now: Instant, paymentTerms: Duration): Invoice {
        if (status != InvoiceStatus.DRAFT) throw InvalidStateException("Only DRAFT invoices can be issued (current: $status)")
        return copy(status = InvoiceStatus.ISSUED, issuedAt = now, dueAt = now.plus(paymentTerms), updatedAt = now)
    }

    fun pay(reference: String, now: Instant): Invoice {
        if (status !in PAYABLE) throw InvalidStateException("Only ISSUED or OVERDUE invoices can be paid (current: $status)")
        return copy(status = InvoiceStatus.PAID, paidAt = now, paymentReference = reference, updatedAt = now)
    }

    fun void(now: Instant): Invoice {
        if (status !in VOIDABLE) throw InvalidStateException("Invoice in status $status cannot be voided")
        return copy(status = InvoiceStatus.VOID, updatedAt = now)
    }

    fun markOverdue(now: Instant): Invoice {
        if (status != InvoiceStatus.ISSUED || dueAt == null || !now.isAfter(dueAt)) {
            throw InvalidStateException("Invoice $number is not past due")
        }
        return copy(status = InvoiceStatus.OVERDUE, updatedAt = now)
    }

    companion object {
        private val PAYABLE = setOf(InvoiceStatus.ISSUED, InvoiceStatus.OVERDUE)
        private val VOIDABLE = setOf(InvoiceStatus.DRAFT, InvoiceStatus.ISSUED, InvoiceStatus.OVERDUE)

        fun number(periodStart: Instant, id: UUID): String {
            val period = periodStart.atZone(java.time.ZoneOffset.UTC)
            return "INV-%04d%02d-%s".format(period.year, period.monthValue, id.toString().substring(0, 8).uppercase())
        }
    }
}

enum class InvoiceStatus { DRAFT, ISSUED, PAID, OVERDUE, VOID }

data class InvoiceLineItem(
    val id: UUID,
    val meterId: UUID,
    val meterCode: String,
    val description: String,
    val quantity: BigDecimal,
    val amount: BigDecimal,
    val breakdown: List<PriceLine>,
)
