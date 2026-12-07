package com.accrua.billing

import com.accrua.common.InvalidStateException
import io.kotest.matchers.shouldBe
import io.kotest.matchers.string.shouldMatch
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import java.math.BigDecimal
import java.time.Duration
import java.time.Instant
import java.util.UUID

class InvoiceTest {

    private val now = Instant.parse("2026-05-01T00:30:00Z")
    private val terms = Duration.ofDays(30)

    private val draft = Invoice(
        id = UUID.randomUUID(),
        tenantId = "t1",
        number = "INV-202604-ABCDEF12",
        sponsorId = "acme",
        currency = "USD",
        periodStart = Instant.parse("2026-04-01T00:00:00Z"),
        periodEnd = Instant.parse("2026-05-01T00:00:00Z"),
        totalAmount = BigDecimal("120.00"),
        status = InvoiceStatus.DRAFT,
        issuedAt = null,
        dueAt = null,
        paidAt = null,
        paymentReference = null,
        createdAt = now,
        updatedAt = now,
        lineItems = emptyList(),
    )

    @Test
    fun `issue sets the due date from the payment terms`() {
        val issued = draft.issue(now, terms)
        issued.status shouldBe InvoiceStatus.ISSUED
        issued.issuedAt shouldBe now
        issued.dueAt shouldBe now.plus(terms)
    }

    @Test
    fun `happy path DRAFT to ISSUED to PAID`() {
        val paid = draft.issue(now, terms).pay("pi_123", now.plusSeconds(60))
        paid.status shouldBe InvoiceStatus.PAID
        paid.paymentReference shouldBe "pi_123"
    }

    @Test
    fun `overdue invoices can still be paid`() {
        val overdue = draft.issue(now, terms).markOverdue(now.plus(Duration.ofDays(31)))
        overdue.status shouldBe InvoiceStatus.OVERDUE
        overdue.pay("late", now.plus(Duration.ofDays(32))).status shouldBe InvoiceStatus.PAID
    }

    @Test
    fun `illegal transitions are refused`() {
        assertThrows<InvalidStateException> { draft.pay("x", now) }
        assertThrows<InvalidStateException> { draft.markOverdue(now) }
        assertThrows<InvalidStateException> { draft.issue(now, terms).issue(now, terms) }
        assertThrows<InvalidStateException> { draft.issue(now, terms).markOverdue(now.plus(Duration.ofDays(1))) }
        assertThrows<InvalidStateException> { draft.issue(now, terms).pay("x", now).void(now) }
        assertThrows<InvalidStateException> { draft.void(now).issue(now, terms) }
    }

    @Test
    fun `numbers encode the billing month`() {
        Invoice.number(Instant.parse("2026-04-01T00:00:00Z"), UUID.randomUUID()) shouldMatch Regex("INV-202604-[0-9A-F]{8}")
    }
}
