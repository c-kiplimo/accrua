package com.accrua.billing

import com.accrua.common.JsonColumns
import com.accrua.common.decimal
import com.accrua.common.instant
import com.accrua.common.instantOrNull
import com.accrua.common.string
import com.accrua.common.stringOrNull
import com.accrua.common.toDb
import com.accrua.common.uuid
import com.accrua.meter.PriceLine
import com.fasterxml.jackson.core.type.TypeReference
import io.r2dbc.spi.Readable
import kotlinx.coroutines.flow.toList
import org.springframework.r2dbc.core.DatabaseClient
import org.springframework.r2dbc.core.awaitOneOrNull
import org.springframework.r2dbc.core.awaitRowsUpdated
import org.springframework.r2dbc.core.flow
import org.springframework.stereotype.Repository
import java.math.BigDecimal
import java.time.Instant
import java.time.OffsetDateTime
import java.util.UUID

data class InvoiceTotals(val status: InvoiceStatus, val currency: String, val total: BigDecimal, val count: Long)

@Repository
class InvoiceRepository(
    private val db: DatabaseClient,
    private val json: JsonColumns,
) {
    /** Inserts the invoice and its lines. Returns false if one already exists for this sponsor/period/currency. */
    suspend fun insertIfAbsent(invoice: Invoice): Boolean {
        val inserted = db.sql(
            """
            INSERT INTO invoices (id, tenant_id, number, sponsor_id, currency, period_start, period_end, total_amount, status, created_at, updated_at)
            VALUES (:id, :tenantId, :number, :sponsorId, :currency, :periodStart, :periodEnd, :total, :status, :createdAt, :updatedAt)
            ON CONFLICT (tenant_id, sponsor_id, currency, period_start, period_end) DO NOTHING
            RETURNING id
            """,
        )
            .bind("id", invoice.id)
            .bind("tenantId", invoice.tenantId)
            .bind("number", invoice.number)
            .bind("sponsorId", invoice.sponsorId)
            .bind("currency", invoice.currency)
            .bind("periodStart", invoice.periodStart.toDb())
            .bind("periodEnd", invoice.periodEnd.toDb())
            .bind("total", invoice.totalAmount)
            .bind("status", invoice.status.name)
            .bind("createdAt", invoice.createdAt.toDb())
            .bind("updatedAt", invoice.updatedAt.toDb())
            .map { row, _ -> row.uuid("id") }
            .awaitOneOrNull() != null
        if (!inserted) return false

        invoice.lineItems.forEachIndexed { position, line ->
            db.sql(
                """
                INSERT INTO invoice_line_items (id, invoice_id, meter_id, meter_code, description, quantity, amount, breakdown, position)
                VALUES (:id, :invoiceId, :meterId, :meterCode, :description, :quantity, :amount, :breakdown, :position)
                """,
            )
                .bind("id", line.id)
                .bind("invoiceId", invoice.id)
                .bind("meterId", line.meterId)
                .bind("meterCode", line.meterCode)
                .bind("description", line.description)
                .bind("quantity", line.quantity)
                .bind("amount", line.amount)
                .bind("breakdown", json.write(line.breakdown))
                .bind("position", position)
                .fetch().awaitRowsUpdated()
        }
        return true
    }

    suspend fun updateStatus(invoice: Invoice) {
        db.sql(
            """
            UPDATE invoices SET status = :status, issued_at = :issuedAt, due_at = :dueAt, paid_at = :paidAt,
                                payment_reference = :paymentReference, updated_at = :updatedAt
            WHERE id = :id AND tenant_id = :tenantId
            """,
        )
            .bind("status", invoice.status.name)
            .let { s -> invoice.issuedAt?.let { s.bind("issuedAt", it.toDb()) } ?: s.bindNull("issuedAt", OffsetDateTime::class.java) }
            .let { s -> invoice.dueAt?.let { s.bind("dueAt", it.toDb()) } ?: s.bindNull("dueAt", OffsetDateTime::class.java) }
            .let { s -> invoice.paidAt?.let { s.bind("paidAt", it.toDb()) } ?: s.bindNull("paidAt", OffsetDateTime::class.java) }
            .let { s -> invoice.paymentReference?.let { s.bind("paymentReference", it) } ?: s.bindNull("paymentReference", String::class.java) }
            .bind("updatedAt", invoice.updatedAt.toDb())
            .bind("id", invoice.id)
            .bind("tenantId", invoice.tenantId)
            .fetch().awaitRowsUpdated()
    }

    suspend fun findById(tenantId: String, id: UUID, forUpdate: Boolean = false): Invoice? {
        val header = db.sql("SELECT * FROM invoices WHERE tenant_id = :tenantId AND id = :id" + if (forUpdate) " FOR UPDATE" else "")
            .bind("tenantId", tenantId)
            .bind("id", id)
            .map { row, _ -> mapHeader(row) }
            .awaitOneOrNull() ?: return null
        return header.copy(lineItems = lineItems(id))
    }

    suspend fun findForPeriod(tenantId: String, sponsorId: String, currency: String, from: Instant, to: Instant): Invoice? {
        val header = db.sql(
            "SELECT * FROM invoices WHERE tenant_id = :tenantId AND sponsor_id = :sponsorId AND currency = :currency AND period_start = :from AND period_end = :to",
        )
            .bind("tenantId", tenantId)
            .bind("sponsorId", sponsorId)
            .bind("currency", currency)
            .bind("from", from.toDb())
            .bind("to", to.toDb())
            .map { row, _ -> mapHeader(row) }
            .awaitOneOrNull() ?: return null
        return header.copy(lineItems = lineItems(header.id))
    }

    suspend fun find(tenantId: String, sponsorId: String?, status: InvoiceStatus?, limit: Int, offset: Int): List<Invoice> =
        db.sql(
            """
            SELECT * FROM invoices
            WHERE tenant_id = :tenantId
              AND (CAST(:sponsorId AS VARCHAR) IS NULL OR sponsor_id = :sponsorId)
              AND (CAST(:status AS VARCHAR) IS NULL OR status = :status)
            ORDER BY period_start DESC, created_at DESC
            LIMIT :limit OFFSET :offset
            """,
        )
            .bind("tenantId", tenantId)
            .let { if (sponsorId == null) it.bindNull("sponsorId", String::class.java) else it.bind("sponsorId", sponsorId) }
            .let { if (status == null) it.bindNull("status", String::class.java) else it.bind("status", status.name) }
            .bind("limit", limit)
            .bind("offset", offset)
            .map { row, _ -> mapHeader(row) }
            .flow().toList()

    /** Issued invoices past their due date, locked for the overdue job. */
    suspend fun lockOverdue(now: Instant, limit: Int): List<Invoice> =
        db.sql("SELECT * FROM invoices WHERE status = 'ISSUED' AND due_at < :now ORDER BY due_at LIMIT :limit FOR UPDATE SKIP LOCKED")
            .bind("now", now.toDb())
            .bind("limit", limit)
            .map { row, _ -> mapHeader(row) }
            .flow().toList()

    suspend fun totalsForSponsor(tenantId: String, sponsorId: String): List<InvoiceTotals> =
        db.sql(
            """
            SELECT status, currency, SUM(total_amount) AS total, COUNT(*) AS c FROM invoices
            WHERE tenant_id = :tenantId AND sponsor_id = :sponsorId
            GROUP BY status, currency
            """,
        )
            .bind("tenantId", tenantId)
            .bind("sponsorId", sponsorId)
            .map { row, _ ->
                InvoiceTotals(InvoiceStatus.valueOf(row.string("status")), row.string("currency"), row.decimal("total"), row.get("c", java.lang.Long::class.java)!!.toLong())
            }
            .flow().toList()

    private suspend fun lineItems(invoiceId: UUID): List<InvoiceLineItem> =
        db.sql("SELECT * FROM invoice_line_items WHERE invoice_id = :invoiceId ORDER BY position")
            .bind("invoiceId", invoiceId)
            .map { row, _ ->
                InvoiceLineItem(
                    id = row.uuid("id"),
                    meterId = row.uuid("meter_id"),
                    meterCode = row.string("meter_code"),
                    description = row.string("description"),
                    quantity = row.decimal("quantity"),
                    amount = row.decimal("amount"),
                    breakdown = json.read(row, "breakdown", PRICE_LINES),
                )
            }
            .flow().toList()

    private fun mapHeader(row: Readable) = Invoice(
        id = row.uuid("id"),
        tenantId = row.string("tenant_id"),
        number = row.string("number"),
        sponsorId = row.string("sponsor_id"),
        currency = row.string("currency"),
        periodStart = row.instant("period_start"),
        periodEnd = row.instant("period_end"),
        totalAmount = row.decimal("total_amount"),
        status = InvoiceStatus.valueOf(row.string("status")),
        issuedAt = row.instantOrNull("issued_at"),
        dueAt = row.instantOrNull("due_at"),
        paidAt = row.instantOrNull("paid_at"),
        paymentReference = row.stringOrNull("payment_reference"),
        createdAt = row.instant("created_at"),
        updatedAt = row.instant("updated_at"),
        lineItems = emptyList(),
    )

    companion object {
        private val PRICE_LINES = object : TypeReference<List<PriceLine>>() {}
    }
}
