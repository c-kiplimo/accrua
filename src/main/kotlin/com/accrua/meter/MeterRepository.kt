package com.accrua.meter

import com.accrua.common.JsonColumns
import com.accrua.common.bool
import com.accrua.common.instant
import com.accrua.common.string
import com.accrua.common.stringOrNull
import com.accrua.common.toDb
import com.accrua.common.uuid
import io.r2dbc.spi.Readable
import kotlinx.coroutines.flow.toList
import org.springframework.r2dbc.core.DatabaseClient
import org.springframework.r2dbc.core.awaitOneOrNull
import org.springframework.r2dbc.core.awaitRowsUpdated
import org.springframework.r2dbc.core.flow
import org.springframework.stereotype.Repository
import java.util.UUID

@Repository
class MeterRepository(
    private val db: DatabaseClient,
    private val json: JsonColumns,
) {
    suspend fun insert(meter: Meter) {
        db.sql(
            """
            INSERT INTO meters (id, tenant_id, code, name, description, unit, aggregation, pricing, currency, active, created_at, updated_at)
            VALUES (:id, :tenantId, :code, :name, :description, :unit, :aggregation, :pricing, :currency, :active, :createdAt, :updatedAt)
            """,
        )
            .bind("id", meter.id)
            .bind("tenantId", meter.tenantId)
            .bind("code", meter.code)
            .bind("name", meter.name)
            .let { if (meter.description == null) it.bindNull("description", String::class.java) else it.bind("description", meter.description) }
            .bind("unit", meter.unit)
            .bind("aggregation", meter.aggregation.name)
            .bind("pricing", json.write(meter.pricing))
            .bind("currency", meter.currency)
            .bind("active", meter.active)
            .bind("createdAt", meter.createdAt.toDb())
            .bind("updatedAt", meter.updatedAt.toDb())
            .fetch().awaitRowsUpdated()
    }

    suspend fun update(meter: Meter) {
        db.sql("UPDATE meters SET pricing = :pricing, active = :active, updated_at = :updatedAt WHERE id = :id AND tenant_id = :tenantId")
            .bind("pricing", json.write(meter.pricing))
            .bind("active", meter.active)
            .bind("updatedAt", meter.updatedAt.toDb())
            .bind("id", meter.id)
            .bind("tenantId", meter.tenantId)
            .fetch().awaitRowsUpdated()
    }

    suspend fun findById(tenantId: String, id: UUID): Meter? =
        db.sql("SELECT * FROM meters WHERE tenant_id = :tenantId AND id = :id")
            .bind("tenantId", tenantId)
            .bind("id", id)
            .map { row, _ -> map(row) }
            .awaitOneOrNull()

    suspend fun existsByCode(tenantId: String, code: String): Boolean =
        db.sql("SELECT 1 FROM meters WHERE tenant_id = :tenantId AND code = :code")
            .bind("tenantId", tenantId)
            .bind("code", code)
            .map { _, _ -> true }
            .awaitOneOrNull() ?: false

    suspend fun findAll(tenantId: String, activeOnly: Boolean): List<Meter> =
        db.sql("SELECT * FROM meters WHERE tenant_id = :tenantId AND (:activeOnly = FALSE OR active) ORDER BY created_at")
            .bind("tenantId", tenantId)
            .bind("activeOnly", activeOnly)
            .map { row, _ -> map(row) }
            .flow().toList()

    suspend fun findByIds(tenantId: String, ids: Collection<UUID>): List<Meter> {
        if (ids.isEmpty()) return emptyList()
        return db.sql("SELECT * FROM meters WHERE tenant_id = :tenantId AND id IN (:ids)")
            .bind("tenantId", tenantId)
            .bind("ids", ids.toList())
            .map { row, _ -> map(row) }
            .flow().toList()
    }

    private fun map(row: Readable) = Meter(
        id = row.uuid("id"),
        tenantId = row.string("tenant_id"),
        code = row.string("code"),
        name = row.string("name"),
        description = row.stringOrNull("description"),
        unit = row.string("unit"),
        aggregation = Aggregation.valueOf(row.string("aggregation")),
        pricing = json.read(row, "pricing", PricingModel::class.java),
        currency = row.string("currency"),
        active = row.bool("active"),
        createdAt = row.instant("created_at"),
        updatedAt = row.instant("updated_at"),
    )
}
