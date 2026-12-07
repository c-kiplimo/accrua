package com.accrua.rules

import com.accrua.common.bool
import com.accrua.common.decimal
import com.accrua.common.instant
import com.accrua.common.int
import com.accrua.common.string
import com.accrua.common.toDb
import com.accrua.common.uuid
import com.accrua.common.uuidOrNull
import io.r2dbc.spi.Readable
import kotlinx.coroutines.flow.toList
import org.springframework.r2dbc.core.DatabaseClient
import org.springframework.r2dbc.core.awaitOneOrNull
import org.springframework.r2dbc.core.awaitRowsUpdated
import org.springframework.r2dbc.core.flow
import org.springframework.stereotype.Repository
import java.util.UUID

@Repository
class RuleRepository(private val db: DatabaseClient) {

    suspend fun insert(rule: UsageRule) {
        db.sql(
            """
            INSERT INTO usage_rules (id, tenant_id, name, rule_type, threshold, action, priority, scope_allocation_id, scope_meter_id, active, created_at)
            VALUES (:id, :tenantId, :name, :type, :threshold, :action, :priority, :scopeAllocationId, :scopeMeterId, :active, :createdAt)
            """,
        )
            .bind("id", rule.id)
            .bind("tenantId", rule.tenantId)
            .bind("name", rule.name)
            .bind("type", rule.type.name)
            .bind("threshold", rule.threshold)
            .bind("action", rule.action.name)
            .bind("priority", rule.priority)
            .let { if (rule.scopeAllocationId == null) it.bindNull("scopeAllocationId", UUID::class.java) else it.bind("scopeAllocationId", rule.scopeAllocationId) }
            .let { if (rule.scopeMeterId == null) it.bindNull("scopeMeterId", UUID::class.java) else it.bind("scopeMeterId", rule.scopeMeterId) }
            .bind("active", rule.active)
            .bind("createdAt", rule.createdAt.toDb())
            .fetch().awaitRowsUpdated()
    }

    suspend fun findById(tenantId: String, id: UUID): UsageRule? =
        db.sql("SELECT * FROM usage_rules WHERE tenant_id = :tenantId AND id = :id")
            .bind("tenantId", tenantId)
            .bind("id", id)
            .map { row, _ -> map(row) }
            .awaitOneOrNull()

    suspend fun findAll(tenantId: String, activeOnly: Boolean): List<UsageRule> =
        db.sql("SELECT * FROM usage_rules WHERE tenant_id = :tenantId AND (:activeOnly = FALSE OR active) ORDER BY priority, created_at")
            .bind("tenantId", tenantId)
            .bind("activeOnly", activeOnly)
            .map { row, _ -> map(row) }
            .flow().toList()

    /** Active rules that could apply to an event on this allocation/meter. */
    suspend fun findApplicable(tenantId: String, allocationId: UUID, meterId: UUID): List<UsageRule> =
        db.sql(
            """
            SELECT * FROM usage_rules
            WHERE tenant_id = :tenantId AND active
              AND (scope_allocation_id IS NULL OR scope_allocation_id = :allocationId)
              AND (scope_meter_id IS NULL OR scope_meter_id = :meterId)
            ORDER BY priority, created_at
            """,
        )
            .bind("tenantId", tenantId)
            .bind("allocationId", allocationId)
            .bind("meterId", meterId)
            .map { row, _ -> map(row) }
            .flow().toList()

    suspend fun deactivate(tenantId: String, id: UUID): Boolean =
        db.sql("UPDATE usage_rules SET active = FALSE WHERE tenant_id = :tenantId AND id = :id")
            .bind("tenantId", tenantId)
            .bind("id", id)
            .fetch().awaitRowsUpdated() > 0

    private fun map(row: Readable) = UsageRule(
        id = row.uuid("id"),
        tenantId = row.string("tenant_id"),
        name = row.string("name"),
        type = RuleType.valueOf(row.string("rule_type")),
        threshold = row.decimal("threshold"),
        action = RuleAction.valueOf(row.string("action")),
        priority = row.int("priority"),
        scopeAllocationId = row.uuidOrNull("scope_allocation_id"),
        scopeMeterId = row.uuidOrNull("scope_meter_id"),
        active = row.bool("active"),
        createdAt = row.instant("created_at"),
    )
}
