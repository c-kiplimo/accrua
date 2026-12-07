package com.accrua.meter

import com.accrua.common.ConflictException
import com.accrua.common.NotFoundException
import org.springframework.stereotype.Service
import java.math.BigDecimal
import java.time.Clock
import java.util.UUID

@Service
class MeterService(
    private val meters: MeterRepository,
    private val clock: Clock,
) {
    suspend fun create(tenantId: String, request: CreateMeterRequest): Meter {
        if (meters.existsByCode(tenantId, request.code)) {
            throw ConflictException("meter_code_taken", "A meter with code '${request.code}' already exists")
        }
        val now = clock.instant()
        val meter = Meter(
            id = UUID.randomUUID(),
            tenantId = tenantId,
            code = request.code,
            name = request.name,
            description = request.description,
            unit = request.unit,
            aggregation = request.aggregation,
            pricing = request.pricing,
            currency = request.currency.uppercase(),
            active = true,
            createdAt = now,
            updatedAt = now,
        )
        meters.insert(meter)
        return meter
    }

    suspend fun get(tenantId: String, id: UUID): Meter =
        meters.findById(tenantId, id) ?: throw NotFoundException("Meter", id)

    suspend fun list(tenantId: String, activeOnly: Boolean): List<Meter> = meters.findAll(tenantId, activeOnly)

    suspend fun updatePricing(tenantId: String, id: UUID, pricing: PricingModel): Meter {
        val updated = get(tenantId, id).copy(pricing = pricing, updatedAt = clock.instant())
        meters.update(updated)
        return updated
    }

    suspend fun deactivate(tenantId: String, id: UUID): Meter {
        val updated = get(tenantId, id).copy(active = false, updatedAt = clock.instant())
        meters.update(updated)
        return updated
    }

    suspend fun quote(tenantId: String, id: UUID, quantity: BigDecimal): Quote {
        val meter = get(tenantId, id)
        val breakdown = meter.pricing.price(quantity)
        return Quote(meter.id, meter.code, quantity, meter.currency, breakdown.total, breakdown.lines)
    }
}

data class Quote(
    val meterId: UUID,
    val meterCode: String,
    val quantity: BigDecimal,
    val currency: String,
    val total: BigDecimal,
    val lines: List<PriceLine>,
)
