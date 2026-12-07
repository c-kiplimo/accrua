package com.accrua.meter

import com.fasterxml.jackson.annotation.JsonSubTypes
import com.fasterxml.jackson.annotation.JsonTypeInfo
import java.math.BigDecimal
import java.math.RoundingMode

/**
 * How a quantity of a meter's unit is converted into money.
 *
 * Mirrors the pricing models used by Stripe Billing / Orb / Lago:
 *  - [Flat]     every unit costs the same
 *  - [Tiered]   graduated: each unit is priced by the tier it falls into
 *  - [Volume]   all units are priced by the single tier the total quantity reaches
 *  - [Package]  units are sold in blocks; a partial block is charged as a full one
 *
 * Calculations use exact decimal arithmetic. Line amounts keep 4 decimals; rounding to
 * the currency's minor unit happens once, on the invoice line (see [PriceBreakdown.total]).
 */
@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "type")
@JsonSubTypes(
    JsonSubTypes.Type(value = PricingModel.Flat::class, name = "flat"),
    JsonSubTypes.Type(value = PricingModel.Tiered::class, name = "tiered"),
    JsonSubTypes.Type(value = PricingModel.Volume::class, name = "volume"),
    JsonSubTypes.Type(value = PricingModel.Package::class, name = "package"),
)
sealed interface PricingModel {

    fun price(quantity: BigDecimal): PriceBreakdown

    data class Flat(val unitPrice: BigDecimal) : PricingModel {
        init {
            require(unitPrice >= BigDecimal.ZERO) { "unit_price must not be negative" }
        }

        override fun price(quantity: BigDecimal): PriceBreakdown {
            requireQuantity(quantity)
            return PriceBreakdown(listOf(PriceLine("Flat rate", quantity, unitPrice, BigDecimal.ZERO)))
        }
    }

    data class Tiered(val tiers: List<PriceTier>) : PricingModel {
        init {
            validateTiers(tiers)
        }

        override fun price(quantity: BigDecimal): PriceBreakdown {
            requireQuantity(quantity)
            val lines = mutableListOf<PriceLine>()
            var lowerBound = BigDecimal.ZERO
            for ((index, tier) in tiers.withIndex()) {
                if (quantity <= lowerBound) break
                val upper = tier.upTo?.let { quantity.min(it) } ?: quantity
                val inTier = upper - lowerBound
                if (inTier > BigDecimal.ZERO) {
                    lines += PriceLine("Tier ${index + 1} (${tier.describe(lowerBound)})", inTier, tier.unitPrice, tier.flatFee)
                }
                lowerBound = tier.upTo ?: quantity
            }
            return PriceBreakdown(lines)
        }
    }

    data class Volume(val tiers: List<PriceTier>) : PricingModel {
        init {
            validateTiers(tiers)
        }

        override fun price(quantity: BigDecimal): PriceBreakdown {
            requireQuantity(quantity)
            if (quantity.signum() == 0) return PriceBreakdown(emptyList())
            val index = tiers.indexOfFirst { it.upTo == null || quantity <= it.upTo }
            val tier = tiers[index]
            val lower = if (index == 0) BigDecimal.ZERO else tiers[index - 1].upTo!!
            return PriceBreakdown(
                listOf(PriceLine("Volume tier ${index + 1} (${tier.describe(lower)})", quantity, tier.unitPrice, tier.flatFee)),
            )
        }
    }

    data class Package(val packageSize: BigDecimal, val packagePrice: BigDecimal) : PricingModel {
        init {
            require(packageSize > BigDecimal.ZERO) { "package_size must be positive" }
            require(packagePrice >= BigDecimal.ZERO) { "package_price must not be negative" }
        }

        override fun price(quantity: BigDecimal): PriceBreakdown {
            requireQuantity(quantity)
            if (quantity.signum() == 0) return PriceBreakdown(emptyList())
            val packages = quantity.divide(packageSize, 0, RoundingMode.CEILING)
            return PriceBreakdown(
                listOf(PriceLine("$packages package(s) of ${packageSize.stripTrailingZeros().toPlainString()}", packages, packagePrice, BigDecimal.ZERO)),
            )
        }
    }

    companion object {
        private fun requireQuantity(quantity: BigDecimal) =
            require(quantity >= BigDecimal.ZERO) { "quantity must not be negative" }

        private fun validateTiers(tiers: List<PriceTier>) {
            require(tiers.isNotEmpty()) { "at least one tier is required" }
            require(tiers.last().upTo == null) { "the last tier must be unbounded (up_to = null)" }
            require(tiers.dropLast(1).all { it.upTo != null }) { "only the last tier may be unbounded" }
            val bounds = tiers.mapNotNull { it.upTo }
            require(bounds.zipWithNext().all { (a, b) -> a < b }) { "tier up_to values must be strictly increasing" }
        }
    }
}

/** A pricing tier; [upTo] is the inclusive upper bound, null for the final unbounded tier. */
data class PriceTier(
    val upTo: BigDecimal?,
    val unitPrice: BigDecimal,
    val flatFee: BigDecimal = BigDecimal.ZERO,
) {
    init {
        require(upTo == null || upTo > BigDecimal.ZERO) { "up_to must be positive" }
        require(unitPrice >= BigDecimal.ZERO) { "unit_price must not be negative" }
        require(flatFee >= BigDecimal.ZERO) { "flat_fee must not be negative" }
    }

    internal fun describe(lower: BigDecimal): String =
        "${lower.stripTrailingZeros().toPlainString()}-${upTo?.stripTrailingZeros()?.toPlainString() ?: "∞"}"
}

data class PriceLine(
    val description: String,
    val quantity: BigDecimal,
    val unitPrice: BigDecimal,
    val flatFee: BigDecimal,
) {
    val amount: BigDecimal get() = (quantity * unitPrice + flatFee).setScale(4, RoundingMode.HALF_EVEN)
}

data class PriceBreakdown(val lines: List<PriceLine>) {
    /** Total rounded to the currency minor unit (2 decimals, banker's rounding). */
    val total: BigDecimal
        get() = lines.fold(BigDecimal.ZERO) { acc, line -> acc + line.amount }.setScale(2, RoundingMode.HALF_EVEN)
}
