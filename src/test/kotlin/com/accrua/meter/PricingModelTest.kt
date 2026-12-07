package com.accrua.meter

import com.fasterxml.jackson.databind.PropertyNamingStrategies
import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import com.fasterxml.jackson.module.kotlin.readValue
import io.kotest.matchers.collections.shouldHaveSize
import io.kotest.matchers.comparables.shouldBeEqualComparingTo
import io.kotest.matchers.shouldBe
import io.kotest.matchers.types.shouldBeInstanceOf
import org.junit.jupiter.api.Nested
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import java.math.BigDecimal

class PricingModelTest {

    private fun d(value: String) = BigDecimal(value)

    private val tiers = listOf(
        PriceTier(upTo = d("1000"), unitPrice = d("0.10")),
        PriceTier(upTo = d("10000"), unitPrice = d("0.08")),
        PriceTier(upTo = null, unitPrice = d("0.05")),
    )

    @Nested
    inner class Flat {
        @Test
        fun `multiplies quantity by unit price`() {
            PricingModel.Flat(d("0.0125")).price(d("1000")).total shouldBeEqualComparingTo d("12.50")
        }

        @Test
        fun `rounds the total with banker's rounding`() {
            PricingModel.Flat(d("0.001")).price(d("5")).total shouldBeEqualComparingTo d("0.00")
            PricingModel.Flat(d("0.001")).price(d("15")).total shouldBeEqualComparingTo d("0.02")
        }

        @Test
        fun `rejects negative prices and quantities`() {
            assertThrows<IllegalArgumentException> { PricingModel.Flat(d("-1")) }
            assertThrows<IllegalArgumentException> { PricingModel.Flat(d("1")).price(d("-1")) }
        }
    }

    @Nested
    inner class Tiered {
        @ParameterizedTest(name = "{0} units cost {1}")
        @CsvSource("0, 0.00", "500, 50.00", "1000, 100.00", "1500, 140.00", "10000, 820.00", "12000, 920.00")
        fun `prices each unit by the tier it falls into`(quantity: String, expected: String) {
            PricingModel.Tiered(tiers).price(d(quantity)).total shouldBeEqualComparingTo d(expected)
        }

        @Test
        fun `produces one breakdown line per touched tier`() {
            val lines = PricingModel.Tiered(tiers).price(d("1500")).lines
            lines shouldHaveSize 2
            lines[0].quantity shouldBeEqualComparingTo d("1000")
            lines[1].quantity shouldBeEqualComparingTo d("500")
        }

        @Test
        fun `adds flat fees of every touched tier`() {
            val withFees = PricingModel.Tiered(
                listOf(PriceTier(d("100"), d("0"), flatFee = d("5")), PriceTier(null, d("1"), flatFee = d("2"))),
            )
            withFees.price(d("50")).total shouldBeEqualComparingTo d("5.00")
            withFees.price(d("150")).total shouldBeEqualComparingTo d("57.00")
        }

        @Test
        fun `validates tier layout`() {
            assertThrows<IllegalArgumentException> { PricingModel.Tiered(emptyList()) }
            assertThrows<IllegalArgumentException> { PricingModel.Tiered(listOf(PriceTier(d("10"), d("1")))) }
            assertThrows<IllegalArgumentException> {
                PricingModel.Tiered(listOf(PriceTier(d("10"), d("1")), PriceTier(d("5"), d("1")), PriceTier(null, d("1"))))
            }
            assertThrows<IllegalArgumentException> {
                PricingModel.Tiered(listOf(PriceTier(null, d("1")), PriceTier(null, d("1"))))
            }
        }
    }

    @Nested
    inner class Volume {
        @ParameterizedTest(name = "{0} units cost {1}")
        @CsvSource("0, 0.00", "1000, 100.00", "1001, 80.08", "10000, 800.00", "12000, 600.00")
        fun `prices all units at the tier reached by the total`(quantity: String, expected: String) {
            PricingModel.Volume(tiers).price(d(quantity)).total shouldBeEqualComparingTo d(expected)
        }
    }

    @Nested
    inner class Package {
        @ParameterizedTest(name = "{0} units cost {1}")
        @CsvSource("0, 0.00", "1, 10.00", "100, 10.00", "101, 20.00", "250, 30.00")
        fun `charges partial packages as full packages`(quantity: String, expected: String) {
            PricingModel.Package(packageSize = d("100"), packagePrice = d("10")).price(d(quantity)).total shouldBeEqualComparingTo d(expected)
        }

        @Test
        fun `requires a positive package size`() {
            assertThrows<IllegalArgumentException> { PricingModel.Package(BigDecimal.ZERO, d("1")) }
        }
    }

    @Test
    fun `round-trips through JSON using the type discriminator`() {
        val mapper = jacksonObjectMapper().setPropertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE)
        val original: PricingModel = PricingModel.Tiered(tiers)

        val json = mapper.writeValueAsString(original)
        val parsed = mapper.readValue<PricingModel>(json)

        json.contains("\"type\":\"tiered\"") shouldBe true
        json.contains("\"up_to\"") shouldBe true
        parsed.shouldBeInstanceOf<PricingModel.Tiered>()
        parsed.price(d("1500")).total shouldBeEqualComparingTo d("140.00")
    }

    @Test
    fun `aggregation selects the matching statistic`() {
        val stats = UsageAggregate(sum = d("100"), count = 4, max = d("40"), average = d("25"), latest = d("10"))
        Aggregation.SUM.select(stats) shouldBeEqualComparingTo d("100")
        Aggregation.COUNT.select(stats) shouldBeEqualComparingTo d("4")
        Aggregation.MAX.select(stats) shouldBeEqualComparingTo d("40")
        Aggregation.AVERAGE.select(stats) shouldBeEqualComparingTo d("25")
        Aggregation.LATEST.select(stats) shouldBeEqualComparingTo d("10")
    }
}
