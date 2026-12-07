package com.accrua.anomaly

import io.kotest.matchers.nulls.shouldBeNull
import io.kotest.matchers.nulls.shouldNotBeNull
import io.kotest.matchers.shouldBe
import org.junit.jupiter.api.Test
import java.math.BigDecimal

class AnomalyDetectorTest {

    private fun series(vararg values: Int) = values.map { BigDecimal(it) }

    @Test
    fun `needs a minimum amount of history`() {
        AnomalyDetector.dailySpike(series(10, 10, 10), BigDecimal(1000), minHistory = 7, zThreshold = 3.0, spikeRatio = 5.0).shouldBeNull()
    }

    @Test
    fun `normal variation is not an anomaly`() {
        val history = series(90, 110, 95, 105, 100, 98, 102)
        AnomalyDetector.dailySpike(history, BigDecimal(108), 7, 3.0, 5.0).shouldBeNull()
    }

    @Test
    fun `a large z-score is flagged with severity scaled to the deviation`() {
        val history = series(90, 110, 95, 105, 100, 98, 102)

        val medium = AnomalyDetector.dailySpike(history, BigDecimal(125), 7, 3.0, 5.0).shouldNotBeNull()
        medium.type shouldBe AnomalyType.DAILY_USAGE_SPIKE
        medium.severity shouldBe Severity.MEDIUM

        AnomalyDetector.dailySpike(history, BigDecimal(1000), 7, 3.0, 5.0).shouldNotBeNull().severity shouldBe Severity.HIGH
    }

    @Test
    fun `flat history falls back to a ratio test`() {
        val flat = series(10, 10, 10, 10, 10, 10, 10)
        AnomalyDetector.dailySpike(flat, BigDecimal(40), 7, 3.0, 5.0).shouldBeNull()
        AnomalyDetector.dailySpike(flat, BigDecimal(60), 7, 3.0, 5.0).shouldNotBeNull().score shouldBe 6.0
        AnomalyDetector.dailySpike(series(0, 0, 0, 0, 0, 0, 0), BigDecimal(60), 7, 3.0, 5.0).shouldBeNull()
    }

    @Test
    fun `large single events relative to the recent mean`() {
        AnomalyDetector.largeEvent(BigDecimal(50), recentCount = 20, recentMean = BigDecimal(10), minEvents = 10, spikeRatio = 5.0)
            .shouldNotBeNull().severity shouldBe Severity.MEDIUM
        AnomalyDetector.largeEvent(BigDecimal(100), 20, BigDecimal(10), 10, 5.0).shouldNotBeNull().severity shouldBe Severity.HIGH
        AnomalyDetector.largeEvent(BigDecimal(49), 20, BigDecimal(10), 10, 5.0).shouldBeNull()
        AnomalyDetector.largeEvent(BigDecimal(500), 5, BigDecimal(10), 10, 5.0).shouldBeNull()
    }
}
