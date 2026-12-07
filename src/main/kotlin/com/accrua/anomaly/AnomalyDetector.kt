package com.accrua.anomaly

import java.math.BigDecimal
import java.math.RoundingMode
import kotlin.math.sqrt

enum class AnomalyType {
    /** Today's total for an end user is a statistical outlier versus their daily history. */
    DAILY_USAGE_SPIKE,

    /** A single event is many times larger than the allocation's recent average event. */
    LARGE_EVENT,
}

enum class Severity { MEDIUM, HIGH }

data class Finding(
    val type: AnomalyType,
    val severity: Severity,
    val observed: BigDecimal,
    val baseline: BigDecimal,
    val score: Double,
)

/**
 * Pure statistical detectors, deliberately free of I/O so they are trivially testable.
 */
object AnomalyDetector {

    /**
     * Z-score of [today] against [history] (one total per day, zero-filled).
     * Requires [minHistory] days. When history has no variance, falls back to a ratio test
     * so a flat-lining user who suddenly bursts is still caught.
     */
    fun dailySpike(history: List<BigDecimal>, today: BigDecimal, minHistory: Int, zThreshold: Double, spikeRatio: Double): Finding? {
        if (history.size < minHistory) return null
        val values = history.map { it.toDouble() }
        val mean = values.average()
        val std = sqrt(values.sumOf { (it - mean) * (it - mean) } / values.size)
        val observed = today.toDouble()
        val baseline = BigDecimal.valueOf(mean).setScale(4, RoundingMode.HALF_UP)

        if (std > 0.0) {
            val z = (observed - mean) / std
            if (z < zThreshold) return null
            val severity = if (z >= 2 * zThreshold) Severity.HIGH else Severity.MEDIUM
            return Finding(AnomalyType.DAILY_USAGE_SPIKE, severity, today, baseline, round(z))
        }
        if (mean <= 0.0) return null
        val ratio = observed / mean
        if (ratio < spikeRatio) return null
        val severity = if (ratio >= 2 * spikeRatio) Severity.HIGH else Severity.MEDIUM
        return Finding(AnomalyType.DAILY_USAGE_SPIKE, severity, today, baseline, round(ratio))
    }

    /** Flags an event at least [spikeRatio] times the recent mean event size. */
    fun largeEvent(amount: BigDecimal, recentCount: Long, recentMean: BigDecimal, minEvents: Int, spikeRatio: Double): Finding? {
        if (recentCount < minEvents || recentMean.signum() <= 0) return null
        val ratio = amount.toDouble() / recentMean.toDouble()
        if (ratio < spikeRatio) return null
        val severity = if (ratio >= 2 * spikeRatio) Severity.HIGH else Severity.MEDIUM
        return Finding(AnomalyType.LARGE_EVENT, severity, amount, recentMean.setScale(4, RoundingMode.HALF_UP), round(ratio))
    }

    private fun round(value: Double) = BigDecimal.valueOf(value).setScale(4, RoundingMode.HALF_UP).toDouble()
}
