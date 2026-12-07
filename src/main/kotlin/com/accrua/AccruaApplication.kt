package com.accrua

import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.context.properties.ConfigurationPropertiesScan
import org.springframework.boot.runApplication
import org.springframework.scheduling.annotation.EnableScheduling

/**
 * Accrua: event-driven usage metering, entitlement and billing engine.
 *
 * Bounded contexts live in their own packages (meter, allocation, ledger, metering,
 * rules, decay, billing, anomaly, outbox, views) and only talk to each other through
 * services or through domain events relayed by the transactional outbox.
 */
@SpringBootApplication
@EnableScheduling
@ConfigurationPropertiesScan
class AccruaApplication

fun main(args: Array<String>) {
    runApplication<AccruaApplication>(*args)
}
