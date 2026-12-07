package com.accrua.common

import com.fasterxml.jackson.core.type.TypeReference
import com.fasterxml.jackson.databind.ObjectMapper
import io.r2dbc.postgresql.codec.Json
import io.r2dbc.spi.Readable
import org.springframework.r2dbc.core.DatabaseClient
import org.springframework.stereotype.Component
import java.math.BigDecimal
import java.time.Instant
import java.time.LocalDate
import java.time.OffsetDateTime
import java.util.UUID

/** Binds [value], or a typed NULL when it is null (R2DBC requires the type for NULLs). */
fun DatabaseClient.GenericExecuteSpec.bindOrNull(name: String, value: Any?, type: Class<*>): DatabaseClient.GenericExecuteSpec =
    if (value == null) bindNull(name, type) else bind(name, value)

fun Readable.uuid(name: String): UUID = get(name, UUID::class.java)!!
fun Readable.uuidOrNull(name: String): UUID? = get(name, UUID::class.java)
fun Readable.string(name: String): String = get(name, String::class.java)!!
fun Readable.stringOrNull(name: String): String? = get(name, String::class.java)
fun Readable.decimal(name: String): BigDecimal = get(name, BigDecimal::class.java) ?: BigDecimal.ZERO
fun Readable.decimalOrNull(name: String): BigDecimal? = get(name, BigDecimal::class.java)
fun Readable.long(name: String): Long = get(name, java.lang.Long::class.java)?.toLong() ?: 0L
fun Readable.int(name: String): Int = get(name, java.lang.Integer::class.java)?.toInt() ?: 0
fun Readable.bool(name: String): Boolean = get(name, java.lang.Boolean::class.java)?.booleanValue() ?: false
fun Readable.instant(name: String): Instant = instantOrNull(name)!!
fun Readable.instantOrNull(name: String): Instant? = get(name, OffsetDateTime::class.java)?.toInstant()
fun Readable.localDate(name: String): LocalDate = get(name, LocalDate::class.java)!!

/** Instants are bound as UTC OffsetDateTime, the native type for TIMESTAMPTZ. */
fun Instant.toDb(): OffsetDateTime = atOffset(java.time.ZoneOffset.UTC)

/**
 * (De)serializes JSONB columns with the application's ObjectMapper so the database
 * representation matches the API representation.
 */
@Component
class JsonColumns(private val objectMapper: ObjectMapper) {
    fun write(value: Any): Json = Json.of(objectMapper.writeValueAsString(value))

    fun <T> read(row: Readable, column: String, type: TypeReference<T>): T {
        val json = row.get(column, Json::class.java) ?: error("Column $column is null")
        return objectMapper.readValue(json.asString(), type)
    }

    fun <T> read(row: Readable, column: String, type: Class<T>): T {
        val json = row.get(column, Json::class.java) ?: error("Column $column is null")
        return objectMapper.readValue(json.asString(), type)
    }

    fun readMap(row: Readable, column: String): Map<String, Any> = read(row, column, MAP_TYPE)

    companion object {
        val MAP_TYPE = object : TypeReference<Map<String, Any>>() {}
    }
}
