package com.accrua.common

import com.fasterxml.jackson.databind.JsonMappingException
import org.slf4j.LoggerFactory
import org.springframework.dao.DataIntegrityViolationException
import org.springframework.dao.OptimisticLockingFailureException
import org.springframework.http.HttpStatus
import org.springframework.http.ProblemDetail
import org.springframework.http.ResponseEntity
import org.springframework.web.bind.annotation.ExceptionHandler
import org.springframework.web.bind.annotation.RestControllerAdvice
import org.springframework.web.bind.support.WebExchangeBindException
import org.springframework.web.method.annotation.HandlerMethodValidationException
import org.springframework.web.server.ResponseStatusException
import org.springframework.web.server.ServerWebInputException

/**
 * Translates exceptions into RFC 9457 `application/problem+json` responses.
 * Every body carries a stable `code` so clients never have to parse messages.
 */
@RestControllerAdvice
class GlobalErrorHandler {
    private val log = LoggerFactory.getLogger(javaClass)

    @ExceptionHandler(ApiException::class)
    fun handleApi(ex: ApiException): ResponseEntity<ProblemDetail> =
        problem(ex.status, ex.code, ex.message ?: ex.code)

    @ExceptionHandler(WebExchangeBindException::class)
    fun handleValidation(ex: WebExchangeBindException): ResponseEntity<ProblemDetail> {
        val errors = ex.fieldErrors.associate { it.field.toSnakeCase() to (it.defaultMessage ?: "invalid") }
        return problem(HttpStatus.BAD_REQUEST, "validation_failed", "Request validation failed").also {
            it.body?.setProperty("errors", errors)
        }
    }

    @ExceptionHandler(ServerWebInputException::class)
    fun handleInput(ex: ServerWebInputException): ResponseEntity<ProblemDetail> =
        problem(HttpStatus.BAD_REQUEST, "malformed_request", describeInputError(ex))

    @ExceptionHandler(HandlerMethodValidationException::class)
    fun handleMethodValidation(ex: HandlerMethodValidationException): ResponseEntity<ProblemDetail> {
        val errors = ex.parameterValidationResults.associate { result ->
            (result.methodParameter.parameterName ?: "parameter") to result.resolvableErrors.joinToString("; ") { it.defaultMessage ?: "invalid" }
        }
        return problem(HttpStatus.BAD_REQUEST, "validation_failed", "Request validation failed").also {
            it.body?.setProperty("errors", errors)
        }
    }

    @ExceptionHandler(ResponseStatusException::class)
    fun handleResponseStatus(ex: ResponseStatusException): ResponseEntity<ProblemDetail> {
        val status = HttpStatus.resolve(ex.statusCode.value()) ?: HttpStatus.INTERNAL_SERVER_ERROR
        return problem(status, status.name.lowercase(), ex.reason ?: status.reasonPhrase)
    }

    @ExceptionHandler(IllegalArgumentException::class)
    fun handleIllegalArgument(ex: IllegalArgumentException): ResponseEntity<ProblemDetail> =
        problem(HttpStatus.BAD_REQUEST, "invalid_argument", ex.message ?: "Invalid argument")

    @ExceptionHandler(OptimisticLockingFailureException::class)
    fun handleOptimisticLock(ex: OptimisticLockingFailureException): ResponseEntity<ProblemDetail> =
        problem(HttpStatus.CONFLICT, "concurrent_modification", "The resource was modified concurrently, retry the request")

    @ExceptionHandler(DataIntegrityViolationException::class)
    fun handleIntegrity(ex: DataIntegrityViolationException): ResponseEntity<ProblemDetail> {
        log.warn("Data integrity violation: {}", ex.mostSpecificCause.message)
        return problem(HttpStatus.CONFLICT, "conflict", "The request conflicts with existing data")
    }

    @ExceptionHandler(Exception::class)
    fun handleUnexpected(ex: Exception): ResponseEntity<ProblemDetail> {
        log.error("Unhandled error", ex)
        return problem(HttpStatus.INTERNAL_SERVER_ERROR, "internal_error", "An unexpected error occurred")
    }

    private fun problem(status: HttpStatus, code: String, detail: String): ResponseEntity<ProblemDetail> {
        val body = ProblemDetail.forStatusAndDetail(status, detail).apply {
            title = status.reasonPhrase
            setProperty("code", code)
        }
        return ResponseEntity.status(status).body(body)
    }

    private fun describeInputError(ex: ServerWebInputException): String {
        var cause: Throwable? = ex
        while (cause != null) {
            when (cause) {
                is IllegalArgumentException -> return cause.message ?: "Invalid request body"
                is JsonMappingException -> {
                    val field = cause.path.mapNotNull { it.fieldName }.joinToString(".")
                    val reason = cause.originalMessage.lineSequence().first()
                    return if (field.isNotEmpty()) "Invalid value for '$field': $reason" else reason
                }
            }
            if (cause.cause === cause) break
            cause = cause.cause
        }
        return ex.reason ?: "Malformed request"
    }

    private fun String.toSnakeCase(): String = replace(Regex("([a-z0-9])([A-Z])"), "$1_$2").lowercase()
}
