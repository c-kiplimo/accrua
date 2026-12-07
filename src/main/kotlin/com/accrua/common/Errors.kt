package com.accrua.common

import org.springframework.http.HttpStatus

/**
 * Base class for errors that map to a well-defined HTTP response.
 * [code] is a stable, machine-readable identifier clients can switch on.
 */
open class ApiException(
    val status: HttpStatus,
    val code: String,
    message: String,
) : RuntimeException(message)

class NotFoundException(resource: String, id: Any) :
    ApiException(HttpStatus.NOT_FOUND, "not_found", "$resource '$id' not found")

class ConflictException(code: String, message: String) :
    ApiException(HttpStatus.CONFLICT, code, message)

class BadRequestException(code: String, message: String) :
    ApiException(HttpStatus.BAD_REQUEST, code, message)

/** A request that is well-formed but not allowed in the resource's current state. */
class InvalidStateException(message: String) :
    ApiException(HttpStatus.UNPROCESSABLE_ENTITY, "invalid_state", message)

class ForbiddenException(message: String) :
    ApiException(HttpStatus.FORBIDDEN, "forbidden", message)
