package com.teamjegl.notification.adapter

import jakarta.servlet.http.HttpServletRequest
import org.springframework.dao.DataAccessException
import org.springframework.http.HttpHeaders
import org.springframework.http.MediaType
import org.springframework.http.ResponseEntity
import org.springframework.http.converter.HttpMessageNotReadableException
import org.springframework.security.core.annotation.AuthenticationPrincipal
import org.springframework.security.oauth2.jwt.Jwt
import org.springframework.transaction.TransactionException
import org.springframework.web.HttpMediaTypeNotSupportedException
import org.springframework.web.bind.annotation.ExceptionHandler
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.RequestBody
import org.springframework.web.bind.annotation.RequestHeader
import org.springframework.web.bind.annotation.RestController
import org.springframework.web.bind.annotation.RestControllerAdvice
import tools.jackson.databind.JsonNode
import java.security.GeneralSecurityException
import java.util.UUID

@RestController
class EmailApi(
    private val store: EmailRequestStore,
) {
    @PostMapping("/api/v1/emails", consumes = [MediaType.APPLICATION_JSON_VALUE])
    fun accept(
        @AuthenticationPrincipal jwt: Jwt,
        @RequestHeader("Idempotency-Key", required = false) key: String?,
        @RequestBody body: JsonNode,
    ): ResponseEntity<Map<String, UUID>> {
        if (key == null || !uuidV7.matches(key)) throw ApiFailure(ApiProblem.INVALID)
        val input = EmailInput.parse(body)
        val deliveryId = store.accept(checkNotNull(jwt.subject), UUID.fromString(key), input)
        return ResponseEntity.accepted().body(mapOf("deliveryId" to deliveryId))
    }
}

enum class ApiProblem(
    val status: Int,
    val code: String,
    val title: String,
    val retryAfterSeconds: Int? = null,
) {
    INVALID(400, "VALIDATION_FAILED", "Validation failed"),
    UNAUTHENTICATED(401, "AUTH_UNAUTHENTICATED", "Unauthenticated"),
    SCOPE(403, "AUTH_INSUFFICIENT_SCOPE", "Insufficient scope"),
    FORBIDDEN(403, "AUTH_FORBIDDEN", "Forbidden"),
    CURSOR(400, "PAGINATION_CURSOR_INVALID", "Invalid pagination cursor"),
    NOTIFICATION_NOT_FOUND(404, "NOTIFICATION_NOT_FOUND", "Notification not found"),
    KEY_BUSY(409, "IDEMPOTENCY_REQUEST_IN_PROGRESS", "Idempotency request in progress"),
    KEY_MISMATCH(422, "IDEMPOTENCY_KEY_MISMATCH", "Idempotency key mismatch"),
    STREAM_CAPACITY(429, "NOTIFICATION_STREAM_LIMIT_EXCEEDED", "Notification stream connection limit exceeded", 15),
    UNAVAILABLE(503, "DEPENDENCY_UNAVAILABLE", "Dependency unavailable", 1),
    MEDIA_TYPE(415, "UNSUPPORTED_MEDIA_TYPE", "Unsupported media type"),
    ;

    fun body(request: HttpServletRequest): Map<String, Any> =
        mapOf(
            "type" to "urn:team-jegl:problem:${code.lowercase().replace('_', '-')}",
            "title" to title,
            "status" to status,
            "instance" to request.requestURI,
            "code" to code,
            "traceId" to traceId(request),
        )

    private fun traceId(request: HttpServletRequest): String =
        request
            .getHeader("traceparent")
            ?.let(traceParent::matchEntire)
            ?.groupValues
            ?.get(1)
            ?.takeUnless { it.all { digit -> digit == '0' } }
            ?: UUID.randomUUID().toString().replace("-", "")

    private companion object {
        val traceParent = Regex("00-([0-9a-f]{32})-[0-9a-f]{16}-[0-9a-f]{2}")
    }
}

class ApiFailure(
    val problem: ApiProblem,
) : RuntimeException(problem.code)

@RestControllerAdvice
class EmailApiErrors {
    @ExceptionHandler(ApiFailure::class)
    fun known(
        failure: ApiFailure,
        request: HttpServletRequest,
    ): ResponseEntity<Map<String, Any>> = problem(failure.problem, request)

    @ExceptionHandler(HttpMessageNotReadableException::class)
    fun malformed(request: HttpServletRequest) = problem(ApiProblem.INVALID, request)

    @ExceptionHandler(HttpMediaTypeNotSupportedException::class)
    fun mediaType(request: HttpServletRequest) = problem(ApiProblem.MEDIA_TYPE, request)

    @ExceptionHandler(DataAccessException::class, TransactionException::class, GeneralSecurityException::class)
    fun unavailable(request: HttpServletRequest) = problem(ApiProblem.UNAVAILABLE, request)

    private fun problem(
        problem: ApiProblem,
        request: HttpServletRequest,
    ): ResponseEntity<Map<String, Any>> =
        ResponseEntity
            .status(problem.status)
            .contentType(MediaType.APPLICATION_PROBLEM_JSON)
            .headers { headers ->
                problem.retryAfterSeconds?.let { headers.set(HttpHeaders.RETRY_AFTER, it.toString()) }
            }
            .body(problem.body(request))
}
