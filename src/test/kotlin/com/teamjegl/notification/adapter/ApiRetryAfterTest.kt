package com.teamjegl.notification.adapter

import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.springframework.http.HttpHeaders
import org.springframework.mock.web.MockHttpServletRequest

class ApiRetryAfterTest {
    private val errors = EmailApiErrors()
    private val request = MockHttpServletRequest()

    @Test
    fun `stream capacity response includes retry delay`() {
        val response = errors.known(ApiFailure(ApiProblem.STREAM_CAPACITY), request)

        assertThat(response.statusCode.value()).isEqualTo(429)
        assertThat(response.headers.getFirst(HttpHeaders.RETRY_AFTER)).isEqualTo("15")
    }

    @Test
    fun `unavailable responses include retry delay`() {
        val responses = listOf(errors.known(ApiFailure(ApiProblem.UNAVAILABLE), request), errors.unavailable(request))

        responses.forEach { response ->
            assertThat(response.statusCode.value()).isEqualTo(503)
            assertThat(response.headers.getFirst(HttpHeaders.RETRY_AFTER)).isEqualTo("1")
        }
    }

    @Test
    fun `validation response omits retry delay`() {
        val response = errors.known(ApiFailure(ApiProblem.INVALID), request)

        assertThat(response.headers.getFirst(HttpHeaders.RETRY_AFTER)).isNull()
    }
}
