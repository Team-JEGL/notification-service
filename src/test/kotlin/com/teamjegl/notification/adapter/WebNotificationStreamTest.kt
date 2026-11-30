package com.teamjegl.notification.adapter

import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import org.mockito.Mockito.mock
import org.mockito.Mockito.times
import org.mockito.Mockito.verify
import org.springframework.security.oauth2.jwt.Jwt
import tools.jackson.databind.json.JsonMapper
import java.time.Instant
import java.util.UUID

class WebNotificationStreamTest {
    @Test
    fun `user capacity is enforced before reading a third stream cursor`() {
        val store = mock(WebNotificationStore::class.java)
        val api = WebNotificationApi(store, WebNotificationStream(store, JsonMapper.builder().build()))
        val jwt =
            Jwt
                .withTokenValue("token")
                .header("alg", "RS256")
                .subject(UUID.randomUUID().toString())
                .expiresAt(Instant.now().plusSeconds(10))
                .build()
        val first = api.stream(jwt, null)
        val second = api.stream(jwt, null)
        try {
            val failure = assertThrows<ApiFailure> { api.stream(jwt, null) }
            assertThat(failure.problem.status).isEqualTo(429)
            verify(store, times(2)).latest(UUID.fromString(jwt.subject))
        } finally {
            first.body?.complete()
            second.body?.complete()
        }
    }
}
