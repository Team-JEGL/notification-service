package com.teamjegl.notification.adapter

import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import org.mockito.Mockito.mock
import org.mockito.Mockito.never
import org.mockito.Mockito.times
import org.mockito.Mockito.verify
import org.mockito.Mockito.`when`
import org.springframework.security.oauth2.jwt.Jwt
import tools.jackson.databind.json.JsonMapper
import java.time.Instant
import java.util.UUID
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit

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
        val user = UUID.fromString(jwt.subject)
        `when`(store.streamStart(user, null)).thenReturn(0L)
        val first = api.stream(jwt, null)
        val second = api.stream(jwt, null)
        try {
            val failure = assertThrows<ApiFailure> { api.stream(jwt, null) }
            assertThat(failure.problem.status).isEqualTo(429)
            verify(store, times(2)).streamStart(user, null)
        } finally {
            first.body?.complete()
            second.body?.complete()
        }
    }

    @Test
    fun `a replay holds the JDBC slot and a new cursor wait times out`() {
        val store = mock(WebNotificationStore::class.java)
        val stream = WebNotificationStream(store, JsonMapper.builder().build())
        val first = UUID.randomUUID()
        val second = UUID.randomUUID()
        val expiresAt = Instant.now().plusSeconds(10)
        val replayStarted = CountDownLatch(1)
        val releaseReplay = CountDownLatch(1)
        `when`(store.streamStart(first, null)).thenReturn(0L)
        `when`(store.replay(first, 0L)).thenAnswer {
            replayStarted.countDown()
            releaseReplay.await(5, TimeUnit.SECONDS)
            emptyList<PositionedNotification>()
        }
        val emitter = stream.open(first, null, expiresAt)
        try {
            assertThat(replayStarted.await(3, TimeUnit.SECONDS)).isTrue()
            val failure = assertThrows<ApiFailure> { stream.open(second, null, expiresAt) }
            assertThat(failure.problem).isEqualTo(ApiProblem.UNAVAILABLE)
            verify(store, never()).streamStart(second, null)
        } finally {
            releaseReplay.countDown()
            emitter.complete()
        }
    }
}
