package com.teamjegl.notification.adapter

import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import org.mockito.Mockito.mock
import org.mockito.Mockito.verifyNoInteractions
import org.mockito.Mockito.`when`
import org.springframework.http.MediaType
import org.springframework.security.core.context.SecurityContextHolder
import org.springframework.security.oauth2.jwt.Jwt
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken
import org.springframework.security.web.method.annotation.AuthenticationPrincipalArgumentResolver
import org.springframework.test.web.servlet.ResultActions
import org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get
import org.springframework.test.web.servlet.result.MockMvcResultMatchers.content
import org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath
import org.springframework.test.web.servlet.result.MockMvcResultMatchers.request
import org.springframework.test.web.servlet.result.MockMvcResultMatchers.status
import org.springframework.test.web.servlet.setup.MockMvcBuilders.standaloneSetup
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter
import java.time.Instant
import java.util.UUID

class WebNotificationReconnectTest {
    private val store = mock(WebNotificationStore::class.java)
    private val stream = mock(WebNotificationStream::class.java)
    private val mvc =
        standaloneSetup(WebNotificationApi(store, stream))
            .setControllerAdvice(EmailApiErrors())
            .setCustomArgumentResolvers(AuthenticationPrincipalArgumentResolver())
            .build()
    private val user = UUID.randomUUID()
    private val expiresAt = Instant.now().plusSeconds(60)

    @Test
    fun `own event ID resumes after that position even when newer notifications exist`() {
        val cursor = newUuidV7()
        `when`(store.position(user, cursor)).thenReturn(12L)
        `when`(store.latest(user)).thenReturn(29L)

        assertStreamStartsAfter(12L, cursor.toString())
    }

    @Test
    fun `omitting the cursor starts after the latest saved notification`() {
        `when`(store.latest(user)).thenReturn(29L)

        assertStreamStartsAfter(29L, null)
    }

    @ParameterizedTest
    @ValueSource(strings = ["", "not-a-uuid", "00000000-0000-4000-8000-000000000001"])
    fun `malformed and non-v7 cursors return 400`(cursor: String) {
        assertInvalidCursor(cursor)
        verifyNoInteractions(store)
    }

    @Test
    fun `unknown event ID returns 400`() {
        val cursor = newUuidV7()
        `when`(store.position(user, cursor)).thenReturn(null)

        assertInvalidCursor(cursor.toString())
    }

    @Test
    fun `another recipient's event ID returns the same 400 as an unknown ID`() {
        val owner = UUID.randomUUID()
        val cursor = newUuidV7()
        `when`(store.position(owner, cursor)).thenReturn(12L)
        `when`(store.position(user, cursor)).thenReturn(null)

        assertInvalidCursor(cursor.toString())
        assertStreamStartsAfter(12L, cursor.toString(), owner)
    }

    private fun assertStreamStartsAfter(
        position: Long,
        cursor: String?,
        recipient: UUID = user,
    ) {
        val emitter = SseEmitter()
        `when`(stream.open(recipient, position, expiresAt)).thenReturn(emitter)
        try {
            getStream(cursor, recipient)
                .andExpect(status().isOk())
                .andExpect(content().contentTypeCompatibleWith(MediaType.TEXT_EVENT_STREAM))
                .andExpect(request().asyncStarted())
        } finally {
            emitter.complete()
        }
    }

    private fun assertInvalidCursor(cursor: String) {
        getStream(cursor, user)
            .andExpect(status().isBadRequest())
            .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
            .andExpect(jsonPath("$.code").value("VALIDATION_FAILED"))
            .andExpect(request().asyncNotStarted())
        verifyNoInteractions(stream)
    }

    private fun getStream(
        cursor: String?,
        recipient: UUID,
    ): ResultActions {
        val jwt =
            Jwt
                .withTokenValue("test-token")
                .header("alg", "RS256")
                .subject(recipient.toString())
                .expiresAt(expiresAt)
                .build()
        val securityContext = SecurityContextHolder.createEmptyContext()
        securityContext.authentication = JwtAuthenticationToken(jwt)
        SecurityContextHolder.setContext(securityContext)
        try {
            val request = get(NOTIFICATION_STREAM).accept(MediaType.TEXT_EVENT_STREAM)
            if (cursor != null) request.header("Last-Event-ID", cursor)
            return mvc.perform(request)
        } finally {
            SecurityContextHolder.clearContext()
        }
    }
}
