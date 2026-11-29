package com.teamjegl.notification.adapter

import org.springframework.http.MediaType
import org.springframework.http.ResponseEntity
import org.springframework.security.core.annotation.AuthenticationPrincipal
import org.springframework.security.oauth2.jwt.Jwt
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.PatchMapping
import org.springframework.web.bind.annotation.PathVariable
import org.springframework.web.bind.annotation.RequestBody
import org.springframework.web.bind.annotation.RequestHeader
import org.springframework.web.bind.annotation.RequestParam
import org.springframework.web.bind.annotation.RestController
import org.springframework.web.servlet.mvc.method.annotation.StreamingResponseBody
import tools.jackson.databind.JsonNode
import tools.jackson.databind.json.JsonMapper
import java.time.Instant
import java.util.Base64
import java.util.UUID

internal const val NOTIFICATIONS = "/api/v1/notifications"
internal const val NOTIFICATION_STREAM = "/api/v1/notification-stream"

data class WebNotificationPage(
    val items: List<WebNotification>,
    val nextCursor: String?,
    val hasNext: Boolean,
)

@RestController
class WebNotificationApi(
    private val store: WebNotificationStore,
    private val mapper: JsonMapper,
) {
    @GetMapping(NOTIFICATIONS)
    fun list(
        @AuthenticationPrincipal jwt: Jwt,
        @RequestParam(required = false) cursor: String?,
        @RequestParam(defaultValue = "20") limit: String,
        @RequestParam(defaultValue = "false") unreadOnly: String,
    ): WebNotificationPage {
        val size = limit.toIntOrNull()?.takeIf { it in 1..100 } ?: throw ApiFailure(ApiProblem.INVALID)
        val unread = unreadOnly.toBooleanStrictOrNull() ?: throw ApiFailure(ApiProblem.INVALID)
        val user = user(jwt)
        val before = cursor?.let { decodeCursor(user, it) }
        val rows = store.list(user, before, size + 1, unread)
        val items = rows.take(size).map { it.notification }
        val next = items.lastOrNull()?.takeIf { rows.size > size }?.let { encodeCursor(it.notificationId) }
        return WebNotificationPage(items, next, next != null)
    }

    @GetMapping("$NOTIFICATIONS/unread-count")
    fun unread(
        @AuthenticationPrincipal jwt: Jwt,
    ): Map<String, Long> = mapOf("count" to store.unread(user(jwt)))

    @PatchMapping("$NOTIFICATIONS/{notificationId}", consumes = ["application/merge-patch+json"])
    fun markRead(
        @AuthenticationPrincipal jwt: Jwt,
        @PathVariable notificationId: String,
        @RequestBody body: JsonNode,
    ): WebNotification {
        val read = body.path("read")
        val validPatch = body.size() == 1 && read.isBoolean && read.asBoolean()
        if (!uuidV7.matches(notificationId) || !validPatch) {
            throw ApiFailure(ApiProblem.INVALID)
        }
        return store.markRead(user(jwt), UUID.fromString(notificationId)) ?: throw ApiFailure(ApiProblem.NOT_FOUND)
    }

    @GetMapping(NOTIFICATION_STREAM, produces = [MediaType.TEXT_EVENT_STREAM_VALUE])
    fun stream(
        @AuthenticationPrincipal jwt: Jwt,
        @RequestHeader("Last-Event-ID", required = false) lastEventId: String?,
    ): ResponseEntity<StreamingResponseBody> {
        val user = user(jwt)
        val start =
            if (lastEventId == null) {
                store.latest(user)
            } else {
                if (!uuidV7.matches(lastEventId)) throw ApiFailure(ApiProblem.INVALID)
                store.position(user, UUID.fromString(lastEventId)) ?: throw ApiFailure(ApiProblem.INVALID)
            }
        val expiresAt = checkNotNull(jwt.expiresAt)
        return ResponseEntity
            .ok()
            .contentType(MediaType.TEXT_EVENT_STREAM)
            .header("Cache-Control", "no-store")
            .body(
                StreamingResponseBody { output ->
                    var position = start
                    var heartbeat = Instant.EPOCH
                    while (Instant.now().isBefore(expiresAt)) {
                        val rows = store.replay(user, position)
                        for (row in rows) {
                            if (!Instant.now().isBefore(expiresAt)) return@StreamingResponseBody
                            val value = row.notification
                            val data = mapper.writeValueAsString(value)
                            val frame = "id: ${value.notificationId}\nevent: notification.created\ndata: $data\n\n"
                            output.write(frame.toByteArray())
                            position = row.position
                        }
                        val now = Instant.now()
                        if (!now.isBefore(heartbeat)) {
                            output.write(": ping\n\n".toByteArray())
                            heartbeat = now.plusSeconds(15)
                        }
                        output.flush()
                        if (rows.isEmpty()) Thread.sleep(1000)
                    }
                },
            )
    }

    private fun user(jwt: Jwt): UUID = UUID.fromString(checkNotNull(jwt.subject))

    private fun encodeCursor(id: UUID): String {
        val bytes = id.toString().toByteArray()
        return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes)
    }

    private fun decodeCursor(
        user: UUID,
        cursor: String,
    ): Long {
        val id =
            cursor
                .takeIf { it.length == 48 }
                ?.let { runCatching { String(Base64.getUrlDecoder().decode(it), Charsets.UTF_8) }.getOrNull() }
                ?.takeIf(uuidV7::matches)
                ?.let(UUID::fromString)
                ?: throw ApiFailure(ApiProblem.CURSOR)
        return store.position(user, id) ?: throw ApiFailure(ApiProblem.CURSOR)
    }
}
