package com.teamjegl.notification.adapter

import org.springframework.http.MediaType
import org.springframework.stereotype.Component
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter
import tools.jackson.databind.json.JsonMapper
import java.io.IOException
import java.time.Duration
import java.time.Instant
import java.util.UUID

@Component
class WebNotificationStream(
    private val store: WebNotificationStore,
    private val mapper: JsonMapper,
) {
    fun open(
        user: UUID,
        start: Long,
        expiresAt: Instant,
    ): SseEmitter {
        val timeout = Duration.between(Instant.now(), expiresAt).toMillis().coerceAtLeast(1)
        val emitter = SseEmitter(timeout)
        val worker = Thread.ofVirtual().unstarted { send(emitter, user, start, expiresAt) }
        emitter.onTimeout {
            worker.interrupt()
            emitter.complete()
        }
        emitter.onError { worker.interrupt() }
        emitter.onCompletion { worker.interrupt() }
        worker.start()
        return emitter
    }

    // Complete the async response if the worker fails outside the servlet thread.
    @Suppress("TooGenericExceptionCaught")
    private fun send(
        emitter: SseEmitter,
        user: UUID,
        start: Long,
        expiresAt: Instant,
    ) {
        try {
            pump(emitter, user, start, expiresAt)
            emitter.complete()
        } catch (_: IOException) {
            // The servlet container notifies Spring when the connection fails.
        } catch (_: InterruptedException) {
            Thread.currentThread().interrupt()
        } catch (failure: RuntimeException) {
            emitter.completeWithError(failure)
        }
    }

    private fun pump(
        emitter: SseEmitter,
        user: UUID,
        start: Long,
        expiresAt: Instant,
    ) {
        var position = start
        var heartbeat = Instant.EPOCH
        while (!Thread.currentThread().isInterrupted && Instant.now().isBefore(expiresAt)) {
            val rows = store.replay(user, position)
            for (row in rows) {
                if (!Instant.now().isBefore(expiresAt)) return
                val value = row.notification
                emitter.send(
                    SseEmitter
                        .event()
                        .id(value.notificationId.toString())
                        .name("notification.created")
                        .data(mapper.writeValueAsString(value), MediaType.APPLICATION_JSON),
                )
                position = row.position
            }
            val now = Instant.now()
            if (!now.isBefore(heartbeat)) {
                emitter.send(SseEmitter.event().comment(" ping"))
                heartbeat = now.plusSeconds(15)
            }
            if (rows.isEmpty()) Thread.sleep(1000)
        }
    }
}
