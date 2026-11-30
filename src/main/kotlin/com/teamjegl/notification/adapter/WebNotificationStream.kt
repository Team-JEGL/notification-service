package com.teamjegl.notification.adapter

import org.springframework.beans.factory.annotation.Value
import org.springframework.http.MediaType
import org.springframework.stereotype.Component
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter
import tools.jackson.databind.json.JsonMapper
import java.io.IOException
import java.time.Duration
import java.time.Instant
import java.util.UUID
import java.util.concurrent.Semaphore
import java.util.concurrent.atomic.AtomicBoolean

@Component
class WebNotificationStream(
    private val store: WebNotificationStore,
    private val mapper: JsonMapper,
    @Value("\${notification.sse.max-connections}") maxConnections: Int,
) {
    private val capacity = Semaphore(maxConnections.also { require(it > 0) })

    fun open(
        user: UUID,
        start: Long,
        expiresAt: Instant,
    ): SseEmitter {
        val timeout = Duration.between(Instant.now(), expiresAt).toMillis().coerceAtLeast(1)
        val emitter = SseEmitter(timeout)
        if (!capacity.tryAcquire()) throw ApiFailure(ApiProblem.STREAM_CAPACITY)

        val stopped = AtomicBoolean()
        emitter.onTimeout {
            stopped.set(true)
            emitter.complete()
        }
        emitter.onError { stopped.set(true) }
        emitter.onCompletion { stopped.set(true) }
        var started = false
        try {
            Thread.startVirtualThread {
                try {
                    send(emitter, user, start) { stopped.get() || !Instant.now().isBefore(expiresAt) }
                } finally {
                    capacity.release()
                }
            }
            started = true
        } finally {
            if (!started) capacity.release()
        }
        return emitter
    }

    // Complete the async response if the worker fails outside the servlet thread.
    @Suppress("TooGenericExceptionCaught")
    private fun send(
        emitter: SseEmitter,
        user: UUID,
        start: Long,
        finished: () -> Boolean,
    ) {
        try {
            pump(emitter, user, start, finished)
            emitter.complete()
        } catch (_: IOException) {
            // The servlet container notifies Spring when the connection fails.
        } catch (failure: RuntimeException) {
            emitter.completeWithError(failure)
        }
    }

    private fun pump(
        emitter: SseEmitter,
        user: UUID,
        start: Long,
        finished: () -> Boolean,
    ) {
        var position = start
        var heartbeat = Instant.EPOCH
        while (!finished()) {
            val rows = store.replay(user, position)
            for (row in rows) {
                if (finished()) return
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
            if (finished()) return
            val now = Instant.now()
            if (!now.isBefore(heartbeat)) {
                emitter.send(SseEmitter.event().comment(" ping"))
                heartbeat = now.plusSeconds(15)
            }
            if (rows.isEmpty()) Thread.sleep(1000)
        }
    }
}
