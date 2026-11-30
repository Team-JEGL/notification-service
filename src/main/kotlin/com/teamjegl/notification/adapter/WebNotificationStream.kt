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
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.locks.ReentrantLock

@Component
class WebNotificationStream(
    private val store: WebNotificationStore,
    private val mapper: JsonMapper,
    @Value("\${notification.sse.max-per-user:2}")
    private val maxPerUser: Int = 2,
    @Value("\${notification.sse.max-per-instance:32}")
    private val maxPerInstance: Int = 32,
    @Value("\${spring.datasource.hikari.maximum-pool-size:10}")
    poolSize: Int = 10,
) {
    // Only SSE uses this lock. JDBC work releases it before any client I/O or polling delay.
    private val queryLock = ReentrantLock(true)
    private val connections = mutableMapOf<UUID, Int>()
    private var totalConnections = 0

    init {
        require(maxPerUser > 0 && maxPerInstance > 0) { "SSE connection limits must be positive" }
        require(poolSize >= 2) { "SSE requires a JDBC pool with at least two connections" }
    }

    fun open(
        user: UUID,
        cursor: UUID?,
        expiresAt: Instant,
    ): SseEmitter {
        reserve(user)
        var started = false
        try {
            val start =
                withQuerySlot { store.streamStart(user, cursor) ?: throw ApiFailure(ApiProblem.INVALID) }
                    ?: throw ApiFailure(ApiProblem.UNAVAILABLE)
            val emitter = startWorker(user, start, expiresAt)
            started = true
            return emitter
        } finally {
            if (!started) release(user)
        }
    }

    private fun <T> withQuerySlot(query: () -> T): T? {
        if (!queryLock.tryLock(1, TimeUnit.SECONDS)) return null
        try {
            return query()
        } finally {
            queryLock.unlock()
        }
    }

    @Synchronized
    private fun reserve(user: UUID) {
        val count = connections[user] ?: 0
        if (count >= maxPerUser || totalConnections >= maxPerInstance) throw ApiFailure(ApiProblem.STREAM_CAPACITY)
        connections[user] = count + 1
        totalConnections++
    }

    @Synchronized
    private fun release(user: UUID) {
        val count = connections.getValue(user)
        if (count == 1) connections.remove(user) else connections[user] = count - 1
        totalConnections--
    }

    private fun startWorker(
        user: UUID,
        start: Long,
        expiresAt: Instant,
    ): SseEmitter {
        val timeout = Duration.between(Instant.now(), expiresAt).toMillis().coerceAtLeast(1)
        val emitter = SseEmitter(timeout)
        val stopped = AtomicBoolean()
        emitter.onTimeout {
            stopped.set(true)
            emitter.complete()
        }
        emitter.onError { stopped.set(true) }
        emitter.onCompletion { stopped.set(true) }
        Thread.ofVirtual().start { send(emitter, user, start, expiresAt, stopped) }
        return emitter
    }

    // Complete the async response if the worker fails outside the servlet thread.
    @Suppress("TooGenericExceptionCaught")
    private fun send(
        emitter: SseEmitter,
        user: UUID,
        start: Long,
        expiresAt: Instant,
        stopped: AtomicBoolean,
    ) {
        try {
            pump(emitter, user, start, expiresAt, stopped)
            if (!stopped.get()) emitter.complete()
        } catch (_: IOException) {
            // The servlet container notifies Spring when the connection fails.
        } catch (failure: RuntimeException) {
            if (!stopped.get()) emitter.completeWithError(failure)
        } finally {
            release(user)
        }
    }

    private fun pump(
        emitter: SseEmitter,
        user: UUID,
        start: Long,
        expiresAt: Instant,
        stopped: AtomicBoolean,
    ) {
        fun active() = !stopped.get() && Instant.now().isBefore(expiresAt)

        var position = start
        var heartbeat = Instant.EPOCH
        while (active()) {
            val rows = withQuerySlot { if (active()) store.replay(user, position) else emptyList() }.orEmpty()
            for (row in rows) {
                if (!active()) return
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
            if (!active()) return
            val now = Instant.now()
            if (!now.isBefore(heartbeat)) {
                emitter.send(SseEmitter.event().comment(" ping"))
                heartbeat = now.plusSeconds(15)
            }
            if (rows.isEmpty()) Thread.sleep(1000)
        }
    }
}
