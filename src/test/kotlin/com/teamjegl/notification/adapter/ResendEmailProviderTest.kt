package com.teamjegl.notification.adapter

import com.sun.net.httpserver.HttpServer
import com.teamjegl.notification.application.Email
import com.teamjegl.notification.application.Reason
import com.teamjegl.notification.application.RetryableDelivery
import com.teamjegl.notification.application.TerminalDelivery
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import tools.jackson.databind.json.JsonMapper
import java.net.InetSocketAddress
import java.net.URI
import java.net.http.HttpClient
import java.time.Duration
import java.util.UUID
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

class ResendEmailProviderTest {
    @Test
    fun `mock HTTP server receives an idempotent request and controls retries`() {
        val id = UUID.fromString("01a22161-fe80-7000-8000-00000000a001")
        val email = Email("recipient@example.test", "Verification", "Verify your test address.")
        val status = AtomicInteger(429)
        val received = LinkedBlockingQueue<List<String>>()
        val server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
        server.createContext("/emails") { exchange ->
            exchange.use {
                received.add(
                    listOf(
                        exchange.requestMethod,
                        exchange.requestHeaders.getFirst("Authorization"),
                        exchange.requestHeaders.getFirst("Idempotency-Key"),
                        exchange.requestBody.readAllBytes().decodeToString(),
                    ),
                )
                if (status.get() == 429) exchange.responseHeaders.set("Retry-After", "180")
                if (status.get() == 200) {
                    val response = """{"id":"49a3999c-0ce1-4ea6-ab68-afcd6dc2e794"}""".toByteArray()
                    exchange.sendResponseHeaders(200, response.size.toLong())
                    exchange.responseBody.write(response)
                } else {
                    exchange.sendResponseHeaders(status.get(), -1)
                }
            }
        }
        server.start()
        try {
            val mapper = JsonMapper.builder().build()
            val endpoint = URI.create("http://127.0.0.1:${server.address.port}/emails")
            val client = HttpClient.newHttpClient()
            val provider = ResendEmailProvider(client, mapper, endpoint, "mock-key", "sender@example.test")
            val limited = assertThrows<RetryableDelivery> { provider.send(id, email) }
            assertThat(limited.retryAfter).isEqualTo(Duration.ofMinutes(3))
            status.set(200)
            assertThat(provider.send(id, email)).isEqualTo("49a3999c-0ce1-4ea6-ab68-afcd6dc2e794")
            status.set(500)
            assertThatThrownBy { provider.send(id, email) }.isInstanceOf(RetryableDelivery::class.java)
            status.set(422)
            assertThatThrownBy { provider.send(id, email) }.isInstanceOf(TerminalDelivery::class.java)
            listOf(401, 403).forEach {
                status.set(it)
                val rejection = assertThrows<RetryableDelivery> { provider.send(id, email) }
                assertThat(rejection.reason).isEqualTo(Reason.PROVIDER_CONFIGURATION)
            }
            val first = checkNotNull(received.poll(1, TimeUnit.SECONDS))
            val second = received.poll(1, TimeUnit.SECONDS)
            assertThat(second).isEqualTo(first)
            assertThat(first.take(3)).containsExactly("POST", "Bearer mock-key", id.toString())
            val body = mapper.readTree(first.last())
            assertThat(body.path("to").path(0).asString()).isEqualTo(email.recipient)
            assertThat(body.path("text").asString()).isEqualTo(email.text)
        } finally {
            server.stop(0)
        }
    }
}
