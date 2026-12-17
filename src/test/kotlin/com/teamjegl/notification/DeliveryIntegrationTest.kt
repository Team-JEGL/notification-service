package com.teamjegl.notification

import com.nimbusds.jose.JOSEObjectType
import com.nimbusds.jose.JWSAlgorithm
import com.nimbusds.jose.JWSHeader
import com.nimbusds.jose.crypto.RSASSASigner
import com.nimbusds.jose.jwk.JWKSet
import com.nimbusds.jose.jwk.gen.RSAKeyGenerator
import com.nimbusds.jwt.JWTClaimsSet
import com.nimbusds.jwt.SignedJWT
import com.sun.net.httpserver.HttpServer
import com.teamjegl.notification.adapter.EmailInput
import com.teamjegl.notification.adapter.EmailOutbox
import com.teamjegl.notification.adapter.EmailPayloadCrypto
import com.teamjegl.notification.adapter.JdbcDeliveryInbox
import com.teamjegl.notification.application.Claim
import com.teamjegl.notification.application.DeferredDelivery
import com.teamjegl.notification.application.Email
import com.teamjegl.notification.application.EmailProvider
import com.teamjegl.notification.application.Reason
import com.teamjegl.notification.application.RetryableDelivery
import com.teamjegl.notification.application.TerminalDelivery
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.serialization.StringDeserializer
import org.assertj.core.api.Assertions.assertThat
import org.awaitility.Awaitility.await
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.Nested
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.api.assertThrows
import org.mockito.ArgumentMatchers.any
import org.mockito.ArgumentMatchers.eq
import org.mockito.Mockito.doAnswer
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.web.server.LocalServerPort
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.kafka.config.KafkaListenerEndpointRegistry
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean
import org.testcontainers.containers.GenericContainer
import org.testcontainers.kafka.KafkaContainer
import org.testcontainers.lifecycle.Startables
import org.testcontainers.postgresql.PostgreSQLContainer
import org.testcontainers.utility.DockerImageName
import tools.jackson.databind.JsonNode
import tools.jackson.databind.json.JsonMapper
import java.net.InetSocketAddress
import java.net.Socket
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration
import java.time.Instant
import java.util.Base64
import java.util.Date
import java.util.UUID
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class DeliveryIntegrationTest {
    @Autowired
    private lateinit var producer: KafkaTemplate<String, String>

    @Autowired
    private lateinit var jdbc: JdbcClient

    @Autowired
    private lateinit var mapper: JsonMapper

    @Autowired
    private lateinit var listeners: KafkaListenerEndpointRegistry

    @Autowired
    private lateinit var outbox: EmailOutbox

    @MockitoSpyBean
    private lateinit var crypto: EmailPayloadCrypto

    @MockitoSpyBean
    private lateinit var provider: EmailProvider

    @LocalServerPort
    private var port = 0

    private val http = HttpClient.newHttpClient()

    @Test
    fun `REST acceptance is idempotent and delivers via Kafka without storing plaintext`() {
        val body = requestBody("recipient@example.test")
        val token = token()
        val initial = accept(body, token)
        assertThat(initial.statusCode()).isEqualTo(202)
        val id = mapper.readTree(initial.body()).path("deliveryId").asString()
        assertThat(UUID.fromString(id).version()).isEqualTo(7)
        assertThat(accept(body, token).body()).isEqualTo(initial.body())
        assertProblem(accept(requestBody("other@example.test"), token), 422, "IDEMPOTENCY_KEY_MISMATCH")

        assertThat(readRecord(TOPIC) { it.key() == id }.value()).isEqualTo("""{"deliveryId":"$id"}""")
        await().atMost(Duration.ofSeconds(30)).untilAsserted {
            assertThat(state(id)).isEqualTo("SENT")
            assertThat(mailCount()).isEqualTo(1)
        }
        assertThat(requestField(id, "encrypted_payload IS NULL")).isTrue()
        assertThat(requestField(id, "published_at IS NOT NULL")).isTrue()
        assertThat(JdbcDeliveryInbox(jdbc, 3).claim(UUID.fromString(id))).isEqualTo(Claim.SENT)
        val duplicate = producer.send(TOPIC, id, """{"deliveryId":"$id"}""").get(10, TimeUnit.SECONDS).recordMetadata
        val malformed =
            producer
                .send(TOPIC, duplicate.partition(), null, "invalid mail data")
                .get(10, TimeUnit.SECONDS)
                .recordMetadata
        val deadLetter = readRecord(DLT) { pointsTo(it, malformed.partition(), malformed.offset()) }
        val failure = mapper.readTree(deadLetter.value())
        assertThat(failure.path("reason").asString()).isEqualTo("INVALID_EVENT")
        assertThat(failure.path("topic").asString()).isEqualTo(TOPIC)
        assertThat(failure.path("eventId").isNull).isTrue()
        assertThat(failure.path("partition").asInt()).isEqualTo(malformed.partition())
        assertThat(failure.path("offset").asLong()).isEqualTo(malformed.offset())
        assertThat(mailCount()).isEqualTo(1)
    }

    @Test
    fun `missing invalid and unauthorized service tokens are rejected before processing`() {
        val body = requestBody("recipient@example.test")
        assertProblem(accept(body, null), 401, "AUTH_UNAUTHENTICATED")
        assertProblem(accept(body, "invalid"), 401, "AUTH_UNAUTHENTICATED")
        assertProblem(accept(body, token(audience = "user-service")), 401, "AUTH_UNAUTHENTICATED")
        assertProblem(accept(body, token(scope = "notification:read")), 403, "AUTH_INSUFFICIENT_SCOPE")
        assertProblem(accept(body, token(client = "other-service")), 403, "AUTH_FORBIDDEN")
        assertProblem(accept(body, token(), idempotencyKey = "invalid"), 400, "VALIDATION_FAILED")
        assertProblem(accept("{}", token()), 400, "VALIDATION_FAILED")
        assertProblem(accept("{", token()), 400, "VALIDATION_FAILED")
    }

    @Nested
    inner class WebNotifications {
        @Test
        fun `user notifications are idempotent private and replayed after reconnect`() {
            val user = "01a22161-fe80-7000-8000-00000000a801"
            val other = "01a22161-fe80-7000-8000-00000000a802"
            val path = "/api/v1/notifications"
            val read = token(scope = "notification:read", client = "web-bff", subject = user)
            val write = token(scope = "notification:write", client = "web-bff", subject = user)
            val otherRead = token(scope = "notification:read", client = "web-bff", subject = other)
            val otherWrite = token(scope = "notification:write", client = "web-bff", subject = other)

            assertProblem(webRequest(path, null), 401, "AUTH_UNAUTHENTICATED")
            assertProblem(webRequest(path, write), 403, "AUTH_INSUFFICIENT_SCOPE")
            assertProblem(webRequest(path, token(scope = "notification:read")), 403, "AUTH_FORBIDDEN")
            assertProblem(webRequest("$path?cursor=invalid", read), 400, "PAGINATION_CURSOR_INVALID")
            assertProblem(webRequest("$path?limit=101", read), 400, "VALIDATION_FAILED")
            sendBadge(user, "01a22161-fe80-7000-8000-00000000a811")
            sendBadge(user, "01a22161-fe80-7000-8000-00000000a811")
            await().atMost(Duration.ofSeconds(30)).untilAsserted {
                assertThat(webRequest("$path/unread-count", read).body()).isEqualTo("""{"count":1}""")
            }
            val first =
                mapper
                    .readTree(webRequest(path, read).body())
                    .path("items")
                    .get(0)
                    .path("notificationId")
                    .asString()
            sendBadge(user, "01a22161-fe80-7000-8000-00000000a812")
            await().atMost(Duration.ofSeconds(30)).untilAsserted {
                assertThat(webRequest("$path/unread-count", read).body()).isEqualTo("""{"count":2}""")
            }

            val firstPage = mapper.readTree(webRequest("$path?limit=1", read).body())
            val second =
                firstPage
                    .path("items")
                    .get(0)
                    .path("notificationId")
                    .asString()
            val cursor = firstPage.path("nextCursor").asString()
            val secondPage = mapper.readTree(webRequest("$path?limit=1&cursor=$cursor", read).body())
            assertThat(
                secondPage
                    .path("items")
                    .get(0)
                    .path("notificationId")
                    .asString(),
            ).isEqualTo(first)
            assertProblem(webRequest("$path?cursor=$cursor", otherRead), 400, "PAGINATION_CURSOR_INVALID")
            assertProblem(webRequest("$path/$first", otherWrite, """{"read":true}"""), 404, "NOTIFICATION_NOT_FOUND")
            assertProblem(webRequest("$path/$first", write, """{"read":false}"""), 400, "VALIDATION_FAILED")
            val marked = webRequest("$path/$first", write, """{"read":true}""")
            assertThat(marked.statusCode()).isEqualTo(200)
            assertThat(webRequest("$path/$first", write, """{"read":true}""").body()).isEqualTo(marked.body())
            val unreadItems = mapper.readTree(webRequest("$path?unreadOnly=true", read).body()).path("items")
            assertThat(unreadItems.size()).isEqualTo(1)

            assertReplay(first, second, streamToken(user, 4))
            assertThat(webRequest("$path/unread-count", otherRead).body()).isEqualTo("""{"count":0}""")
        }

        @Test
        @Timeout(40)
        fun `live stream sends a heartbeat and a new event before the token expires`() {
            val user = "01a22161-fe80-7000-8000-00000000a805"
            val token = token(scope = "notification:read", client = "web-bff", subject = user, expiresInSeconds = 12)
            val request = webBuilder("/api/v1/notification-stream", token).build()
            val response = http.send(request, HttpResponse.BodyHandlers.ofLines())
            assertThat(response.statusCode()).isEqualTo(200)
            response.body().use { lines ->
                val iterator = lines.iterator()
                assertThat(iterator.next()).isEqualTo(": ping")
                sendBadge(user, "01a22161-fe80-7000-8000-00000000a815")
                val remaining = iterator.asSequence().toList()
                assertThat(remaining).contains("event:notification.created")
                assertThat(remaining.any { it.startsWith("data:") && "BADGE_AWARDED" in it }).isTrue()
            }
        }

        @Test
        @Timeout(35)
        fun `stream limits return a problem and expired streams free capacity`() {
            val first = streamToken("01a22161-fe80-7000-8000-00000000a830", 10)
            val second = streamToken("01a22161-fe80-7000-8000-00000000a831", 10)
            val thirdUser = "01a22161-fe80-7000-8000-00000000a832"
            val path = "/api/v1/notification-stream"
            val missing = streamRequest(path, first).header("Last-Event-ID", "01a22161-fe80-7000-8000-00000000a839")
            val invalid = http.send(missing.build(), HttpResponse.BodyHandlers.ofString())
            assertProblem(invalid, 400, "VALIDATION_FAILED")
            withStream(path, first) {
                assertStreamLimited(path, first)
                withStream(path, second) {
                    assertStreamLimited(path, streamToken(thirdUser, 4))
                    await().atMost(Duration.ofSeconds(15)).until {
                        val request = streamRequest(path, streamToken(thirdUser, 4)).build()
                        http.send(request, HttpResponse.BodyHandlers.ofString()).statusCode() == 200
                    }
                }
            }
        }

        @Test
        @Timeout(45)
        fun `client disconnect frees exactly one stream slot before the token expires`() {
            val user = "01a22161-fe80-7000-8000-00000000a833"
            val other = "01a22161-fe80-7000-8000-00000000a834"
            val third = "01a22161-fe80-7000-8000-00000000a835"
            val path = "/api/v1/notification-stream"
            val token = streamToken(user, 60)
            val expiresAt =
                SignedJWT
                    .parse(token)
                    .jwtClaimsSet
                    .expirationTime
                    .toInstant()

            Socket().use { client ->
                client.connect(InetSocketAddress("127.0.0.1", port), 5000)
                client.soTimeout = 5000
                client.setSoLinger(true, 0) // Reset the TCP connection when the client closes.
                val request =
                    "GET $path HTTP/1.1\r\nHost: 127.0.0.1:$port\r\n" +
                        "Authorization: Bearer $token\r\nAccept: text/event-stream\r\n\r\n"
                client.getOutputStream().write(request.toByteArray(Charsets.US_ASCII))
                val reader = client.getInputStream().bufferedReader(Charsets.US_ASCII)
                assertThat(reader.readLine()).startsWith("HTTP/1.1 200 ")
                assertThat(generateSequence(reader::readLine).any { it == ": ping" }).isTrue()
                assertStreamLimited(path, token)
            }

            // The next heartbeat exposes the reset even when the user receives no events.
            val replacement =
                checkNotNull(
                    await().atMost(Duration.ofSeconds(25)).until(
                        {
                            val request = streamRequest(path, streamToken(user, 8)).build()
                            val response = http.send(request, HttpResponse.BodyHandlers.ofLines())
                            if (response.statusCode() == 200) {
                                response.body()
                            } else {
                                response.body().close()
                                assertThat(response.statusCode()).isEqualTo(429)
                                null
                            }
                        },
                        { it != null },
                    ),
                )
            replacement.use { lines ->
                assertThat(Instant.now()).isBefore(expiresAt)
                val iterator = lines.iterator()
                assertThat(iterator.next()).isEqualTo(": ping")
                assertStreamLimited(path, token)
                val request = streamRequest(path, streamToken(other, 4)).build()
                val second = http.send(request, HttpResponse.BodyHandlers.ofLines())
                second.body().use { otherLines ->
                    assertThat(second.statusCode()).isEqualTo(200)
                    val otherIterator = otherLines.iterator()
                    assertThat(otherIterator.next()).isEqualTo(": ping")
                    assertStreamLimited(path, streamToken(third, 4))
                    otherIterator.forEachRemaining { }
                }
                iterator.forEachRemaining { }
            }
        }

        private fun streamToken(
            user: String,
            expiresInSeconds: Long,
        ) = token(scope = "notification:read", client = "web-bff", subject = user, expiresInSeconds = expiresInSeconds)

        private fun streamRequest(
            path: String,
            token: String,
        ) = webBuilder(path, token).header("Accept", "text/event-stream")

        private fun withStream(
            path: String,
            token: String,
            check: () -> Unit,
        ) {
            val response = http.send(streamRequest(path, token).build(), HttpResponse.BodyHandlers.ofLines())
            response.body().use {
                assertThat(response.statusCode()).isEqualTo(200)
                check()
            }
        }

        private fun assertStreamLimited(
            path: String,
            token: String,
        ) {
            val response = http.send(streamRequest(path, token).build(), HttpResponse.BodyHandlers.ofString())
            assertProblem(response, 429, "NOTIFICATION_STREAM_LIMIT_EXCEEDED")
        }

        @Test
        fun `invalid domain envelope is reported with the event ID instead of the aggregate ID`() {
            val eventId = "01a22161-fe80-7000-8000-00000000a816"
            val user = "01a22161-fe80-7000-8000-00000000a806"
            val sent = sendBadge(user, eventId, specVersion = "0.3")
            val failure = badgeFailure(sent)
            assertThat(failure.path("eventId").asString()).isEqualTo(eventId)
            assertThat(failure.path("topic").asString()).isEqualTo("badge.award.events")
        }

        @Test
        fun `badge event from reward service is rejected as invalid and creates no notification`() {
            val user = "01a22161-fe80-7000-8000-00000000a808"
            val eventId = "01a22161-fe80-7000-8000-00000000a822"
            val sent = sendBadge(user, eventId, source = "/reward-service")
            val failure = badgeFailure(sent)
            assertThat(failure.path("eventId").asString()).isEqualTo(eventId)
            assertThat(failure.path("reason").asString()).isEqualTo("INVALID_EVENT")
            val read = token(scope = "notification:read", client = "web-bff", subject = user)
            val response = webRequest("/api/v1/notifications", read)
            assertThat(response.statusCode()).isEqualTo(200)
            val items = mapper.readTree(response.body()).path("items")
            assertThat(items.isArray).isTrue()
            assertThat(items).isEmpty()
        }

        private fun badgeFailure(sent: org.apache.kafka.clients.producer.RecordMetadata): JsonNode {
            val deadLetter =
                readRecord(DLT) {
                    pointsTo(it, sent.partition(), sent.offset()) &&
                        mapper.readTree(it.value()).path("topic").asString() == sent.topic()
                }
            return mapper.readTree(deadLetter.value())
        }

        @Test
        fun `challenge and level contracts produce matching notification parameters`() {
            val topics =
                mapOf(
                    "challenge-completed.json" to "challenge.participation.events",
                    "level-increased.json" to "reward.level.events",
                )
            topics.forEach { (fixture, topic) ->
                val event = checkNotNull(javaClass.getResource("/web-notification/$fixture")).readText()
                val key = mapper.readTree(event).path("partitionkey").asString()
                val record =
                    org.apache.kafka.clients.producer
                        .ProducerRecord(topic, key, event)
                record.headers().add("content-type", "application/cloudevents+json; charset=UTF-8".toByteArray())
                producer.send(record).get(10, TimeUnit.SECONDS)
            }
            val user = "01a22161-fe80-7000-8000-00000000a001"
            val read = token(scope = "notification:read", client = "web-bff", subject = user)
            await().atMost(Duration.ofSeconds(30)).untilAsserted {
                val items = mapper.readTree(webRequest("/api/v1/notifications", read).body()).path("items")
                val byCategory = items.associateBy { it.path("category").asString() }
                val challenge = byCategory["CHALLENGE_COMPLETED"]?.path("params")
                assertThat(challenge?.path("challengeId")?.asString()).isEqualTo("01a22161-fe80-7000-8000-00000000c001")
                val level = byCategory["LEVEL_INCREASED"]?.path("params")
                assertThat(level?.path("newLevel")?.asInt()).isEqualTo(2)
            }
        }

        @Test
        fun `level events with reversed or equal levels go to the DLT and create no notification`() {
            val user = "01a22161-fe80-7000-8000-00000000a807"
            val cases = listOf("a817" to (3 to 2), "a818" to (2 to 2), "a819" to (1 to 2))
            val sent =
                cases.map { (suffix, levels) ->
                    levelRecord(user, "01a22161-fe80-7000-8000-00000000$suffix", levels.first, levels.second)
                }
            sent.take(2).forEach { record ->
                readRecord(DLT) {
                    pointsTo(it, record.partition(), record.offset()) &&
                        mapper.readTree(it.value()).path("topic").asString() == record.topic()
                }
            }
            val read = token(scope = "notification:read", client = "web-bff", subject = user)
            await().atMost(Duration.ofSeconds(30)).untilAsserted {
                val items = mapper.readTree(webRequest("/api/v1/notifications", read).body()).path("items")
                assertThat(items).hasSize(1)
                assertThat(items[0].path("params").path("newLevel").asInt()).isEqualTo(2)
            }
        }

        private fun levelRecord(
            user: String,
            eventId: String,
            previous: Int,
            new: Int,
        ): org.apache.kafka.clients.producer.RecordMetadata {
            val fixture = checkNotNull(javaClass.getResource("/web-notification/level-increased.json")).readText()
            val event = mapper.readTree(fixture) as tools.jackson.databind.node.ObjectNode
            event.put("id", eventId)
            event.put("subject", "user-level/$user")
            event.put("partitionkey", user)
            val data = event.path("data") as tools.jackson.databind.node.ObjectNode
            data.put("userId", user)
            data.put("previousLevel", previous)
            data.put("newLevel", new)
            val record =
                org.apache.kafka.clients.producer
                    .ProducerRecord("reward.level.events", user, mapper.writeValueAsString(event))
            record.headers().add("content-type", "application/cloudevents+json; charset=UTF-8".toByteArray())
            return producer.send(record).get(10, TimeUnit.SECONDS).recordMetadata
        }

        @Test
        fun `read patch rejects an uppercase ID and an unsupported content type`() {
            val user = "01a22161-fe80-7000-8000-00000000a805"
            val write = token(scope = "notification:write", client = "web-bff", subject = user)
            val path = "/api/v1/notifications/$user"
            val uppercase = "/api/v1/notifications/${user.uppercase()}"
            assertProblem(webRequest(uppercase, write, """{"read":true}"""), 400, "VALIDATION_FAILED")
            val request =
                webBuilder(path, write)
                    .header("Content-Type", "text/plain")
                    .method("PATCH", HttpRequest.BodyPublishers.ofString("""{"read":true}"""))
                    .build()
            assertProblem(http.send(request, HttpResponse.BodyHandlers.ofString()), 415, "UNSUPPORTED_MEDIA_TYPE")
        }

        private fun assertReplay(
            first: String,
            second: String,
            read: String,
        ) {
            val reconnect =
                webBuilder("/api/v1/notification-stream", read)
                    .header("Last-Event-ID", first)
                    .build()
            val stream = http.send(reconnect, HttpResponse.BodyHandlers.ofString())
            assertThat(stream.statusCode()).isEqualTo(200)
            assertThat(stream.body().lines()).startsWith("id:$second", "event:notification.created")
        }

        private fun webRequest(
            path: String,
            token: String?,
            patch: String? = null,
        ): HttpResponse<String> {
            val request = webBuilder(path, token)
            if (patch != null) {
                request.header("Content-Type", "application/merge-patch+json")
                request.method("PATCH", HttpRequest.BodyPublishers.ofString(patch))
            }
            return http.send(request.build(), HttpResponse.BodyHandlers.ofString())
        }

        private fun webBuilder(
            path: String,
            token: String?,
        ): HttpRequest.Builder =
            HttpRequest
                .newBuilder(URI("http://127.0.0.1:$port$path"))
                .timeout(Duration.ofSeconds(10))
                .apply { if (token != null) header("Authorization", "Bearer $token") }

        private fun sendBadge(
            user: String,
            id: String,
            specVersion: String = "1.0",
            source: String = "/badge-service",
        ): org.apache.kafka.clients.producer.RecordMetadata {
            val award = "01a22161-fe80-7000-8000-00000000a820"
            val event =
                """
                {
                  "specversion": "$specVersion",
                  "id": "$id",
                  "source": "$source",
                  "type": "badge.award.granted.v1",
                  "subject": "award/$award",
                  "time": "2026-11-28T10:00:03Z",
                  "datacontenttype": "application/json",
                  "dataschema": "urn:team-jegl:contracts:badge-service:event:badge.award.granted.v1",
                  "partitionkey": "$award",
                  "data": {
                    "awardId": "$award",
                    "badgeId": "01a22161-fe80-7000-8000-00000000a821",
                    "userId": "$user",
                    "tier": null,
                    "badgeVisibility": "PUBLIC",
                    "awardSequence": 1,
                    "source": {"type": "ADMIN_MANUAL", "id": null},
                    "grantedAt": "2026-11-28T10:00:03Z"
                  }
                }
                """.trimIndent()
            val record =
                org.apache.kafka.clients.producer
                    .ProducerRecord("badge.award.events", award, event)
            record.headers().add("content-type", "application/cloudevents+json; charset=UTF-8".toByteArray())
            return producer.send(record).get(10, TimeUnit.SECONDS).recordMetadata
        }
    }

    @Test
    fun `unfinished attempts remain blocked after worker recreation`() {
        val id = UUID.fromString("01a22161-fe80-7000-8000-00000000a002")
        assertThat(JdbcDeliveryInbox(jdbc, 3).claim(id)).isEqualTo(Claim.ACQUIRED)
        assertThat(JdbcDeliveryInbox(jdbc, 3).claim(id)).isEqualTo(Claim.UNAVAILABLE)
    }

    @Test
    fun `retry delay survives restart and exhausted definite failure is stored`() {
        val id = UUID.fromString("01a22161-fe80-7000-8000-00000000a003")
        val inbox = JdbcDeliveryInbox(jdbc, 2)
        assertThat(inbox.claim(id)).isEqualTo(Claim.ACQUIRED)
        val delay = Duration.ofMinutes(3)
        assertThat(inbox.retry(id, RetryableDelivery(Reason.RATE_LIMITED, delay))).isEqualTo(delay)
        val restarted = JdbcDeliveryInbox(jdbc, 2)
        val deferred = assertThrows<DeferredDelivery> { restarted.claim(id) }
        assertThat(deferred.delay).isBetween(Duration.ofMinutes(2), delay)
        jdbc
            .sql("UPDATE delivery_inbox SET next_attempt_at = now() WHERE event_id = :id")
            .param("id", id)
            .update()
        assertThat(restarted.claim(id)).isEqualTo(Claim.ACQUIRED)
        val failure = assertThrows<TerminalDelivery> { restarted.retry(id, RetryableDelivery(Reason.RATE_LIMITED)) }
        assertThat(failure.reason).isEqualTo(Reason.RETRY_EXHAUSTED)
        assertThat(state(id.toString())).isEqualTo("FAILED")
    }

    @Test
    fun `prior uncertain acceptance survives a later known rejection`() {
        val id = UUID.fromString("01a22161-fe80-7000-8000-00000000a005")
        val inbox = JdbcDeliveryInbox(jdbc, 3, 1)
        assertThat(inbox.claim(id)).isEqualTo(Claim.ACQUIRED)
        inbox.retry(id, RetryableDelivery(Reason.ACCEPTANCE_UNKNOWN))
        await().atMost(Duration.ofSeconds(3)).untilAsserted {
            assertThat(inbox.claim(id)).isEqualTo(Claim.ACQUIRED)
        }
        assertThat(inbox.failed(id, Reason.PROVIDER_REJECTED)).isEqualTo(Reason.ACCEPTANCE_UNKNOWN)
        assertThat(state(id.toString())).isEqualTo("SENDING")
        inbox.sent(id, "mock-provider-id")
        assertThat(requestReceipt(id)).isEqualTo("mock-provider-id")
    }

    @Test
    fun `authentication failures preserve the encrypted request and retry after credentials recover`() {
        val id = recoveryRequest("01a22161-fe80-7000-8000-00000000a006")
        val credentialsReady = AtomicBoolean()
        doAnswer {
            if (!credentialsReady.get()) throw RetryableDelivery(Reason.PROVIDER_CONFIGURATION)
            "mock-provider-id"
        }.`when`(provider).send(eq(id) ?: id, any(Email::class.java) ?: Email("", "", ""))
        publishRecoveryRequest(id)
        awaitRecovery(id)
        credentialsReady.set(true)
        retryNow(id)
        awaitSent(id)
    }

    @Test
    fun `wrong key preserves ciphertext and restored key delivers through the outbox`() {
        val id = recoveryRequest("01a22161-fe80-7000-8000-00000000a009")
        val keyRestored = AtomicBoolean()
        val wrongKey = EmailPayloadCrypto(mapper, ByteArray(32) { 42 })
        doAnswer { invocation ->
            if (keyRestored.get()) invocation.callRealMethod() else wrongKey.email(id, invocation.getArgument(1))
        }.`when`(crypto).email(eq(id) ?: id, any(ByteArray::class.java))
        doAnswer { "mock-provider-id" }.`when`(provider).send(eq(id) ?: id, any(Email::class.java) ?: Email("", "", ""))
        publishRecoveryRequest(id)
        awaitRecovery(id)
        val subsequent = producer.send(TOPIC, 0, null, "{}").get(10, TimeUnit.SECONDS).recordMetadata
        readRecord(DLT) { pointsTo(it, subsequent.partition(), subsequent.offset()) }
        keyRestored.set(true)
        retryNow(id)
        awaitSent(id)
    }

    @Test
    fun `outbox awaits the recovery deadline and recovery backoff doubles up to fifteen minutes`() {
        val id = UUID.fromString("01a22161-fe80-7000-8000-00000000a011")
        insertRequest(id)
        val inbox = JdbcDeliveryInbox(jdbc, 1, 120_000)
        val failure = RetryableDelivery(Reason.PROVIDER_CONFIGURATION)
        for (seconds in listOf(120L, 240L, 480L, 900L, 900L)) {
            assertThat(inbox.claim(id)).isEqualTo(Claim.ACQUIRED)
            val scheduled = assertThrows<DeferredDelivery> { inbox.retry(id, failure) }
            assertThat(scheduled.delay).isEqualTo(Duration.ofSeconds(seconds))
            outbox.publish()
            assertThat(requestField(id.toString(), "published_at IS NULL")).isTrue()
            makeRecoveryDueWithoutPublishing(id)
        }
    }

    private fun makeRecoveryDueWithoutPublishing(id: UUID) {
        jdbc.sql("UPDATE email_request SET published_at = now() WHERE delivery_id = :id").param("id", id).update()
        retryNow(id)
    }

    @Test
    fun `recovery stops at 23 hours from request creation or at link expiry`() {
        assertRecoveryExpires(
            Reason.PROVIDER_CONFIGURATION,
            "created_at = now() - interval '23 hours'",
            Reason.RETRY_EXHAUSTED,
        )
        assertRecoveryExpires(Reason.PAYLOAD_DECRYPTION, "created_at = now() - interval '23 hours'", Reason.EXPIRED)
        assertRecoveryExpires(Reason.PAYLOAD_DECRYPTION, "expires_at = now() - interval '1 second'", Reason.EXPIRED)
    }

    @Test
    fun `authentication recovery honors the deadline after uncertain acceptance`() {
        val id = UUID.fromString("01a22161-fe80-7000-8000-00000000a010")
        insertRequest(id)
        val inbox = JdbcDeliveryInbox(jdbc, 3)
        assertThat(inbox.claim(id)).isEqualTo(Claim.ACQUIRED)
        inbox.retry(id, RetryableDelivery(Reason.ACCEPTANCE_UNKNOWN))
        retryNow(id)
        assertThat(inbox.claim(id)).isEqualTo(Claim.ACQUIRED)
        val deferred =
            assertThrows<DeferredDelivery> { inbox.retry(id, RetryableDelivery(Reason.PROVIDER_CONFIGURATION)) }
        assertThat(deferred.viaOutbox).isTrue()
        jdbc
            .sql(
                """
                UPDATE email_request SET created_at = now() - interval '23 hours', published_at = now()
                WHERE delivery_id = :id
                """.trimIndent(),
            ).param("id", id)
            .update()
        assertThat(inbox.claim(id)).isEqualTo(Claim.UNAVAILABLE)
        assertThat(state(id.toString())).isEqualTo("SENDING")
    }

    private fun assertRecoveryExpires(
        failure: Reason,
        expire: String,
        expected: Reason,
    ) {
        val id = UUID.randomUUID()
        insertRequest(id)
        val inbox = JdbcDeliveryInbox(jdbc, 1)
        assertThat(inbox.claim(id)).isEqualTo(Claim.ACQUIRED)
        jdbc.sql("UPDATE email_request SET $expire WHERE delivery_id = :id").param("id", id).update()
        val terminal = assertThrows<TerminalDelivery> { inbox.retry(id, RetryableDelivery(failure)) }
        assertThat(terminal.reason).isEqualTo(expected)
        assertThat(state(id.toString())).isEqualTo("FAILED")
        assertThat(requestField(id.toString(), "encrypted_payload IS NULL")).isTrue()
    }

    private fun recoveryRequest(key: String): UUID {
        val id = UUID.fromString(key)
        val input = EmailInput.parse(mapper.readTree(requestBody("recovery@example.test")))
        insertRequest(id, crypto.encrypt(id, input))
        return id
    }

    private fun publishRecoveryRequest(id: UUID) {
        producer.send(TOPIC, 0, id.toString(), """{"deliveryId":"$id"}""").get(10, TimeUnit.SECONDS)
    }

    private fun awaitRecovery(id: UUID) {
        await().atMost(Duration.ofSeconds(20)).untilAsserted {
            assertThat(state(id.toString())).isEqualTo("READY")
            assertThat(requestField(id.toString(), "encrypted_payload IS NOT NULL AND published_at IS NULL")).isTrue()
        }
    }

    private fun retryNow(id: UUID) {
        jdbc.sql("UPDATE delivery_inbox SET next_attempt_at = now() WHERE event_id = :id").param("id", id).update()
    }

    private fun awaitSent(id: UUID) {
        await().atMost(Duration.ofSeconds(20)).untilAsserted {
            assertThat(state(id.toString())).isEqualTo("SENT")
            assertThat(requestReceipt(id)).isEqualTo("mock-provider-id")
            assertThat(requestField(id.toString(), "encrypted_payload IS NULL")).isTrue()
        }
    }

    @Test
    fun `unreadable ciphertext is dead lettered and the same partition advances`() {
        val id = UUID.fromString("01a22161-fe80-7000-8000-00000000a007")
        insertRequest(id)
        val sent =
            producer
                .send(TOPIC, id.toString(), """{"deliveryId":"$id"}""")
                .get(10, TimeUnit.SECONDS)
                .recordMetadata
        val subsequent = producer.send(TOPIC, sent.partition(), null, "{}").get(10, TimeUnit.SECONDS).recordMetadata
        val pointer = mapper.readTree(readRecord(DLT) { it.key() == id.toString() }.value())
        assertThat(pointer.path("reason").asString()).isEqualTo("PAYLOAD_UNAVAILABLE")
        assertThat(pointer.propertyNames())
            .containsExactlyInAnyOrder("topic", "partition", "offset", "eventId", "reason")
        assertThat(state(id.toString())).isEqualTo("FAILED")
        readRecord(DLT) { pointsTo(it, subsequent.partition(), subsequent.offset()) }
    }

    private fun pointsTo(
        record: ConsumerRecord<String, String>,
        partition: Int,
        offset: Long,
    ): Boolean {
        val pointer = mapper.readTree(record.value())
        return pointer.path("partition").asInt() == partition && pointer.path("offset").asLong() == offset
    }

    @Test
    fun `a second partition advances during a retry delay`() {
        val id = UUID.fromString("01a22161-fe80-7000-8000-00000000a008")
        val inbox = JdbcDeliveryInbox(jdbc, 3)
        assertThat(inbox.claim(id)).isEqualTo(Claim.ACQUIRED)
        inbox.retry(id, RetryableDelivery(Reason.RATE_LIMITED, Duration.ofMinutes(2)))
        val container = listeners.listenerContainers.single { it.groupId == "test-notification" }
        val blocked = TopicPartition(TOPIC, 0)

        try {
            producer.send(TOPIC, 0, id.toString(), """{"deliveryId":"$id"}""").get(10, TimeUnit.SECONDS)
            await().atMost(Duration.ofSeconds(15)).until { container.isPartitionPaused(blocked) }
            val other = producer.send(TOPIC, 1, null, "{}").get(10, TimeUnit.SECONDS).recordMetadata
            readRecord(DLT) { pointsTo(it, other.partition(), other.offset()) }
            assertThat(container.isPartitionPaused(blocked)).isTrue()
        } finally {
            jdbc
                .sql("UPDATE delivery_inbox SET next_attempt_at = now() WHERE event_id = :id")
                .param("id", id)
                .update()
            container.resumePartition(blocked)
        }
    }

    private fun insertRequest(
        id: UUID,
        encrypted: ByteArray = byteArrayOf(1),
    ) {
        jdbc
            .sql(
                """
                INSERT INTO email_request (delivery_id, client_id, idempotency_key, request_mac, encrypted_payload, published_at)
                VALUES (:id, 'test', :id, :bytes, :encrypted, now())
                """.trimIndent(),
            ).param("id", id)
            .param("bytes", byteArrayOf(1))
            .param("encrypted", encrypted)
            .update()
    }

    @Test
    fun `final failure removes payload and DLT identifies the accepted request`() {
        val expired = requestBody("recipient@example.test").replace(expiry.toString(), Instant.EPOCH.toString())
        val response = accept(expired, token(), idempotencyKey = "01a22161-fe80-7000-8000-00000000a004")
        assertThat(response.statusCode()).isEqualTo(202)
        val id = mapper.readTree(response.body()).path("deliveryId").asString()
        val pointer = mapper.readTree(readRecord(DLT) { it.key() == id }.value())
        assertThat(pointer.path("eventId").asString()).isEqualTo(id)
        assertThat(pointer.path("reason").asString()).isEqualTo("EXPIRED")
        assertThat(state(id)).isEqualTo("FAILED")
        assertThat(requestField(id, "encrypted_payload IS NULL")).isTrue()
    }

    private fun accept(
        body: String,
        token: String?,
        idempotencyKey: String = KEY_ID,
    ): HttpResponse<String> {
        val request =
            HttpRequest
                .newBuilder(URI.create("http://127.0.0.1:$port/api/v1/emails"))
                .timeout(Duration.ofSeconds(10))
                .header("Content-Type", "application/json")
                .header("Idempotency-Key", idempotencyKey)
                .POST(HttpRequest.BodyPublishers.ofString(body))
        token?.let { request.header("Authorization", "Bearer $it") }
        return http.send(request.build(), HttpResponse.BodyHandlers.ofString())
    }

    private fun assertProblem(
        response: HttpResponse<String>,
        status: Int,
        code: String,
    ) {
        assertThat(response.statusCode()).isEqualTo(status)
        assertThat(response.headers().firstValue("Content-Type")).hasValue("application/problem+json")
        val problem = mapper.readTree(response.body())
        assertThat(problem.path("code").asString()).isEqualTo(code)
        assertThat(problem.path("instance").asString()).isEqualTo(response.request().uri().rawPath)
        assertThat(problem.path("traceId").asString()).matches("[0-9a-f]{32}")
    }

    private fun requestBody(recipient: String): String =
        """
        {
          "userId":"01a22161-fe80-7000-8000-00000000a001",
          "recipient":"$recipient",
          "template":"EMAIL_VERIFICATION",
          "locale":"ko-KR",
          "params":{"actionUrl":"https://auth.example.test/verify?token=example","expiresAt":"$expiry"}
        }
        """.trimIndent()

    private fun state(id: String): String =
        jdbc
            .sql("SELECT state FROM delivery_inbox WHERE event_id = :id")
            .param("id", UUID.fromString(id))
            .query(String::class.java)
            .optional()
            .orElse("pending")

    private fun requestReceipt(id: UUID): String =
        jdbc
            .sql("SELECT provider_id FROM delivery_inbox WHERE event_id = :id")
            .param("id", id)
            .query(String::class.java)
            .single()

    private fun requestField(
        id: String,
        field: String,
    ): Boolean =
        jdbc
            .sql("SELECT $field FROM email_request WHERE delivery_id = :id")
            .param("id", UUID.fromString(id))
            .query(Boolean::class.javaObjectType)
            .single()

    private fun readRecord(
        topic: String,
        predicate: (ConsumerRecord<String, String>) -> Boolean = { true },
    ): ConsumerRecord<String, String> {
        val props =
            mapOf(
                "bootstrap.servers" to kafka.bootstrapServers,
                "group.id" to "verify-${UUID.randomUUID()}",
                "auto.offset.reset" to "earliest",
            )
        KafkaConsumer(props, StringDeserializer(), StringDeserializer()).use { consumer ->
            consumer.subscribe(listOf(topic))
            return checkNotNull(
                await().atMost(Duration.ofSeconds(30)).until(
                    { consumer.poll(Duration.ofMillis(250)).firstOrNull(predicate) },
                    { it != null },
                ),
            )
        }
    }

    private fun mailCount(): Int {
        val endpoint = URI.create("http://${mailpit.host}:${mailpit.getMappedPort(8025)}/api/v1/messages")
        val request = HttpRequest.newBuilder(endpoint).timeout(Duration.ofSeconds(3)).build()
        val response = http.send(request, HttpResponse.BodyHandlers.ofString())
        return mapper.readTree(response.body()).path("total").asInt()
    }

    private fun token(
        audience: String = "notification-service",
        scope: String = "notification.email:send",
        client: String = "svc-auth-service",
        subject: String = client,
        expiresInSeconds: Long = 600,
    ): String {
        val header =
            JWSHeader
                .Builder(JWSAlgorithm.RS256)
                .keyID(signingKey.keyID)
                .type(accessTokenType)
                .build()
        val claims =
            JWTClaimsSet
                .Builder()
                .issuer(issuerUrl())
                .subject(subject)
                .audience(audience)
                .issueTime(Date())
                .expirationTime(Date.from(Instant.now().plusSeconds(expiresInSeconds)))
                .jwtID(UUID.randomUUID().toString())
                .claim("client_id", client)
                .claim("scope", scope)
                .build()
        return SignedJWT(header, claims).apply { sign(RSASSASigner(signingKey)) }.serialize()
    }

    companion object {
        private const val KEY_ID = "01a22161-fe80-7000-8000-00000000a001"
        private const val TOPIC = "test.email.deliveries"
        private const val DLT = "test.email.failures"
        private val accessTokenType = JOSEObjectType("at+jwt")
        private val expiry = Instant.now().plusSeconds(600)
        private val payloadKey = ByteArray(32) { it.toByte() }
        private val signingKey = RSAKeyGenerator(2048).keyID("test-issuer").generate()
        private val issuer = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
        private val kafka =
            KafkaContainer(DockerImageName.parse("apache/kafka-native:4.0.0")).withEnv("KAFKA_NUM_PARTITIONS", "3")
        private val postgres = PostgreSQLContainer("postgres:17.6-alpine")
        private val mailpit =
            GenericContainer<Nothing>(DockerImageName.parse("axllent/mailpit:v1.27.11")).apply {
                setExposedPorts(listOf(1025, 8025))
            }

        private fun issuerUrl(): String = "http://127.0.0.1:${issuer.address.port}"

        @JvmStatic
        @DynamicPropertySource
        fun configure(registry: DynamicPropertyRegistry) {
            Startables.deepStart(kafka, postgres, mailpit).get(120, TimeUnit.SECONDS)
            issuer.createContext("/jwks") { exchange ->
                exchange.use {
                    val jwks = JWKSet(signingKey.toPublicJWK()).toString().toByteArray()
                    exchange.responseHeaders.set("Content-Type", "application/json")
                    exchange.sendResponseHeaders(200, jwks.size.toLong())
                    exchange.responseBody.write(jwks)
                }
            }
            issuer.start()
            registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers)
            registry.add("spring.datasource.url", postgres::getJdbcUrl)
            registry.add("spring.datasource.username", postgres::getUsername)
            registry.add("spring.datasource.password", postgres::getPassword)
            registry.add("spring.mail.host", mailpit::getHost)
            registry.add("spring.mail.port") { mailpit.getMappedPort(1025) }
            registry.add("notification.provider") { "smtp" }
            registry.add("notification.from") { "sender@example.test" }
            registry.add("notification.delivery-topic") { TOPIC }
            registry.add("notification.dlt-topic") { DLT }
            registry.add("notification.consumer-group") { "test-notification" }
            registry.add("notification.sse.max-per-user") { 1 }
            registry.add("notification.sse.max-per-instance") { 2 }
            registry.add("notification.payload-key") { Base64.getEncoder().encodeToString(payloadKey) }
            registry.add("notification.jwt.issuer", ::issuerUrl)
            registry.add("notification.jwt.jwks") { "${issuerUrl()}/jwks" }
        }

        @JvmStatic
        @AfterAll
        fun stopContainers() {
            issuer.stop(0)
            listOf(mailpit, postgres, kafka).forEach { it.stop() }
        }
    }
}
