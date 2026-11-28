package com.teamjegl.notification

import com.teamjegl.notification.adapter.JdbcDeliveryInbox
import com.teamjegl.notification.application.Claim
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.serialization.StringDeserializer
import org.assertj.core.api.Assertions.assertThat
import org.awaitility.Awaitility.await
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.testcontainers.containers.GenericContainer
import org.testcontainers.kafka.KafkaContainer
import org.testcontainers.lifecycle.Startables
import org.testcontainers.postgresql.PostgreSQLContainer
import org.testcontainers.utility.DockerImageName
import tools.jackson.databind.json.JsonMapper
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration
import java.time.Instant
import java.util.Base64
import java.util.UUID
import java.util.concurrent.TimeUnit
import javax.crypto.Cipher
import javax.crypto.spec.GCMParameterSpec
import javax.crypto.spec.SecretKeySpec

@SpringBootTest
class DeliveryIntegrationTest {
    @Autowired
    private lateinit var producer: KafkaTemplate<String, String>

    @Autowired
    private lateinit var jdbc: JdbcClient

    @Autowired
    private lateinit var mapper: JsonMapper

    @Test
    fun `Kafka sends through Mailpit and preserves the deduplication state`() {
        val record = record()
        producer.send(record).get(10, TimeUnit.SECONDS)
        await().atMost(Duration.ofSeconds(30)).untilAsserted {
            assertThat(state(EVENT_ID)).isEqualTo("SENT")
            assertThat(mailCount()).isEqualTo(1)
        }
        assertThat(JdbcDeliveryInbox(jdbc, 3).claim(UUID.fromString(EVENT_ID))).isEqualTo(Claim.SENT)

        val duplicate = producer.send(record).get(10, TimeUnit.SECONDS).recordMetadata
        val malformed = producer.send(TOPIC, duplicate.partition(), null, "invalid mail data").get(10, TimeUnit.SECONDS)
        assertThat(awaitDlt()).isEqualTo(
            """{"partition":${duplicate.partition()},"offset":${malformed.recordMetadata.offset()}}""",
        )
        assertThat(mailCount()).isEqualTo(1)
    }

    @Test
    fun `a restarted worker cannot claim an unfinished attempt`() {
        val id = UUID.fromString("01a22161-fe80-7000-8000-00000000a002")
        assertThat(JdbcDeliveryInbox(jdbc, 3).claim(id)).isEqualTo(Claim.ACQUIRED)
        assertThat(JdbcDeliveryInbox(jdbc, 3).claim(id)).isEqualTo(Claim.UNAVAILABLE)
    }

    @Test
    fun `transient failures have a persistent attempt limit`() {
        val id = UUID.fromString("01a22161-fe80-7000-8000-00000000a003")
        repeat(2) {
            val inbox = JdbcDeliveryInbox(jdbc, 2)
            assertThat(inbox.claim(id)).isEqualTo(Claim.ACQUIRED)
            inbox.retry(id)
        }
        assertThat(JdbcDeliveryInbox(jdbc, 2).claim(id)).isEqualTo(Claim.UNAVAILABLE)
    }

    @Test
    fun `a retry cannot outlive the provider idempotency window`() {
        val id = UUID.fromString("01a22161-fe80-7000-8000-00000000a004")
        val inbox = JdbcDeliveryInbox(jdbc, 3)
        assertThat(inbox.claim(id)).isEqualTo(Claim.ACQUIRED)
        inbox.retry(id)
        jdbc
            .sql("UPDATE delivery_inbox SET created_at = now() - interval '24 hours' WHERE event_id = :id")
            .param("id", id)
            .update()
        assertThat(inbox.claim(id)).isEqualTo(Claim.UNAVAILABLE)
    }

    private fun state(id: String): String? =
        jdbc
            .sql("SELECT state FROM delivery_inbox WHERE event_id = :id")
            .param("id", UUID.fromString(id))
            .query(String::class.java)
            .optional()
            .orElse(null)

    private fun awaitDlt(): String {
        val props =
            mapOf(
                "bootstrap.servers" to kafka.bootstrapServers,
                "group.id" to "verify-dlt",
                "auto.offset.reset" to "earliest",
            )
        KafkaConsumer(props, StringDeserializer(), StringDeserializer()).use { consumer ->
            consumer.subscribe(listOf(DLT))
            var value: String? = null
            await().atMost(Duration.ofSeconds(30)).until {
                value = consumer.poll(Duration.ofMillis(250)).firstOrNull()?.value()
                value != null
            }
            return checkNotNull(value)
        }
    }

    private fun mailCount(): Int {
        val endpoint = URI.create("http://${mailpit.host}:${mailpit.getMappedPort(8025)}/api/v1/messages")
        val request = HttpRequest.newBuilder(endpoint).timeout(Duration.ofSeconds(3)).build()
        val response = HttpClient.newHttpClient().send(request, HttpResponse.BodyHandlers.ofString())
        return mapper.readTree(response.body()).path("total").asInt()
    }

    private fun record(): ProducerRecord<String, String> {
        val payload =
            mapper.writeValueAsBytes(
                mapOf(
                    "recipient" to "recipient@example.test",
                    "subject" to "Verification",
                    "text" to "Verify your test address.",
                    "expiresAt" to Instant.now().plusSeconds(600).toString(),
                ),
            )
        val nonce = ByteArray(12)
        val cipher = Cipher.getInstance("AES/GCM/NoPadding")
        cipher.init(Cipher.ENCRYPT_MODE, SecretKeySpec(KEY, "AES"), GCMParameterSpec(128, nonce))
        cipher.updateAAD(EVENT_ID.toByteArray(Charsets.UTF_8))
        val data =
            mapOf(
                "nonce" to Base64.getEncoder().encodeToString(nonce),
                "ciphertext" to Base64.getEncoder().encodeToString(cipher.doFinal(payload)),
            )
        val value =
            mapper.writeValueAsString(
                mapOf(
                    "specversion" to "1.0",
                    "type" to TYPE,
                    "id" to EVENT_ID,
                    "partitionkey" to EVENT_ID,
                    "subject" to "delivery/$EVENT_ID",
                    "data" to data,
                ),
            )
        return ProducerRecord(TOPIC, EVENT_ID, value)
    }

    companion object {
        private const val EVENT_ID = "01a22161-fe80-7000-8000-00000000a001"
        private const val TYPE = "notification.email.requested.v1"
        private const val TOPIC = "test.email.requests"
        private const val DLT = "test.email.failures"
        private val KEY = ByteArray(32) { it.toByte() }
        private val kafka = KafkaContainer(DockerImageName.parse("apache/kafka-native:4.0.0"))
        private val postgres = PostgreSQLContainer("postgres:17.6-alpine")
        private val mailpit =
            GenericContainer<Nothing>(DockerImageName.parse("axllent/mailpit:v1.27.11")).apply {
                setExposedPorts(listOf(1025, 8025))
            }

        @JvmStatic
        @DynamicPropertySource
        fun configure(registry: DynamicPropertyRegistry) {
            Startables.deepStart(kafka, postgres, mailpit).get(120, TimeUnit.SECONDS)
            registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers)
            registry.add("spring.datasource.url", postgres::getJdbcUrl)
            registry.add("spring.datasource.username", postgres::getUsername)
            registry.add("spring.datasource.password", postgres::getPassword)
            registry.add("spring.mail.host", mailpit::getHost)
            registry.add("spring.mail.port") { mailpit.getMappedPort(1025) }
            registry.add("notification.provider") { "smtp" }
            registry.add("notification.from") { "sender@example.test" }
            registry.add("notification.request-topic") { TOPIC }
            registry.add("notification.request-type") { TYPE }
            registry.add("notification.dlt-topic") { DLT }
            registry.add("notification.consumer-group") { "test-notification" }
            registry.add("notification.payload-key") { Base64.getEncoder().encodeToString(KEY) }
        }

        @JvmStatic
        @AfterAll
        fun stopContainers() {
            listOf(mailpit, postgres, kafka).forEach { it.stop() }
        }
    }
}
