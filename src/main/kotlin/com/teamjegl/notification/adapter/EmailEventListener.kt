package com.teamjegl.notification.adapter

import com.teamjegl.notification.application.DeliverEmail
import com.teamjegl.notification.application.Email
import com.teamjegl.notification.application.TerminalDelivery
import jakarta.mail.internet.InternetAddress
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.springframework.kafka.annotation.KafkaListener
import tools.jackson.databind.JsonNode
import tools.jackson.databind.json.JsonMapper
import java.nio.charset.StandardCharsets.UTF_8
import java.security.GeneralSecurityException
import java.time.Instant
import java.util.Base64
import java.util.UUID
import javax.crypto.Cipher
import javax.crypto.spec.GCMParameterSpec
import javax.crypto.spec.SecretKeySpec

class EmailEventListener(
    private val mapper: JsonMapper,
    private val decoder: EmailPayloadDecoder,
    private val delivery: DeliverEmail,
    private val eventType: String,
) {
    @KafkaListener(topics = ["\${notification.request-topic}"], groupId = "\${notification.consumer-group}")
    fun consume(record: ConsumerRecord<String, String>) {
        val envelope =
            try {
                mapper.readTree(record.value())
            } catch (_: RuntimeException) {
                throw TerminalDelivery()
            }
        val type = envelope.requiredText("type")
        if (type != eventType) return

        val eventId = envelope.requiredText("id")
        val partitionKey = envelope.requiredText("partitionkey")
        val subject = envelope.requiredText("subject")
        val isCloudEvent = envelope.requiredText("specversion") == "1.0" && subject.endsWith("/$partitionKey")
        val hasValidIds = UUID_V7.matches(eventId) && UUID_V7.matches(partitionKey) && partitionKey == record.key()
        if (!isCloudEvent || !hasValidIds) throw TerminalDelivery()
        delivery.deliver(UUID.fromString(eventId), decoder.decode(eventId, envelope.path("data")))
    }

    private companion object {
        val UUID_V7 = Regex("[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}")
    }
}

class EmailPayloadDecoder(
    private val mapper: JsonMapper,
    key: ByteArray,
) {
    private val secret = SecretKeySpec(key, "AES")

    init {
        require(key.size == 32) { "Email payload key must contain 32 bytes" }
    }

    fun decode(
        eventId: String,
        data: JsonNode,
    ): Email =
        try {
            val nonce = Base64.getDecoder().decode(data.requiredText("nonce"))
            require(nonce.size == 12)
            val ciphertext = Base64.getDecoder().decode(data.requiredText("ciphertext"))
            val cipher = Cipher.getInstance("AES/GCM/NoPadding")
            cipher.init(Cipher.DECRYPT_MODE, secret, GCMParameterSpec(128, nonce))
            cipher.updateAAD(eventId.toByteArray(UTF_8))
            parseEmail(mapper.readTree(cipher.doFinal(ciphertext)))
        } catch (_: GeneralSecurityException) {
            throw TerminalDelivery()
        } catch (_: RuntimeException) {
            throw TerminalDelivery()
        } catch (_: jakarta.mail.internet.AddressException) {
            throw TerminalDelivery()
        }

    private fun parseEmail(payload: JsonNode): Email {
        val recipient = payload.requiredText("recipient")
        val address = InternetAddress(recipient, true)
        address.validate()
        require(recipient.length <= 254 && recipient == address.address && !address.isGroup)
        val subject = payload.requiredText("subject")
        require(subject.length <= 200 && subject.none { it.isISOControl() })
        require(Instant.parse(payload.requiredText("expiresAt")).isAfter(Instant.now()))
        return Email(recipient, subject, payload.requiredText("text"))
    }
}

private fun JsonNode.requiredText(name: String): String =
    path(name)
        .takeIf { it.isString }
        ?.asString()
        ?.takeIf { it.isNotBlank() }
        ?: throw TerminalDelivery()
