package com.teamjegl.notification.adapter

import com.teamjegl.notification.application.Email
import com.teamjegl.notification.application.Reason
import com.teamjegl.notification.application.RetryableDelivery
import com.teamjegl.notification.application.TerminalDelivery
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.stereotype.Component
import org.springframework.transaction.support.TransactionTemplate
import tools.jackson.core.JacksonException
import tools.jackson.databind.JsonNode
import tools.jackson.databind.json.JsonMapper
import java.security.GeneralSecurityException
import java.security.MessageDigest
import java.security.SecureRandom
import java.time.Instant
import java.time.OffsetDateTime
import java.time.ZoneOffset
import java.util.UUID
import javax.crypto.Cipher
import javax.crypto.Mac
import javax.crypto.spec.GCMParameterSpec
import javax.crypto.spec.SecretKeySpec

@Component
class EmailRequestStore(
    private val jdbc: JdbcClient,
    private val transactions: TransactionTemplate,
    private val crypto: EmailPayloadCrypto,
) {
    fun accept(
        clientId: String,
        key: UUID,
        input: EmailInput,
    ): UUID =
        checkNotNull(
            transactions.execute {
                if (!lockKey(clientId, key)) throw ApiFailure(ApiProblem.KEY_BUSY)
                val mac = crypto.fingerprint(input)
                val prior =
                    jdbc
                        .sql(
                            """
                            SELECT delivery_id, request_mac FROM email_request
                            WHERE client_id = :client AND idempotency_key = :key
                            """.trimIndent(),
                        ).param("client", clientId)
                        .param("key", key)
                        .query { row, _ ->
                            row.getObject("delivery_id", UUID::class.java) to row.getBytes("request_mac")
                        }.optional()
                prior.orElse(null)?.let { (id, previous) ->
                    if (!MessageDigest.isEqual(mac, previous)) throw ApiFailure(ApiProblem.KEY_MISMATCH)
                    return@execute id
                }
                create(clientId, key, input, mac)
            },
        )

    private fun lockKey(
        clientId: String,
        key: UUID,
    ): Boolean =
        jdbc
            .sql("SELECT pg_try_advisory_xact_lock(hashtextextended(:lockKey, 0))")
            .param("lockKey", "$clientId/$key")
            .query(Boolean::class.javaObjectType)
            .single()

    private fun create(
        clientId: String,
        key: UUID,
        input: EmailInput,
        mac: ByteArray,
    ): UUID {
        val id = newDeliveryId()
        val expiry = input.expiresAt.coerceIn(Instant.EPOCH, MAX_STORED_EXPIRY)
        jdbc
            .sql(
                """
                INSERT INTO email_request (
                    delivery_id, client_id, idempotency_key, request_mac, encrypted_payload, expires_at
                ) VALUES (:id, :client, :key, :mac, :payload, :expiresAt)
                """.trimIndent(),
            ).param("id", id)
            .param("client", clientId)
            .param("key", key)
            .param("mac", mac)
            .param("payload", crypto.encrypt(id, input))
            .param("expiresAt", OffsetDateTime.ofInstant(expiry, ZoneOffset.UTC))
            .update()
        return id
    }

    fun encryptedPayload(id: UUID): ByteArray? =
        jdbc
            .sql("SELECT encrypted_payload FROM email_request WHERE delivery_id = :id")
            .param("id", id)
            .query(ByteArray::class.java)
            .optional()
            .orElse(null)

    fun forgetPayload(id: UUID) {
        jdbc
            .sql("UPDATE email_request SET encrypted_payload = NULL WHERE delivery_id = :id")
            .param("id", id)
            .update()
    }
}

internal val uuidV7 = Regex("[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}")
private val MAX_STORED_EXPIRY = Instant.parse("9999-12-31T23:59:59Z")

internal fun newDeliveryId(): UUID {
    val random = UUID.randomUUID()
    val timeAndVersion = (Instant.now().toEpochMilli() shl 16) or 0x7000L
    return UUID(timeAndVersion or (random.mostSignificantBits and 0xfffL), random.leastSignificantBits)
}

class EmailPayloadCrypto(
    private val mapper: JsonMapper,
    key: ByteArray,
) {
    private val aes = SecretKeySpec(key, "AES")
    private val random = SecureRandom()
    private val macKey =
        SecretKeySpec(
            mac(SecretKeySpec(key, "HmacSHA256")).doFinal("notification/request-fingerprint/v1".toByteArray()),
            "HmacSHA256",
        )

    init {
        require(key.size == 32) { "Email payload key must contain 32 bytes" }
    }

    fun fingerprint(input: EmailInput): ByteArray = mac(macKey).doFinal(mapper.writeValueAsBytes(input.canonical()))

    fun encrypt(
        id: UUID,
        input: EmailInput,
    ): ByteArray {
        val nonce = ByteArray(NONCE_SIZE).also(random::nextBytes)
        val cipher = cipher(Cipher.ENCRYPT_MODE, id, nonce)
        return nonce + cipher.doFinal(mapper.writeValueAsBytes(input.canonical()))
    }

    fun email(
        id: UUID,
        stored: ByteArray?,
    ): Email {
        if (stored == null || stored.size < NONCE_SIZE + TAG_SIZE) throw TerminalDelivery(Reason.PAYLOAD_UNAVAILABLE)
        val input = parsePayload(decrypt(id, stored))
        if (!input.expiresAt.isAfter(Instant.now())) throw TerminalDelivery(Reason.EXPIRED)
        return input.render()
    }

    private fun decrypt(
        id: UUID,
        stored: ByteArray,
    ): JsonNode =
        try {
            val decryptor = cipher(Cipher.DECRYPT_MODE, id, stored.copyOfRange(0, NONCE_SIZE))
            mapper.readTree(decryptor.doFinal(stored, NONCE_SIZE, stored.size - NONCE_SIZE))
        } catch (_: GeneralSecurityException) {
            throw RetryableDelivery(Reason.PAYLOAD_DECRYPTION)
        } catch (_: JacksonException) {
            throw TerminalDelivery(Reason.PAYLOAD_UNAVAILABLE)
        }

    private fun parsePayload(payload: JsonNode): EmailInput =
        try {
            EmailInput.parse(payload)
        } catch (_: ApiFailure) {
            throw TerminalDelivery(Reason.PAYLOAD_UNAVAILABLE)
        }

    private fun cipher(
        mode: Int,
        id: UUID,
        nonce: ByteArray,
    ): Cipher =
        Cipher.getInstance("AES/GCM/NoPadding").apply {
            init(mode, aes, GCMParameterSpec(TAG_SIZE * Byte.SIZE_BITS, nonce))
            updateAAD(id.toString().toByteArray())
        }

    private fun mac(key: SecretKeySpec): Mac = Mac.getInstance("HmacSHA256").apply { init(key) }

    private companion object {
        const val NONCE_SIZE = 12
        const val TAG_SIZE = 16
    }
}
