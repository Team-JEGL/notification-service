package com.teamjegl.notification.adapter

import com.teamjegl.notification.application.DeferredDelivery
import com.teamjegl.notification.application.Reason
import com.teamjegl.notification.application.RetryableDelivery
import com.teamjegl.notification.application.TerminalDelivery
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import tools.jackson.databind.json.JsonMapper
import java.time.Duration
import java.util.UUID

class EmailPayloadCryptoTest {
    @Test
    fun `stored payload is authenticated for its delivery id and uses a new nonce`() {
        val mapper = JsonMapper.builder().build()
        val crypto = EmailPayloadCrypto(mapper, ByteArray(32) { it.toByte() })
        val input =
            EmailInput.parse(
                mapper.readTree(
                    """
                    {"userId":"01a22161-fe80-7000-8000-00000000a001","recipient":"user@example.test",
                     "template":"PASSWORD_RESET","locale":"en-US",
                     "params":{"actionUrl":"https://auth.example.test/reset?token=example",
                               "expiresAt":"2099-01-01T00:00:00Z"}}
                    """.trimIndent(),
                ),
            )
        val id = UUID.randomUUID()
        val encrypted = crypto.encrypt(id, input)
        assertThat(encrypted.decodeToString()).doesNotContain("user@example.test", "token=example")
        assertThat(encrypted).isNotEqualTo(crypto.encrypt(id, input))
        assertThat(crypto.email(id, encrypted).subject).isEqualTo("Reset your password")
        val wrongKey = EmailPayloadCrypto(mapper, ByteArray(32) { (it + 1).toByte() })
        val mismatched = assertThrows<RetryableDelivery> { wrongKey.email(id, encrypted) }
        assertThat(mismatched.message).doesNotContain("user@example.test", "token=example")
        assertThrows<RetryableDelivery> { crypto.email(UUID.randomUUID(), encrypted) }
        val truncated = assertThrows<TerminalDelivery> { crypto.email(id, byteArrayOf(1)) }
        assertThat(truncated.reason).isEqualTo(Reason.PAYLOAD_UNAVAILABLE)
    }

    @Test
    fun `paused Kafka consumer uses persisted provider delay and infrastructure backoff`() {
        val deferred = DeferredDelivery(Duration.ofMinutes(7))
        assertThat(retryDelay(RuntimeException(deferred), 30_000)).isEqualTo(420_000L)
        assertThat(retryDelay(IllegalStateException(), 60_000)).isEqualTo(60_000L)
    }
}
