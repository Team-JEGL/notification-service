package com.teamjegl.notification.application

import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import java.util.UUID

class DeliveryTest {
    private val id = UUID.fromString("01a22161-fe80-7000-8000-00000000a001")
    private val email = Email("recipient@example.test", "Subject", "Body")

    @Test
    fun `successful event is never sent twice`() {
        val inbox = MemoryInbox()
        val sent = mutableListOf<UUID>()
        val provider = EmailProvider { eventId, _ -> sent.add(eventId) }

        DeliverEmail(inbox, provider).deliver(id, email)
        DeliverEmail(inbox, provider).deliver(id, email)

        assertThat(sent).containsExactly(id)
    }

    @Test
    fun `rejected transient attempt can be retried`() {
        val inbox = MemoryInbox()
        val delivery = DeliverEmail(inbox) { _, _ -> throw RetryableDelivery() }

        assertThatThrownBy { delivery.deliver(id, email) }.isInstanceOf(RetryableDelivery::class.java)
        assertThat(inbox.state).isEqualTo(Claim.ACQUIRED)
    }

    @Test
    fun `uncertain attempt is never repeated`() {
        val inbox = MemoryInbox()
        val delivery = DeliverEmail(inbox) { _, _ -> throw TerminalDelivery() }

        assertThatThrownBy { delivery.deliver(id, email) }.isInstanceOf(TerminalDelivery::class.java)
        assertThatThrownBy { delivery.deliver(id, email) }.isInstanceOf(TerminalDelivery::class.java)
        assertThat(inbox.state).isEqualTo(Claim.UNAVAILABLE)
    }

    private class MemoryInbox : DeliveryInbox {
        var state = Claim.ACQUIRED

        override fun claim(id: UUID): Claim {
            val current = state
            if (current == Claim.ACQUIRED) state = Claim.UNAVAILABLE
            return current
        }

        override fun sent(id: UUID) {
            state = Claim.SENT
        }

        override fun retry(id: UUID) {
            state = Claim.ACQUIRED
        }
    }
}
