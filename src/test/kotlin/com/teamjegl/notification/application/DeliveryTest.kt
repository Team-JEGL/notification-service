package com.teamjegl.notification.application

import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import java.time.Duration
import java.util.UUID

class DeliveryTest {
    private val id = UUID.fromString("01a22161-fe80-7000-8000-00000000a001")
    private val email = Email("recipient@example.test", "Subject", "Body")

    @Test
    fun `successful event is never sent twice and stores provider receipt`() {
        val inbox = MemoryInbox()
        val sent = mutableListOf<UUID>()
        val provider =
            EmailProvider { eventId, _ ->
                sent.add(eventId)
                "receipt"
            }

        DeliverEmail(inbox, provider).deliver(id) { email }
        DeliverEmail(inbox, provider).deliver(id) { email }

        assertThat(sent).containsExactly(id)
        assertThat(inbox.receipt).isEqualTo("receipt")
    }

    @Test
    fun `transient failure defers the next attempt`() {
        val inbox = MemoryInbox()
        val delay = Duration.ofMinutes(3)
        val delivery = DeliverEmail(inbox) { _, _ -> throw RetryableDelivery(Reason.RATE_LIMITED, delay) }

        assertThrows<DeferredDelivery> { delivery.deliver(id) { email } }
        assertThat(inbox.failure?.retryAfter).isEqualTo(delay)
        assertThat(inbox.state).isEqualTo(Claim.ACQUIRED)
    }

    @Test
    fun `a provider rejection is stored and does not resend`() {
        val inbox = MemoryInbox()
        val delivery = DeliverEmail(inbox) { _, _ -> throw TerminalDelivery(Reason.PROVIDER_CONFIGURATION) }

        assertThat(assertThrows<TerminalDelivery> { delivery.deliver(id) { email } }.reason)
            .isEqualTo(Reason.PROVIDER_CONFIGURATION)
        assertThat(inbox.state).isEqualTo(Claim.FAILED)
        assertThat(inbox.reason).isEqualTo(Reason.PROVIDER_CONFIGURATION)
    }

    @Test
    fun `uncertain attempt is never repeated`() {
        val inbox = MemoryInbox()
        val delivery = DeliverEmail(inbox) { _, _ -> throw TerminalDelivery(Reason.ACCEPTANCE_UNKNOWN) }

        assertThrows<TerminalDelivery> { delivery.deliver(id) { email } }
        assertThrows<TerminalDelivery> { delivery.deliver(id) { email } }
        assertThat(inbox.state).isEqualTo(Claim.UNAVAILABLE)
    }

    private class MemoryInbox : DeliveryInbox {
        var state = Claim.ACQUIRED
        var receipt: String? = null
        var failure: RetryableDelivery? = null
        var reason: Reason? = null

        override fun claim(id: UUID): Claim {
            val current = state
            if (current == Claim.ACQUIRED) state = Claim.UNAVAILABLE
            return current
        }

        override fun sent(
            id: UUID,
            providerId: String?,
        ) {
            receipt = providerId
            state = Claim.SENT
        }

        override fun retry(
            id: UUID,
            failure: RetryableDelivery,
        ): Duration {
            this.failure = failure
            state = Claim.ACQUIRED
            return failure.retryAfter
        }

        override fun failed(
            id: UUID,
            reason: Reason,
        ): Reason {
            this.reason = reason
            state = Claim.FAILED
            return reason
        }
    }
}
