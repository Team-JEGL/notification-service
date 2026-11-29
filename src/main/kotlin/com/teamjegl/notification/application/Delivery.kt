package com.teamjegl.notification.application

import org.slf4j.LoggerFactory
import java.time.Duration
import java.util.UUID

class Email(
    val recipient: String,
    val subject: String,
    val text: String,
)

fun interface EmailProvider {
    fun send(
        id: UUID,
        email: Email,
    ): String?
}

enum class Claim { ACQUIRED, SENT, FAILED, UNAVAILABLE }

enum class Reason {
    INVALID_EVENT,
    PAYLOAD_UNAVAILABLE,
    PAYLOAD_DECRYPTION,
    EXPIRED,
    RATE_LIMITED,
    PROVIDER_TEMPORARY,
    PROVIDER_CONFIGURATION,
    PROVIDER_REJECTED,
    RETRY_EXHAUSTED,
    ACCEPTANCE_UNKNOWN,
}

interface DeliveryInbox {
    fun claim(id: UUID): Claim

    fun sent(
        id: UUID,
        providerId: String?,
    )

    fun retry(
        id: UUID,
        failure: RetryableDelivery,
    ): Duration

    fun failed(
        id: UUID,
        reason: Reason,
    ): Reason
}

class RetryableDelivery(
    val reason: Reason,
    val retryAfter: Duration = Duration.ZERO,
) : RuntimeException(reason.name)

class DeferredDelivery(
    val delay: Duration,
    val viaOutbox: Boolean = false,
) : RuntimeException("Retry scheduled")

class TerminalDelivery(
    val reason: Reason,
) : RuntimeException(reason.name)

class DeliverEmail(
    private val inbox: DeliveryInbox,
    private val provider: EmailProvider,
) {
    fun deliver(
        id: UUID,
        email: () -> Email,
    ) {
        if (!acquire(id)) return
        val receipt =
            try {
                provider.send(id, email())
            } catch (failure: RetryableDelivery) {
                when (failure.reason) {
                    Reason.PROVIDER_CONFIGURATION -> {
                        logger.atError().addKeyValue("eventId", id).log("Email provider configuration rejected")
                    }

                    Reason.PAYLOAD_DECRYPTION -> {
                        logger.atError().addKeyValue("eventId", id).log("Stored email payload decryption failed")
                    }

                    else -> {
                        Unit
                    }
                }
                throw DeferredDelivery(inbox.retry(id, failure))
            } catch (failure: TerminalDelivery) {
                val reason =
                    if (failure.reason == Reason.ACCEPTANCE_UNKNOWN) {
                        failure.reason
                    } else {
                        inbox.failed(id, failure.reason)
                    }
                throw TerminalDelivery(reason)
            }
        inbox.sent(id, receipt)
        logger.atInfo().addKeyValue("eventId", id).log("Email provider accepted delivery")
    }

    private fun acquire(id: UUID): Boolean =
        when (inbox.claim(id)) {
            Claim.SENT -> false
            Claim.FAILED -> throw TerminalDelivery(Reason.PROVIDER_REJECTED)
            Claim.UNAVAILABLE -> throw TerminalDelivery(Reason.ACCEPTANCE_UNKNOWN)
            Claim.ACQUIRED -> true
        }

    private companion object {
        val logger = LoggerFactory.getLogger(DeliverEmail::class.java)
    }
}
