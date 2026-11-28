package com.teamjegl.notification.application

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
    )
}

enum class Claim { ACQUIRED, SENT, UNAVAILABLE }

interface DeliveryInbox {
    fun claim(id: UUID): Claim

    fun sent(id: UUID)

    fun retry(id: UUID)
}

class RetryableDelivery : RuntimeException("Provider temporarily rejected delivery")

class TerminalDelivery : RuntimeException("Delivery rejected or acceptance cannot be confirmed")

class DeliverEmail(
    private val inbox: DeliveryInbox,
    private val provider: EmailProvider,
) {
    fun deliver(
        id: UUID,
        email: Email,
    ) {
        when (inbox.claim(id)) {
            Claim.SENT -> return
            Claim.UNAVAILABLE -> throw TerminalDelivery()
            Claim.ACQUIRED -> Unit
        }
        try {
            provider.send(id, email)
        } catch (failure: RetryableDelivery) {
            inbox.retry(id)
            throw failure
        }
        inbox.sent(id)
    }
}
