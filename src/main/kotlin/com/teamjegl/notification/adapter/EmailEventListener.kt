package com.teamjegl.notification.adapter

import com.teamjegl.notification.application.DeferredDelivery
import com.teamjegl.notification.application.DeliverEmail
import com.teamjegl.notification.application.Reason
import com.teamjegl.notification.application.RetryableDelivery
import com.teamjegl.notification.application.TerminalDelivery
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.springframework.kafka.annotation.KafkaListener
import tools.jackson.core.JacksonException
import tools.jackson.databind.json.JsonMapper
import java.util.UUID

class EmailEventListener(
    private val mapper: JsonMapper,
    private val store: EmailRequestStore,
    private val crypto: EmailPayloadCrypto,
    private val delivery: DeliverEmail,
) {
    @KafkaListener(topics = ["\${notification.delivery-topic}"], groupId = "\${notification.consumer-group}")
    fun consume(record: ConsumerRecord<String, String>) {
        val id = deliveryId(record)
        val stored = store.encryptedPayload(id)
        val email =
            try {
                Result.success(crypto.email(id, stored))
            } catch (failure: TerminalDelivery) {
                Result.failure(failure)
            } catch (failure: RetryableDelivery) {
                Result.failure(failure)
            }
        try {
            delivery.deliver(id, email::getOrThrow)
        } catch (failure: DeferredDelivery) {
            if (!failure.viaOutbox) throw failure
        } catch (failure: TerminalDelivery) {
            store.forgetPayload(id)
            throw failure
        }
    }

    private fun deliveryId(record: ConsumerRecord<String, String>): UUID {
        val payload =
            try {
                mapper.readTree(record.value().orEmpty())
            } catch (_: JacksonException) {
                throw TerminalDelivery(Reason.INVALID_EVENT)
            }
        val id = payload.path("deliveryId").asString("")
        if (!uuidV7.matches(id) || id != record.key() || payload.size() != 1) {
            throw TerminalDelivery(Reason.INVALID_EVENT)
        }
        return UUID.fromString(id)
    }
}
