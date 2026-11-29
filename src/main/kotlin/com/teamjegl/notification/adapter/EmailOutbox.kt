package com.teamjegl.notification.adapter

import org.springframework.beans.factory.annotation.Value
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.scheduling.annotation.Scheduled
import org.springframework.stereotype.Component
import org.springframework.transaction.support.TransactionTemplate
import java.util.UUID
import java.util.concurrent.TimeUnit

@Component
class EmailOutbox(
    private val jdbc: JdbcClient,
    private val transactions: TransactionTemplate,
    private val kafka: KafkaTemplate<String, String>,
    @Value("\${notification.delivery-topic}") private val topic: String,
) {
    @Scheduled(fixedDelayString = "\${notification.outbox-poll-ms}")
    fun publish() {
        repeat(20) {
            val published = transactions.execute { publishOne() }
            if (published != true) return
        }
    }

    private fun publishOne(): Boolean {
        val id =
            jdbc
                .sql(
                    """
                    SELECT delivery_id FROM email_request WHERE published_at IS NULL
                    AND NOT EXISTS (
                        SELECT 1 FROM delivery_inbox WHERE event_id = delivery_id
                          AND state = 'READY' AND next_attempt_at > now()
                    )
                    ORDER BY created_at, delivery_id LIMIT 1 FOR UPDATE SKIP LOCKED
                    """.trimIndent(),
                ).query(UUID::class.java)
                .optional()
                .orElse(null) ?: return false
        kafka.send(topic, id.toString(), """{"deliveryId":"$id"}""").get(10, TimeUnit.SECONDS)
        jdbc
            .sql("UPDATE email_request SET published_at = now() WHERE delivery_id = :id")
            .param("id", id)
            .update()
        return true
    }
}
