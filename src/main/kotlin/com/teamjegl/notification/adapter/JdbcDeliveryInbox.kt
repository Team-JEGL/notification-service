package com.teamjegl.notification.adapter

import com.teamjegl.notification.application.Claim
import com.teamjegl.notification.application.DeliveryInbox
import org.springframework.jdbc.core.simple.JdbcClient
import java.util.UUID

class JdbcDeliveryInbox(
    private val jdbc: JdbcClient,
    private val maxAttempts: Int,
) : DeliveryInbox {
    override fun claim(id: UUID): Claim {
        jdbc
            .sql("INSERT INTO delivery_inbox (event_id) VALUES (:id) ON CONFLICT DO NOTHING")
            .param("id", id)
            .update()
        val acquired =
            jdbc
                .sql(
                    """
                    UPDATE delivery_inbox
                    SET state = 'SENDING', attempts = attempts + 1, updated_at = now()
                    WHERE event_id = :id AND state = 'READY' AND attempts < :maxAttempts
                      AND (attempts = 0 OR created_at > now() - interval '23 hours')
                    """.trimIndent(),
                ).param("id", id)
                .param("maxAttempts", maxAttempts)
                .update()
        if (acquired == 1) return Claim.ACQUIRED

        val state =
            jdbc
                .sql("SELECT state FROM delivery_inbox WHERE event_id = :id")
                .param("id", id)
                .query(String::class.java)
                .single()
        return if (state == "SENT") Claim.SENT else Claim.UNAVAILABLE
    }

    override fun sent(id: UUID) = setState(id, "SENT")

    override fun retry(id: UUID) = setState(id, "READY")

    private fun setState(
        id: UUID,
        state: String,
    ) {
        val updated =
            jdbc
                .sql(
                    """
                    UPDATE delivery_inbox SET state = :state, updated_at = now()
                    WHERE event_id = :id AND state = 'SENDING'
                    """.trimIndent(),
                ).param("id", id)
                .param("state", state)
                .update()
        check(updated == 1)
    }
}
