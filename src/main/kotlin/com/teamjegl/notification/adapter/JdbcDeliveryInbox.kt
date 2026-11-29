package com.teamjegl.notification.adapter

import com.teamjegl.notification.application.Claim
import com.teamjegl.notification.application.DeferredDelivery
import com.teamjegl.notification.application.DeliveryInbox
import com.teamjegl.notification.application.Reason
import com.teamjegl.notification.application.RetryableDelivery
import com.teamjegl.notification.application.TerminalDelivery
import org.springframework.jdbc.core.simple.JdbcClient
import java.time.Duration
import java.util.UUID

class JdbcDeliveryInbox(
    private val jdbc: JdbcClient,
    private val maxAttempts: Int,
    private val initialDelayMs: Long = 30_000,
) : DeliveryInbox {
    override fun claim(id: UUID): Claim {
        jdbc
            .sql("INSERT INTO delivery_inbox (event_id) VALUES (:id) ON CONFLICT DO NOTHING")
            .param("id", id)
            .update()
        expireRecovery(id)
        val acquired =
            jdbc
                .sql(
                    """
                    UPDATE delivery_inbox
                    SET state = 'SENDING', attempts = attempts + 1, updated_at = now(), next_attempt_at = NULL
                    WHERE event_id = :id AND state = 'READY' AND attempts < :maxAttempts
                      AND (attempts = 0 OR recovery_reason IS NOT NULL
                           OR created_at > now() - interval '23 hours')
                      AND (recovery_reason IS NULL OR EXISTS (
                          SELECT 1 FROM email_request WHERE delivery_id = :id AND $RECOVERY_DEADLINE > now()
                      ))
                      AND (next_attempt_at IS NULL OR next_attempt_at <= now())
                    """.trimIndent(),
                ).param("id", id)
                .param("maxAttempts", maxAttempts)
                .update()
        if (acquired == 1) return Claim.ACQUIRED

        expireRetry(id)
        return jdbc
            .sql(
                """
                SELECT state, failure_reason, recovery_reason,
                       COALESCE(ceil(extract(epoch FROM next_attempt_at - now()) * 1000), 0) AS delay_ms
                FROM delivery_inbox WHERE event_id = :id
                """.trimIndent(),
            ).param("id", id)
            .query { row, _ ->
                when (row.getString("state")) {
                    "SENT" -> {
                        Claim.SENT
                    }

                    "FAILED" -> {
                        throw TerminalDelivery(Reason.valueOf(row.getString("failure_reason")))
                    }

                    "READY" -> {
                        throw DeferredDelivery(
                            Duration.ofMillis(row.getLong("delay_ms").coerceAtLeast(1)),
                            viaOutbox = row.getString("recovery_reason") != null && row.getLong("delay_ms") > 0,
                        )
                    }

                    else -> {
                        Claim.UNAVAILABLE
                    }
                }
            }.single()
    }

    private fun expireRecovery(id: UUID) {
        jdbc
            .sql(
                """
                UPDATE delivery_inbox AS inbox
                SET state = CASE WHEN failure_reason = 'ACCEPTANCE_UNKNOWN' THEN 'SENDING' ELSE 'FAILED' END,
                    failure_reason = CASE
                        WHEN failure_reason = 'ACCEPTANCE_UNKNOWN' THEN failure_reason
                        WHEN recovery_reason = 'PAYLOAD_DECRYPTION' OR expires_at <= now() THEN 'EXPIRED'
                        ELSE 'RETRY_EXHAUSTED'
                    END,
                    recovery_reason = NULL, next_attempt_at = NULL, updated_at = now()
                FROM email_request
                WHERE event_id = :id AND delivery_id = event_id
                  AND state = 'READY' AND recovery_reason IS NOT NULL AND $RECOVERY_DEADLINE <= now()
                """.trimIndent(),
            ).param("id", id)
            .update()
    }

    private fun expireRetry(id: UUID) {
        jdbc
            .sql(
                """
                UPDATE delivery_inbox
                SET state = CASE WHEN failure_reason = 'ACCEPTANCE_UNKNOWN' THEN 'SENDING' ELSE 'FAILED' END,
                    failure_reason = CASE WHEN failure_reason = 'ACCEPTANCE_UNKNOWN'
                                          THEN failure_reason ELSE 'RETRY_EXHAUSTED' END,
                    next_attempt_at = NULL, updated_at = now()
                WHERE event_id = :id AND state = 'READY' AND attempts > 0 AND recovery_reason IS NULL
                  AND (attempts >= :maxAttempts OR created_at <= now() - interval '23 hours')
                """.trimIndent(),
            ).param("id", id)
            .param("maxAttempts", maxAttempts)
            .update()
    }

    override fun sent(
        id: UUID,
        providerId: String?,
    ) {
        finish(id, "SENT", null, providerId)
    }

    override fun failed(
        id: UUID,
        reason: Reason,
    ): Reason = if (finish(id, "FAILED", reason, null) == "FAILED") reason else Reason.ACCEPTANCE_UNKNOWN

    override fun retry(
        id: UUID,
        failure: RetryableDelivery,
    ): Duration {
        if (failure.reason == Reason.PROVIDER_CONFIGURATION || failure.reason == Reason.PAYLOAD_DECRYPTION) {
            scheduleRecovery(id, failure.reason)
        }
        val delay =
            jdbc
                .sql(
                    """
                    WITH scheduled AS (
                        SELECT event_id, greatest(
                            least(900000, :initial * power(2, attempts - 1)),
                            :providerDelay
                        )::bigint AS delay_ms
                        FROM delivery_inbox
                        WHERE event_id = :id AND state = 'SENDING' AND attempts < :maxAttempts
                    )
                    UPDATE delivery_inbox AS inbox
                    SET state = 'READY', updated_at = now(),
                        recovery_reason = NULL,
                        failure_reason = CASE WHEN inbox.failure_reason = 'ACCEPTANCE_UNKNOWN'
                                              THEN inbox.failure_reason ELSE :reason END,
                        next_attempt_at = now() + scheduled.delay_ms * interval '1 millisecond'
                    FROM scheduled WHERE inbox.event_id = scheduled.event_id
                      AND now() + scheduled.delay_ms * interval '1 millisecond' < created_at + interval '23 hours'
                    RETURNING scheduled.delay_ms
                    """.trimIndent(),
                ).param("id", id)
                .param("maxAttempts", maxAttempts)
                .param("initial", initialDelayMs)
                .param("providerDelay", failure.retryAfter.coerceAtMost(Duration.ofHours(23)).toMillis())
                .param("reason", failure.reason.name)
                .query(Long::class.javaObjectType)
                .optional()
        if (delay.isPresent) return Duration.ofMillis(delay.get())
        if (failure.reason == Reason.ACCEPTANCE_UNKNOWN) throw TerminalDelivery(failure.reason)
        throw TerminalDelivery(failed(id, Reason.RETRY_EXHAUSTED))
    }

    private fun scheduleRecovery(
        id: UUID,
        reason: Reason,
    ) {
        val delay =
            jdbc
                .sql(
                    """
                    WITH scheduled AS (
                        UPDATE delivery_inbox AS inbox
                        SET state = 'READY', updated_at = now(),
                            attempts = CASE WHEN :decrypt OR failure_reason IS DISTINCT FROM 'ACCEPTANCE_UNKNOWN'
                                            THEN attempts - 1 ELSE attempts END,
                            recovery_reason = :reason,
                            recovery_attempts = recovery_attempts + 1,
                            next_attempt_at = least(
                                $RECOVERY_DEADLINE,
                                now() + least(900000, :delay * power(2, least(recovery_attempts, 20)))
                                    * interval '1 millisecond'
                            )
                        FROM email_request
                        WHERE event_id = :id AND delivery_id = event_id AND state = 'SENDING'
                          AND (:decrypt OR failure_reason IS DISTINCT FROM 'ACCEPTANCE_UNKNOWN' OR attempts < :maxAttempts)
                          AND $RECOVERY_DEADLINE > now()
                        RETURNING event_id, next_attempt_at
                    )
                    UPDATE email_request SET published_at = NULL
                    FROM scheduled WHERE delivery_id = event_id
                    RETURNING greatest(1, ceil(extract(epoch FROM next_attempt_at - now()) * 1000))::bigint
                    """.trimIndent(),
                ).param("id", id)
                .param("reason", reason.name)
                .param("decrypt", reason == Reason.PAYLOAD_DECRYPTION)
                .param("maxAttempts", maxAttempts)
                .param("delay", initialDelayMs)
                .query(Long::class.javaObjectType)
                .optional()
        if (delay.isPresent) throw DeferredDelivery(Duration.ofMillis(delay.get()), viaOutbox = true)
        val terminal =
            when {
                reason == Reason.PAYLOAD_DECRYPTION -> Reason.EXPIRED
                recoveryWindowClosed(id) -> Reason.RETRY_EXHAUSTED
                else -> return
            }
        throw TerminalDelivery(failed(id, terminal))
    }

    private fun recoveryWindowClosed(id: UUID): Boolean =
        jdbc
            .sql("SELECT $RECOVERY_DEADLINE <= now() FROM email_request WHERE delivery_id = :id")
            .param("id", id)
            .query(Boolean::class.javaObjectType)
            .optional()
            .orElse(false)

    private fun finish(
        id: UUID,
        state: String,
        reason: Reason?,
        providerId: String?,
    ): String =
        jdbc
            .sql(
                """
                WITH finished AS (
                    UPDATE delivery_inbox
                    SET state = CASE WHEN :state = 'FAILED' AND failure_reason = 'ACCEPTANCE_UNKNOWN'
                                     THEN 'SENDING' ELSE :state END,
                        failure_reason = CASE WHEN :state = 'FAILED' AND failure_reason = 'ACCEPTANCE_UNKNOWN'
                                              THEN failure_reason ELSE :reason END,
                        provider_id = :providerId,
                        recovery_reason = NULL,
                        next_attempt_at = NULL, updated_at = now()
                    WHERE event_id = :id AND state = 'SENDING'
                    RETURNING event_id, state
                ), erased AS (
                    UPDATE email_request SET encrypted_payload = NULL
                    WHERE delivery_id IN (SELECT event_id FROM finished WHERE state <> 'SENDING')
                )
                SELECT state FROM finished
                """.trimIndent(),
            ).param("id", id)
            .param("state", state)
            .param("reason", reason?.name)
            .param("providerId", providerId)
            .query(String::class.java)
            .single()

    private companion object {
        const val RECOVERY_DEADLINE = "least(email_request.created_at + interval '23 hours', email_request.expires_at)"
    }
}
