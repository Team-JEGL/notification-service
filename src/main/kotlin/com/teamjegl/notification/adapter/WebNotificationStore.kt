package com.teamjegl.notification.adapter

import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.jdbc.core.RowMapper
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.stereotype.Component
import org.springframework.transaction.support.TransactionTemplate
import tools.jackson.databind.JsonNode
import tools.jackson.databind.json.JsonMapper
import java.time.Instant
import java.util.UUID
import javax.sql.DataSource

data class WebNotification(
    val notificationId: UUID,
    val category: String,
    val params: JsonNode,
    val read: Boolean,
    val createdAt: Instant,
    val readAt: Instant?,
)

data class PositionedNotification(
    val position: Long,
    val notification: WebNotification,
)

@Component
class WebNotificationStore(
    private val jdbc: JdbcClient,
    private val transaction: TransactionTemplate,
    private val mapper: JsonMapper,
    dataSource: DataSource,
) {
    private val streamJdbc = JdbcClient.create(JdbcTemplate(dataSource).apply { queryTimeout = 2 })

    private val rowMapper =
        RowMapper { row, _ ->
            val readAt = row.getTimestamp("read_at")?.toInstant()
            PositionedNotification(
                row.getLong("stream_position"),
                WebNotification(
                    row.getObject("notification_id", UUID::class.java),
                    row.getString("category"),
                    mapper.readTree(row.getString("params")),
                    readAt != null,
                    row.getTimestamp("created_at").toInstant(),
                    readAt,
                ),
            )
        }

    fun create(
        user: UUID,
        event: UUID,
        category: String,
        params: Map<String, Any>,
    ) {
        transaction.executeWithoutResult {
            // Allocate a position only after the previous insert for this user commits.
            jdbc
                .sql("SELECT pg_advisory_xact_lock(hashtextextended(CAST(:user AS text), 0))")
                .param("user", user)
                .query { _, _ -> Unit }
                .single()
            jdbc
                .sql(
                    """
                    INSERT INTO web_notification (notification_id, user_id, event_id, category, params)
                    VALUES (:id, :user, :event, :category, CAST(:params AS jsonb))
                    ON CONFLICT (event_id) DO NOTHING
                    """.trimIndent(),
                ).param("id", newUuidV7())
                .param("user", user)
                .param("event", event)
                .param("category", category)
                .param("params", mapper.writeValueAsString(params))
                .update()
        }
    }

    fun list(
        user: UUID,
        before: Long?,
        limit: Int,
        unreadOnly: Boolean,
    ): List<PositionedNotification> =
        jdbc
            .sql(
                """
                SELECT * FROM web_notification
                WHERE user_id = :user AND stream_position < :before AND (NOT :unreadOnly OR read_at IS NULL)
                ORDER BY stream_position DESC LIMIT :limit
                """.trimIndent(),
            ).param("user", user)
            .param("before", before ?: Long.MAX_VALUE)
            .param("unreadOnly", unreadOnly)
            .param("limit", limit)
            .query(rowMapper)
            .list()

    fun unread(user: UUID): Long =
        jdbc
            .sql("SELECT count(*) FROM web_notification WHERE user_id = :user AND read_at IS NULL")
            .param("user", user)
            .query(Long::class.javaObjectType)
            .single()

    fun markRead(
        user: UUID,
        id: UUID,
    ): WebNotification? =
        jdbc
            .sql(
                """
                UPDATE web_notification SET read_at = COALESCE(read_at, clock_timestamp())
                WHERE user_id = :user AND notification_id = :id
                RETURNING *
                """.trimIndent(),
            ).param("user", user)
            .param("id", id)
            .query(rowMapper)
            .optional()
            .orElse(null)
            ?.notification

    fun position(
        user: UUID,
        id: UUID,
    ): Long? = position(jdbc, user, id)

    private fun position(
        client: JdbcClient,
        user: UUID,
        id: UUID,
    ): Long? =
        client
            .sql("SELECT stream_position FROM web_notification WHERE user_id = :user AND notification_id = :id")
            .param("user", user)
            .param("id", id)
            .query(Long::class.javaObjectType)
            .optional()
            .orElse(null)

    fun streamStart(
        user: UUID,
        cursor: UUID?,
    ): Long? = if (cursor == null) latest(user) else position(streamJdbc, user, cursor)

    private fun latest(user: UUID): Long =
        streamJdbc
            .sql("SELECT COALESCE(max(stream_position), 0) FROM web_notification WHERE user_id = :user")
            .param("user", user)
            .query(Long::class.javaObjectType)
            .single()

    fun replay(
        user: UUID,
        after: Long,
    ): List<PositionedNotification> =
        streamJdbc
            .sql(
                """
                SELECT * FROM web_notification WHERE user_id = :user AND stream_position > :after
                ORDER BY stream_position LIMIT 100
                """.trimIndent(),
            ).param("user", user)
            .param("after", after)
            .query(rowMapper)
            .list()
}
