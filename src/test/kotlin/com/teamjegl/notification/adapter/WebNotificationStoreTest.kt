package com.teamjegl.notification.adapter

import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.jdbc.datasource.DataSourceTransactionManager
import org.springframework.jdbc.datasource.DriverManagerDataSource
import org.springframework.transaction.support.TransactionTemplate
import org.testcontainers.postgresql.PostgreSQLContainer
import tools.jackson.databind.json.JsonMapper
import java.util.UUID

class WebNotificationStoreTest {
    @Test
    fun `duplicate events create one notification and replay is scoped to the recipient`() {
        PostgreSQLContainer("postgres:17.6-alpine").use { postgres ->
            postgres.start()
            val source = DriverManagerDataSource(postgres.jdbcUrl, postgres.username, postgres.password)
            org.flywaydb.core.Flyway
                .configure()
                .dataSource(source)
                .load()
                .migrate()
            val transaction = TransactionTemplate(DataSourceTransactionManager(source))
            val store = WebNotificationStore(JdbcClient.create(source), transaction, JsonMapper(), source)
            val user = UUID.randomUUID()
            val other = UUID.randomUUID()
            val event = UUID.randomUUID()
            store.create(user, event, "BADGE_AWARDED", mapOf("badgeId" to event))
            store.create(user, event, "BADGE_AWARDED", mapOf("badgeId" to event))
            val first = store.list(user, null, 2, true).single()
            assertThat(first.notification.notificationId.version()).isEqualTo(7)
            assertThat(store.markRead(other, first.notification.notificationId)).isNull()
            assertThat(store.position(other, first.notification.notificationId)).isNull()
            val read = store.markRead(user, first.notification.notificationId)
            assertThat(read?.read).isTrue()
            assertThat(store.markRead(user, first.notification.notificationId)).isEqualTo(read)
            assertThat(store.unread(user)).isZero()
            store.create(user, UUID.randomUUID(), "LEVEL_INCREASED", mapOf("newLevel" to 2))
            assertThat(store.replay(user, first.position)).hasSize(1)
            assertThat(store.replay(other, first.position)).isEmpty()
            assertThat(store.list(user, first.position, 2, false)).isEmpty()
        }
    }
}
