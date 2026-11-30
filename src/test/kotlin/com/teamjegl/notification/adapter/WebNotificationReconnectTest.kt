package com.teamjegl.notification.adapter

import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import org.mockito.Mockito.mock
import org.mockito.Mockito.verifyNoInteractions
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.jdbc.datasource.DataSourceTransactionManager
import org.springframework.jdbc.datasource.DriverManagerDataSource
import org.springframework.security.oauth2.jwt.Jwt
import org.springframework.transaction.support.TransactionTemplate
import org.testcontainers.postgresql.PostgreSQLContainer
import tools.jackson.databind.json.JsonMapper
import java.time.Instant
import java.util.UUID

class WebNotificationReconnectTest {
    @ParameterizedTest
    @ValueSource(strings = ["", "not-a-uuid", "00000000-0000-4000-8000-000000000001"])
    fun `malformed and non-v7 cursors fail before opening the stream`(cursor: String) {
        val store = mock(WebNotificationStore::class.java)
        val stream = mock(WebNotificationStream::class.java)
        val api = WebNotificationApi(store, stream)

        val failure = assertThrows<ApiFailure> { api.stream(token(UUID.randomUUID()), cursor) }

        assertThat(failure.problem).isEqualTo(ApiProblem.INVALID)
        verifyNoInteractions(store, stream)
    }

    @Test
    fun `omitting the cursor starts after the latest saved notification for the recipient`() {
        withStore { store ->
            val user = UUID.randomUUID()
            store.create(user, UUID.randomUUID(), "LEVEL_INCREASED", mapOf("newLevel" to 2))
            store.create(user, UUID.randomUUID(), "LEVEL_INCREASED", mapOf("newLevel" to 3))
            store.create(UUID.randomUUID(), UUID.randomUUID(), "LEVEL_INCREASED", mapOf("newLevel" to 4))
            val latest = store.list(user, null, 1, false).single()

            assertThat(store.streamStart(user, null)).isEqualTo(latest.position)
        }
    }

    @Test
    fun `another recipient's event ID is rejected as an invalid stream cursor`() {
        withStore { store ->
            val owner = UUID.randomUUID()
            store.create(owner, UUID.randomUUID(), "LEVEL_INCREASED", mapOf("newLevel" to 2))
            val saved = store.list(owner, null, 1, false).single()
            val cursor = saved.notification.notificationId
            assertThat(store.streamStart(owner, cursor)).isEqualTo(saved.position)
            val api = WebNotificationApi(store, WebNotificationStream(store, JsonMapper()))

            val failure = assertThrows<ApiFailure> { api.stream(token(UUID.randomUUID()), cursor.toString()) }

            assertThat(failure.problem).isEqualTo(ApiProblem.INVALID)
        }
    }

    private fun withStore(test: (WebNotificationStore) -> Unit) {
        PostgreSQLContainer("postgres:17.6-alpine").use { postgres ->
            postgres.start()
            val source = DriverManagerDataSource(postgres.jdbcUrl, postgres.username, postgres.password)
            org.flywaydb.core.Flyway
                .configure()
                .dataSource(source)
                .load()
                .migrate()
            val transaction = TransactionTemplate(DataSourceTransactionManager(source))
            test(WebNotificationStore(JdbcClient.create(source), transaction, JsonMapper(), source))
        }
    }

    private fun token(user: UUID): Jwt =
        Jwt
            .withTokenValue("token")
            .header("alg", "RS256")
            .subject(user.toString())
            .expiresAt(Instant.now().plusSeconds(10))
            .build()
}
