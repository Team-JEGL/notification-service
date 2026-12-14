package com.teamjegl.notification.adapter

import com.teamjegl.notification.application.TerminalDelivery
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import org.mockito.Mockito.mock
import org.mockito.Mockito.verify
import org.mockito.Mockito.verifyNoInteractions
import tools.jackson.databind.json.JsonMapper
import java.util.UUID

class WebNotificationEventsTest {
    private val mapper = JsonMapper()
    private val store = mock(WebNotificationStore::class.java)
    private val events = WebNotificationEvents(mapper, store)

    private fun record(
        previous: String,
        new: String,
    ): ConsumerRecord<String, String> {
        val fixture = checkNotNull(javaClass.getResource("/web-notification/level-increased.json")).readText()
        val body =
            fixture
                .replace("\"previousLevel\": 1", "\"previousLevel\": $previous")
                .replace("\"newLevel\": 2", "\"newLevel\": $new")
        return ConsumerRecord(LEVEL_TOPIC, 0, 0L, "01a22161-fe80-7000-8000-00000000a001", body)
    }

    @Test
    fun `reversed equal and non positive levels are terminal and create nothing`() {
        listOf("3" to "2", "2" to "2", "0" to "0", "1" to "0", "-1" to "1", "-1" to "-2", "1" to "2.5", "\"1\"" to "2")
            .forEach { (previous, new) ->
                assertThatThrownBy { events.consume(record(previous, new)) }.isInstanceOf(TerminalDelivery::class.java)
            }
        verifyNoInteractions(store)
    }

    @Test
    fun `increasing level creates one notification`() {
        events.consume(record("1", "2"))
        verify(store).create(
            UUID.fromString("01a22161-fe80-7000-8000-00000000a001"),
            UUID.fromString("01a22161-fe80-7000-8000-0000000ee008"),
            "LEVEL_INCREASED",
            mapOf("newLevel" to 2),
        )
    }

    @Test
    fun `first level from zero is accepted`() {
        events.consume(record("0", "1"))
        verify(store).create(
            UUID.fromString("01a22161-fe80-7000-8000-00000000a001"),
            UUID.fromString("01a22161-fe80-7000-8000-0000000ee008"),
            "LEVEL_INCREASED",
            mapOf("newLevel" to 1),
        )
    }
}
