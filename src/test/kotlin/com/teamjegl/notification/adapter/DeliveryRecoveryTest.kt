package com.teamjegl.notification.adapter

import com.teamjegl.notification.application.DeferredDelivery
import org.apache.kafka.clients.consumer.Consumer
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.common.TopicPartition
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import org.mockito.Mockito.mock
import org.mockito.Mockito.never
import org.mockito.Mockito.verify
import org.springframework.core.NestedRuntimeException
import org.springframework.kafka.listener.MessageListenerContainer
import org.springframework.scheduling.TaskScheduler
import java.time.Duration

class DeliveryRecoveryTest {
    @Test
    fun `retry pauses only the failing partition`() {
        val scheduler = mock(TaskScheduler::class.java)
        val handler = DeliveryRecovery().deliveryErrorHandler(mock(DeliveryDeadLetter::class.java), scheduler, 30_000)
        val consumer = mock(Consumer::class.java)
        val container = mock(MessageListenerContainer::class.java)
        val failed = ConsumerRecord("delivery", 0, 2L, "key", "value")
        val other = ConsumerRecord("delivery", 1, 5L, "other-key", "other-value")

        assertThrows<NestedRuntimeException> {
            handler.handleRemaining(DeferredDelivery(Duration.ofMinutes(7)), listOf(failed, other), consumer, container)
        }

        verify(container).pausePartition(TopicPartition("delivery", 0))
        verify(container, never()).pausePartition(TopicPartition("delivery", 1))
        verify(container, never()).pause()
        verify(consumer).seek(TopicPartition("delivery", 0), 2L)
        verify(consumer).seek(TopicPartition("delivery", 1), 5L)
    }
}
