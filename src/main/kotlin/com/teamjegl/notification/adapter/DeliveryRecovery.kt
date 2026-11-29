package com.teamjegl.notification.adapter

import com.teamjegl.notification.application.DeferredDelivery
import com.teamjegl.notification.application.Reason
import com.teamjegl.notification.application.TerminalDelivery
import org.apache.kafka.clients.consumer.Consumer
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.common.TopicPartition
import org.springframework.beans.factory.annotation.Value
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.kafka.listener.ConsumerRecordRecoverer
import org.springframework.kafka.listener.ContainerPausingBackOffHandler
import org.springframework.kafka.listener.DefaultErrorHandler
import org.springframework.kafka.listener.ListenerContainerPauseService
import org.springframework.kafka.listener.MessageListenerContainer
import org.springframework.scheduling.TaskScheduler
import org.springframework.util.backoff.ExponentialBackOff
import tools.jackson.core.JacksonException
import tools.jackson.databind.json.JsonMapper
import java.util.concurrent.TimeUnit

@Configuration(proxyBeanMethods = false)
class DeliveryRecovery {
    @Bean
    fun deliveryErrorHandler(
        recoverer: DeliveryDeadLetter,
        scheduler: TaskScheduler,
        @Value("\${notification.retry-delay-ms}") retryDelay: Long,
    ): DefaultErrorHandler {
        require(retryDelay in 1..900_000)
        val backOff = ExponentialBackOff(retryDelay, 2.0).apply { maxInterval = 900_000 }
        val pausing = ListenerContainerPauseService(null, scheduler)
        val handler = PartitionRetryHandler(recoverer::publish, backOff, pausing)
        handler.addNotRetryableExceptions(TerminalDelivery::class.java)
        return handler
    }

    @Bean
    fun deliveryDeadLetter(
        mapper: JsonMapper,
        kafka: KafkaTemplate<String, String>,
        @Value("\${notification.dlt-topic}") dlt: String,
        @Value("\${notification.delivery-topic}") input: String,
    ): DeliveryDeadLetter {
        require(dlt.isNotBlank() && input.isNotBlank() && dlt != input)
        return DeliveryDeadLetter(mapper, kafka, dlt)
    }
}

// Spring's seek-based error handler passes the exception, rather than the record, to the backoff callback.
private val failedPartition = ScopedValue.newInstance<TopicPartition>()

private class PartitionRetryHandler(
    recoverer: ConsumerRecordRecoverer,
    backOff: ExponentialBackOff,
    pausing: ListenerContainerPauseService,
) : DefaultErrorHandler(recoverer, backOff, PartitionPauseHandler(pausing)) {
    override fun handleRemaining(
        thrownException: Exception,
        records: List<ConsumerRecord<*, *>>,
        consumer: Consumer<*, *>,
        container: MessageListenerContainer,
    ) {
        val failed = records.first()
        ScopedValue
            .where(failedPartition, TopicPartition(failed.topic(), failed.partition()))
            .run { super.handleRemaining(thrownException, records, consumer, container) }
    }
}

private class PartitionPauseHandler(
    service: ListenerContainerPauseService,
) : ContainerPausingBackOffHandler(service) {
    override fun onNextBackOff(
        container: MessageListenerContainer?,
        exception: Exception?,
        nextBackOff: Long,
    ) {
        super.onNextBackOff(checkNotNull(container), failedPartition.get(), retryDelay(exception, nextBackOff))
    }
}

internal fun retryDelay(
    failure: Throwable?,
    infrastructureDelay: Long,
): Long {
    val deferred = failure.findCause<DeferredDelivery>() ?: return infrastructureDelay
    return deferred.delay.toMillis().coerceAtLeast(1)
}

class DeliveryDeadLetter(
    private val mapper: JsonMapper,
    private val kafka: KafkaTemplate<String, String>,
    private val topic: String,
) {
    fun publish(
        record: ConsumerRecord<*, *>,
        failure: Exception,
    ) {
        val reason = failure.findCause<TerminalDelivery>()?.reason ?: Reason.INVALID_EVENT
        val eventId = eventId(record)?.takeIf(uuidV7::matches)
        val pointer =
            mapOf(
                "topic" to record.topic(),
                "partition" to record.partition(),
                "offset" to record.offset(),
                "eventId" to eventId,
                "reason" to reason.name,
            )
        val payload = mapper.writeValueAsString(pointer)
        val sent = if (eventId == null) kafka.send(topic, payload) else kafka.send(topic, eventId, payload)
        sent.get(10, TimeUnit.SECONDS)
    }

    private fun eventId(record: ConsumerRecord<*, *>): String? =
        when (record.topic()) {
            CHALLENGE_TOPIC, BADGE_TOPIC, LEVEL_TOPIC -> {
                val payload = record.value() as? String
                try {
                    payload?.let { mapper.readTree(it).path("id").asString("") }
                } catch (_: JacksonException) {
                    null
                }
            }

            else -> {
                record.key() as? String
            }
        }
}

private inline fun <reified T : Throwable> Throwable?.findCause(): T? =
    generateSequence(this) { it.cause }.filterIsInstance<T>().firstOrNull()
