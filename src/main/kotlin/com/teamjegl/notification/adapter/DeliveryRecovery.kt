package com.teamjegl.notification.adapter

import com.teamjegl.notification.application.DeferredDelivery
import com.teamjegl.notification.application.Reason
import com.teamjegl.notification.application.TerminalDelivery
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.springframework.beans.factory.annotation.Value
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.kafka.listener.ContainerPausingBackOffHandler
import org.springframework.kafka.listener.DefaultErrorHandler
import org.springframework.kafka.listener.ListenerContainerPauseService
import org.springframework.kafka.listener.MessageListenerContainer
import org.springframework.scheduling.TaskScheduler
import org.springframework.util.backoff.ExponentialBackOff
import tools.jackson.databind.json.JsonMapper
import java.util.UUID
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
        val handler = DefaultErrorHandler(recoverer::publish, backOff, ProviderPauseHandler(pausing))
        handler.addNotRetryableExceptions(TerminalDelivery::class.java)
        return handler
    }

    @Bean
    fun deliveryDeadLetter(
        mapper: JsonMapper,
        kafka: KafkaTemplate<String, String>,
        store: EmailRequestStore,
        @Value("\${notification.dlt-topic}") dlt: String,
        @Value("\${notification.delivery-topic}") input: String,
    ): DeliveryDeadLetter {
        require(dlt.isNotBlank() && input.isNotBlank() && dlt != input)
        return DeliveryDeadLetter(mapper, kafka, store, dlt)
    }
}

internal class ProviderPauseHandler(
    service: ListenerContainerPauseService,
) : ContainerPausingBackOffHandler(service) {
    override fun onNextBackOff(
        container: MessageListenerContainer?,
        exception: Exception?,
        nextBackOff: Long,
    ) {
        super.onNextBackOff(container, exception, retryDelay(exception, nextBackOff))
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
    private val store: EmailRequestStore,
    private val topic: String,
) {
    fun publish(
        record: ConsumerRecord<*, *>,
        failure: Exception,
    ) {
        val reason = failure.findCause<TerminalDelivery>()?.reason ?: Reason.INVALID_EVENT
        val eventId = (record.key() as? String)?.takeIf(uuidV7::matches)
        if (eventId != null && reason != Reason.INVALID_EVENT) store.forgetPayload(UUID.fromString(eventId))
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
}

private inline fun <reified T : Throwable> Throwable?.findCause(): T? =
    generateSequence(this) { it.cause }.filterIsInstance<T>().firstOrNull()
