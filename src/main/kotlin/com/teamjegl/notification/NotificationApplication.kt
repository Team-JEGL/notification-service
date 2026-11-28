package com.teamjegl.notification

import com.teamjegl.notification.adapter.EmailEventListener
import com.teamjegl.notification.adapter.EmailPayloadDecoder
import com.teamjegl.notification.adapter.JdbcDeliveryInbox
import com.teamjegl.notification.adapter.ResendEmailProvider
import com.teamjegl.notification.adapter.SmtpEmailProvider
import com.teamjegl.notification.application.DeliverEmail
import com.teamjegl.notification.application.EmailProvider
import com.teamjegl.notification.application.TerminalDelivery
import org.springframework.beans.factory.annotation.Value
import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.boot.runApplication
import org.springframework.context.annotation.Bean
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.kafka.listener.DefaultErrorHandler
import org.springframework.mail.javamail.JavaMailSender
import org.springframework.util.backoff.FixedBackOff
import tools.jackson.databind.json.JsonMapper
import java.net.URI
import java.net.http.HttpClient
import java.time.Duration
import java.util.Base64
import java.util.concurrent.TimeUnit

@SpringBootApplication(proxyBeanMethods = false)
class NotificationApplication {
    @Bean
    fun emailEventListener(
        mapper: JsonMapper,
        jdbc: JdbcClient,
        provider: EmailProvider,
        @Value("\${notification.payload-key}") key: String,
        @Value("\${notification.request-type}") eventType: String,
        @Value("\${notification.max-attempts}") maxAttempts: Int,
    ): EmailEventListener {
        require(eventType.isNotBlank() && maxAttempts in 1..10)
        val decoder = EmailPayloadDecoder(mapper, Base64.getDecoder().decode(key))
        val delivery = DeliverEmail(JdbcDeliveryInbox(jdbc, maxAttempts), provider)
        return EmailEventListener(mapper, decoder, delivery, eventType)
    }

    @Bean
    @ConditionalOnProperty(name = ["notification.provider"], havingValue = "smtp")
    fun smtpProvider(
        sender: JavaMailSender,
        @Value("\${notification.from}") from: String,
    ): EmailProvider = SmtpEmailProvider(sender, from)

    @Bean
    @ConditionalOnProperty(name = ["notification.provider"], havingValue = "resend")
    fun resendProvider(
        mapper: JsonMapper,
        @Value("\${notification.resend.endpoint}") endpoint: URI,
        @Value("\${notification.resend.api-key}") apiKey: String,
        @Value("\${notification.from}") from: String,
    ): EmailProvider {
        require(endpoint.scheme == "https" && endpoint.host != null && endpoint.userInfo == null)
        require(apiKey.isNotEmpty() && apiKey.all { it in '!'..'~' } && from.isNotBlank())
        val client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build()
        return ResendEmailProvider(client, mapper, endpoint, apiKey, from)
    }

    @Bean
    fun errorHandler(
        template: KafkaTemplate<String, String>,
        @Value("\${notification.dlt-topic}") dlt: String,
        @Value("\${notification.request-topic}") input: String,
        @Value("\${notification.max-attempts}") maxAttempts: Int,
        @Value("\${notification.retry-delay-ms}") retryDelay: Long,
    ): DefaultErrorHandler {
        require(dlt.isNotBlank() && dlt != input && retryDelay in 0..30_000)
        val handler =
            DefaultErrorHandler(
                { record, _ ->
                    val metadata = """{"partition":${record.partition()},"offset":${record.offset()}}"""
                    template.send(dlt, metadata).get(10, TimeUnit.SECONDS)
                },
                FixedBackOff(retryDelay, maxAttempts.toLong() - 1),
            )
        handler.addNotRetryableExceptions(TerminalDelivery::class.java)
        return handler
    }
}

@Suppress("SpreadOperator")
fun main(args: Array<String>) {
    runApplication<NotificationApplication>(*args)
}
