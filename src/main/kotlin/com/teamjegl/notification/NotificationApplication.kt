package com.teamjegl.notification

import com.teamjegl.notification.adapter.EmailEventListener
import com.teamjegl.notification.adapter.EmailPayloadCrypto
import com.teamjegl.notification.adapter.EmailRequestStore
import com.teamjegl.notification.adapter.JdbcDeliveryInbox
import com.teamjegl.notification.adapter.ResendEmailProvider
import com.teamjegl.notification.adapter.SmtpEmailProvider
import com.teamjegl.notification.application.DeliverEmail
import com.teamjegl.notification.application.EmailProvider
import org.springframework.beans.factory.annotation.Value
import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.boot.runApplication
import org.springframework.context.annotation.Bean
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.mail.javamail.JavaMailSender
import org.springframework.scheduling.annotation.EnableScheduling
import tools.jackson.databind.json.JsonMapper
import java.net.URI
import java.net.http.HttpClient
import java.time.Duration
import java.util.Base64

@SpringBootApplication(proxyBeanMethods = false)
@EnableScheduling
class NotificationApplication {
    @Bean
    fun emailCrypto(
        mapper: JsonMapper,
        @Value("\${notification.payload-key}") key: String,
    ): EmailPayloadCrypto = EmailPayloadCrypto(mapper, Base64.getDecoder().decode(key))

    @Bean
    fun emailEventListener(
        mapper: JsonMapper,
        jdbc: JdbcClient,
        provider: EmailProvider,
        store: EmailRequestStore,
        crypto: EmailPayloadCrypto,
        @Value("\${notification.max-attempts}") maxAttempts: Int,
        @Value("\${notification.retry-delay-ms}") retryDelay: Long,
    ): EmailEventListener {
        require(maxAttempts in 1..10)
        val delivery = DeliverEmail(JdbcDeliveryInbox(jdbc, maxAttempts, retryDelay), provider)
        return EmailEventListener(mapper, store, crypto, delivery)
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
}

@Suppress("SpreadOperator")
fun main(args: Array<String>) {
    runApplication<NotificationApplication>(*args)
}
