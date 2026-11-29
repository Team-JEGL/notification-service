package com.teamjegl.notification.adapter

import com.teamjegl.notification.application.Email
import com.teamjegl.notification.application.EmailProvider
import com.teamjegl.notification.application.Reason
import com.teamjegl.notification.application.RetryableDelivery
import com.teamjegl.notification.application.TerminalDelivery
import jakarta.mail.Message
import jakarta.mail.MessagingException
import jakarta.mail.internet.InternetAddress
import org.springframework.mail.MailAuthenticationException
import org.springframework.mail.MailException
import org.springframework.mail.MailSendException
import org.springframework.mail.javamail.JavaMailSender
import tools.jackson.databind.json.JsonMapper
import java.io.IOException
import java.net.ConnectException
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration
import java.time.Instant
import java.time.ZonedDateTime
import java.time.format.DateTimeFormatter
import java.time.format.DateTimeParseException
import java.util.UUID

class SmtpEmailProvider(
    private val sender: JavaMailSender,
    private val from: String,
) : EmailProvider {
    override fun send(
        id: UUID,
        email: Email,
    ): String? {
        try {
            val message = sender.createMimeMessage()
            message.setFrom(InternetAddress(from, true))
            message.setRecipients(Message.RecipientType.TO, arrayOf(InternetAddress(email.recipient, true)))
            message.setSubject(email.subject, "UTF-8")
            message.setText(email.text, "UTF-8")
            sender.send(message)
            return null
        } catch (failure: MailSendException) {
            if (generateSequence<Throwable>(failure) { it.cause }.any { it is ConnectException }) {
                throw RetryableDelivery(Reason.PROVIDER_TEMPORARY)
            }
            throw TerminalDelivery(Reason.ACCEPTANCE_UNKNOWN)
        } catch (_: MailAuthenticationException) {
            throw RetryableDelivery(Reason.PROVIDER_CONFIGURATION)
        } catch (_: MailException) {
            throw TerminalDelivery(Reason.ACCEPTANCE_UNKNOWN)
        } catch (_: MessagingException) {
            throw TerminalDelivery(Reason.PROVIDER_REJECTED)
        }
    }
}

class ResendEmailProvider(
    private val client: HttpClient,
    private val mapper: JsonMapper,
    private val endpoint: URI,
    private val apiKey: String,
    private val from: String,
) : EmailProvider {
    override fun send(
        id: UUID,
        email: Email,
    ): String? {
        val body =
            mapper.writeValueAsBytes(
                mapOf(
                    "from" to from,
                    "to" to listOf(email.recipient),
                    "subject" to email.subject,
                    "text" to email.text,
                ),
            )
        val request =
            HttpRequest
                .newBuilder(endpoint)
                .timeout(Duration.ofSeconds(10))
                .header("Authorization", "Bearer $apiKey")
                .header("Idempotency-Key", id.toString())
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofByteArray(body))
                .build()
        val response =
            try {
                client.send(request, HttpResponse.BodyHandlers.ofString())
            } catch (_: IOException) {
                throw RetryableDelivery(Reason.ACCEPTANCE_UNKNOWN)
            } catch (_: InterruptedException) {
                Thread.currentThread().interrupt()
                throw TerminalDelivery(Reason.ACCEPTANCE_UNKNOWN)
            }
        val retryAfterHeader = response.headers().firstValue("Retry-After").orElse("")
        return when (response.statusCode()) {
            in 200..299 -> receipt(response.body())
            401, 403 -> throw RetryableDelivery(Reason.PROVIDER_CONFIGURATION)
            429 -> throw RetryableDelivery(Reason.RATE_LIMITED, retryAfter(retryAfterHeader))
            409, in 500..599 -> throw RetryableDelivery(Reason.ACCEPTANCE_UNKNOWN)
            else -> throw TerminalDelivery(Reason.PROVIDER_REJECTED)
        }
    }

    private fun receipt(body: String): String =
        try {
            mapper
                .readTree(body)
                .path("id")
                .asString()
                .takeIf { PROVIDER_ID.matches(it) }
                ?: throw TerminalDelivery(Reason.ACCEPTANCE_UNKNOWN)
        } catch (_: tools.jackson.core.JacksonException) {
            throw TerminalDelivery(Reason.ACCEPTANCE_UNKNOWN)
        }

    private fun retryAfter(header: String): Duration {
        header.trim().toLongOrNull()?.let { return Duration.ofSeconds(it.coerceAtLeast(0)) }
        return try {
            val date = ZonedDateTime.parse(header, DateTimeFormatter.RFC_1123_DATE_TIME)
            Duration.between(Instant.now(), date.toInstant()).coerceAtLeast(Duration.ZERO)
        } catch (_: DateTimeParseException) {
            Duration.ZERO
        }
    }

    private companion object {
        val PROVIDER_ID = Regex("[a-zA-Z0-9_-]{1,128}")
    }
}
