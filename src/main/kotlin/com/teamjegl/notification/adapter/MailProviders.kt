package com.teamjegl.notification.adapter

import com.teamjegl.notification.application.Email
import com.teamjegl.notification.application.EmailProvider
import com.teamjegl.notification.application.RetryableDelivery
import com.teamjegl.notification.application.TerminalDelivery
import jakarta.mail.internet.InternetAddress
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
import java.util.UUID

class SmtpEmailProvider(
    private val sender: JavaMailSender,
    private val from: String,
) : EmailProvider {
    override fun send(id: UUID, email: Email) {
        val message = sender.createMimeMessage()
        message.setFrom(InternetAddress(from, true))
        message.setRecipients(jakarta.mail.Message.RecipientType.TO, arrayOf(InternetAddress(email.recipient, true)))
        message.setSubject(email.subject, "UTF-8")
        message.setText(email.text, "UTF-8")
        try {
            sender.send(message)
        } catch (failure: MailException) {
            if (failure is MailSendException && generateSequence<Throwable>(failure) { it.cause }.any { it is ConnectException }) {
                throw RetryableDelivery()
            }
            throw TerminalDelivery()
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
    override fun send(id: UUID, email: Email) {
        val body =
            mapper.writeValueAsBytes(
                mapOf("from" to from, "to" to listOf(email.recipient), "subject" to email.subject, "text" to email.text),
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
        val status =
            try {
                client.send(request, HttpResponse.BodyHandlers.discarding()).statusCode()
            } catch (_: ConnectException) {
                throw RetryableDelivery()
            } catch (_: IOException) {
                throw TerminalDelivery()
            } catch (_: InterruptedException) {
                Thread.currentThread().interrupt()
                throw TerminalDelivery()
            }
        when (status) {
            in 200..299 -> Unit
            429 -> throw RetryableDelivery()
            else -> throw TerminalDelivery()
        }
    }
}
