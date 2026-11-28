package com.teamjegl.notification.adapter

import com.teamjegl.notification.application.Email
import jakarta.mail.internet.AddressException
import jakarta.mail.internet.InternetAddress
import tools.jackson.databind.JsonNode
import java.net.URI
import java.time.Instant
import java.time.format.DateTimeParseException

enum class EmailTemplate { EMAIL_VERIFICATION, PASSWORD_RESET }

class EmailInput(
    private val userId: String,
    private val recipient: String,
    private val template: EmailTemplate,
    private val locale: String,
    private val actionUrl: String,
    val expiresAt: Instant,
) {
    fun canonical(): Map<String, Any> =
        mapOf(
            "userId" to userId,
            "recipient" to recipient,
            "template" to template.name,
            "locale" to locale,
            "params" to mapOf("actionUrl" to actionUrl, "expiresAt" to expiresAt.toString()),
        )

    fun render(): Email {
        val korean = locale.substringBefore('-') == "ko"
        val subject =
            when (template) {
                EmailTemplate.EMAIL_VERIFICATION -> if (korean) "이메일 주소 인증" else "Verify your email address"
                EmailTemplate.PASSWORD_RESET -> if (korean) "비밀번호 재설정" else "Reset your password"
            }
        val expiryLabel = if (korean) "만료 시각" else "Expires at"
        return Email(recipient, subject, "$subject\n\n$actionUrl\n\n$expiryLabel: $expiresAt")
    }

    companion object {
        private val localePattern = Regex("[a-z]{2,3}(-[A-Z]{2})?")
        private val fields = setOf("userId", "recipient", "template", "locale", "params")
        private val paramsFields = setOf("actionUrl", "expiresAt")

        fun parse(body: JsonNode): EmailInput {
            val params = body.path("params")
            validate(body.isObject && body.propertyNames().toSet() == fields)
            validate(params.isObject && params.propertyNames().toSet() == paramsFields)
            val userId = body.text("userId")
            val recipient = body.text("recipient")
            val locale = body.text("locale")
            val actionUrl = params.text("actionUrl")
            validate(uuidV7.matches(userId) && localePattern.matches(locale))
            validate(validAddress(recipient) && validUrl(actionUrl))
            val templateName = body.text("template")
            val template =
                EmailTemplate.entries.firstOrNull { it.name == templateName } ?: throw ApiFailure(ApiProblem.INVALID)
            return EmailInput(userId, recipient, template, locale, actionUrl, parseExpiry(params.text("expiresAt")))
        }

        private fun parseExpiry(value: String): Instant =
            try {
                validate(value.endsWith('Z'))
                Instant.parse(value)
            } catch (_: DateTimeParseException) {
                throw ApiFailure(ApiProblem.INVALID)
            }

        private fun validAddress(value: String): Boolean =
            try {
                val address = InternetAddress(value, true)
                address.validate()
                value.length <= 254 && value == address.address && !address.isGroup
            } catch (_: AddressException) {
                false
            }

        private fun validUrl(value: String): Boolean =
            try {
                val uri = URI.create(value)
                val https = uri.scheme.equals("https", ignoreCase = true)
                value.length <= 4096 && https && uri.host != null && uri.userInfo == null
            } catch (_: IllegalArgumentException) {
                false
            }

        private fun JsonNode.text(name: String): String =
            path(name).takeIf { it.isString }?.asString() ?: throw ApiFailure(ApiProblem.INVALID)

        private fun validate(condition: Boolean) {
            if (!condition) throw ApiFailure(ApiProblem.INVALID)
        }
    }
}
