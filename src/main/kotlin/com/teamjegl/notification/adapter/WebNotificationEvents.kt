package com.teamjegl.notification.adapter

import com.teamjegl.notification.application.Reason
import com.teamjegl.notification.application.TerminalDelivery
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.springframework.kafka.annotation.KafkaListener
import org.springframework.stereotype.Component
import tools.jackson.core.JacksonException
import tools.jackson.databind.JsonNode
import tools.jackson.databind.json.JsonMapper
import java.time.Instant
import java.time.format.DateTimeParseException
import java.util.UUID

internal const val CHALLENGE_TOPIC = "challenge.participation.events"
internal const val BADGE_TOPIC = "badge.award.events"
internal const val LEVEL_TOPIC = "reward.level.events"

@Component
class WebNotificationEvents(
    private val mapper: JsonMapper,
    private val store: WebNotificationStore,
) {
    @KafkaListener(
        topics = [CHALLENGE_TOPIC, BADGE_TOPIC, LEVEL_TOPIC],
        groupId = "\${notification.consumer-group}.web",
    )
    fun consume(record: ConsumerRecord<String, String>) {
        val event =
            try {
                mapper.readTree(record.value().orEmpty())
            } catch (_: JacksonException) {
                invalid()
            }
        val type = event.path("type").asString("")
        val kind = EventKind.entries.firstOrNull { it.type == type } ?: return
        val data = event.path("data")
        val key = id(data, kind.aggregateField)
        validateEnvelope(event, record, kind, key)
        val user = id(data, "userId")
        val params =
            when (kind) {
                EventKind.CHALLENGE -> mapOf("challengeId" to id(data, "challengeId"))
                EventKind.BADGE -> mapOf("badgeId" to id(data, "badgeId"))
                EventKind.LEVEL -> mapOf("newLevel" to level(data))
            }
        store.create(user, id(event, "id"), kind.category, params)
    }

    private fun validateEnvelope(
        event: JsonNode,
        record: ConsumerRecord<String, String>,
        kind: EventKind,
        key: UUID,
    ) {
        val time = event.path("time").asString("")
        try {
            if (!time.endsWith("Z")) invalid()
            Instant.parse(time)
        } catch (_: DateTimeParseException) {
            invalid()
        }
        val schema = "urn:team-jegl:contracts:${kind.service}:event:${kind.type}"
        val attributes =
            mapOf(
                "specversion" to "1.0",
                "datacontenttype" to "application/json",
                "dataschema" to schema,
                "source" to "/${kind.service}",
                "subject" to "${kind.aggregate}/$key",
                "partitionkey" to key.toString(),
            )
        if (record.topic() != kind.topic || record.key() != key.toString() ||
            attributes.any { (name, expected) -> event.path(name).asString("") != expected }
        ) {
            invalid()
        }
    }

    private fun id(
        node: JsonNode,
        field: String,
    ): UUID {
        val value = node.path(field).asString("")
        if (!uuidV7.matches(value)) invalid()
        return UUID.fromString(value)
    }

    private fun level(data: JsonNode): Int {
        val previous = levelNumber(data.path("previousLevel"), minimum = 0)
        val current = levelNumber(data.path("newLevel"), minimum = 1)
        if (current <= previous) invalid()
        return current
    }

    private fun levelNumber(
        value: JsonNode,
        minimum: Int,
    ): Int {
        if (!value.isIntegralNumber || !value.canConvertToInt() || value.asInt() < minimum) invalid()
        return value.asInt()
    }

    private fun invalid(): Nothing = throw TerminalDelivery(Reason.INVALID_EVENT)

    private enum class EventKind(
        val type: String,
        val topic: String,
        val service: String,
        val aggregate: String,
        val aggregateField: String,
        val category: String,
    ) {
        CHALLENGE(
            "challenge.participation.completed.v1",
            CHALLENGE_TOPIC,
            "challenge-service",
            "participation",
            "participationId",
            "CHALLENGE_COMPLETED",
        ),
        BADGE("badge.award.granted.v1", BADGE_TOPIC, "badge-service", "award", "awardId", "BADGE_AWARDED"),
        LEVEL(
            "reward.level.increased.v1",
            LEVEL_TOPIC,
            "reward-service",
            "user-level",
            "userId",
            "LEVEL_INCREASED",
        ),
    }
}
