package com.example.data.local

import androidx.room.Entity
import androidx.room.Index
import androidx.room.PrimaryKey
import com.example.model.ConversationThread
import com.example.model.ConversationType
import com.example.model.PresenceStatus
import com.example.model.SwarmMember
import com.example.signaling.safeBoolean
import com.example.signaling.safeString
import org.json.JSONArray
import org.json.JSONObject

fun normalizeDirectPeerId(rawPeerId: String): String {
  var value = rawPeerId.trim()
  while (value.startsWith("dm_", ignoreCase = true)) {
    value = value.substring(3).trim()
  }
  return value.lowercase()
}

fun deterministicDirectConversationId(rawPeerId: String): String {
  val norm = normalizeDirectPeerId(rawPeerId)
  return if (norm.isNotBlank()) "dm_$norm" else ""
}

@Entity(
  tableName = "conversations",
  indices = [
    Index(value = ["peerId"], unique = true),
    Index(value = ["isPinned"]),
  ],
)
data class ConversationEntity(
  @PrimaryKey
  val id: String,
  val type: String,
  val title: String,
  val peerId: String? = null,
  val alias: String = "",
  val cellKey: String = "",
  val presence: String = PresenceStatus.OFFLINE.name,
  val membersJson: String = "[]",
  val lastMessagePreview: String = "",
  val lastTimestampMillis: Long = 0L,
  val unreadCount: Int = 0,
  val isMuted: Boolean = false,
  val isPinned: Boolean = false,
  val pinnedMessageId: String? = null,
  val disappearingDurationMillis: Long = 0L,
) {
  fun toConversationThread(): ConversationThread {
    val convType = runCatching { ConversationType.valueOf(type) }.getOrDefault(ConversationType.DIRECT)
    val convPresence = runCatching { PresenceStatus.valueOf(presence) }.getOrDefault(PresenceStatus.OFFLINE)
    val members = decodeMembersJson(membersJson)
    return ConversationThread(
      id = id,
      type = convType,
      title = title,
      peerId = peerId.orEmpty(),
      alias = alias,
      cellKey = cellKey,
      presence = convPresence,
      members = members,
      lastMessagePreview = lastMessagePreview,
      lastTimestampMillis = lastTimestampMillis,
      unreadCount = unreadCount.coerceAtLeast(0),
      isMuted = isMuted,
      isPinned = isPinned,
      pinnedMessageId = pinnedMessageId?.takeIf { it.isNotBlank() },
      disappearingDurationMillis = disappearingDurationMillis.coerceAtLeast(0L),
    )
  }

  companion object {
    fun fromConversationThread(conv: ConversationThread): ConversationEntity {
      val isDirect = conv.type == ConversationType.DIRECT
      val normalizedPeer = if (isDirect) {
        normalizeDirectPeerId(conv.peerId).ifBlank {
          if (conv.id.startsWith("dm_", ignoreCase = true)) normalizeDirectPeerId(conv.id) else ""
        }
      } else {
        ""
      }
      val resolvedId = if (isDirect && normalizedPeer.isNotBlank()) {
        if (conv.id.isBlank() || conv.id.startsWith("dm_", ignoreCase = true)) {
          "dm_$normalizedPeer"
        } else {
          conv.id
        }
      } else {
        conv.id
      }
      return ConversationEntity(
        id = resolvedId,
        type = conv.type.name,
        title = conv.title,
        peerId = if (isDirect && normalizedPeer.isNotBlank()) normalizedPeer else null,
        alias = conv.alias,
        cellKey = conv.cellKey,
        presence = conv.presence.name,
        membersJson = encodeMembersJson(conv.members),
        lastMessagePreview = conv.lastMessagePreview,
        lastTimestampMillis = conv.lastTimestampMillis,
        unreadCount = conv.unreadCount.coerceAtLeast(0),
        isMuted = conv.isMuted,
        isPinned = conv.isPinned,
        pinnedMessageId = conv.pinnedMessageId?.takeIf { it.isNotBlank() },
        disappearingDurationMillis = conv.disappearingDurationMillis.coerceAtLeast(0L),
      )
    }

    private fun encodeMembersJson(members: List<SwarmMember>): String {
      if (members.isEmpty()) return "[]"
      val arr = JSONArray()
      members.forEach { member ->
        arr.put(
          JSONObject().apply {
            put("peerId", member.peerId)
            put("displayName", member.displayName)
            put("isAdmin", member.isAdmin)
            put("presence", member.presence.name)
          }
        )
      }
      return arr.toString()
    }

    private fun decodeMembersJson(raw: String): List<SwarmMember> {
      if (raw.isBlank() || raw == "[]") return emptyList()
      return runCatching {
        val arr = JSONArray(raw)
        buildList {
          for (i in 0 until arr.length()) {
            val o = arr.optJSONObject(i) ?: continue
            val pid = o.safeString("peerId").trim().ifBlank { continue }
            add(
              SwarmMember(
                peerId = pid,
                displayName = o.safeString("displayName", "عضو"),
                isAdmin = o.safeBoolean("isAdmin", false),
                presence = runCatching {
                  PresenceStatus.valueOf(o.safeString("presence", PresenceStatus.OFFLINE.name))
                }.getOrDefault(PresenceStatus.OFFLINE),
              )
            )
          }
        }
      }.getOrDefault(emptyList())
    }
  }
}
