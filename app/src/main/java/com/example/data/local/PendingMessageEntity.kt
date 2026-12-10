package com.example.data.local

import androidx.room.Entity
import androidx.room.PrimaryKey

@Entity(tableName = "pending_outgoing_messages")
data class PendingMessageEntity(
  @PrimaryKey
  val messageId: String,
  val conversationId: String,
  val senderId: String,
  val senderName: String,
  val subscriberId: String,
  val text: String,
  val timestampMillis: Long,
  val replyToId: String? = null,
  val replyToSender: String? = null,
  val replyToPreview: String? = null,
  val isAttachment: Boolean = false,
  val fileId: String = "",
  val fileName: String = "",
  val mimeType: String = "",
  val sizeBytes: Long = 0L,
  val localPathOrUri: String = "",
  val isVoiceNote: Boolean = false,
  val durationSeconds: Long = 0L,
  val isViewOnce: Boolean = false,
  val status: String = STATUS_PENDING,
  val retryCount: Int = 0,
  val failureReason: String? = null,
) {
  companion object {
    const val STATUS_PENDING = "PENDING"
    const val STATUS_SENDING = "SENDING"
    const val STATUS_SENT = "SENT"
    const val STATUS_FAILED = "FAILED"
  }
}
