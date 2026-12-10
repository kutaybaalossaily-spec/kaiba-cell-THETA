package com.example.data.local

import androidx.room.Dao
import androidx.room.Insert
import androidx.room.OnConflictStrategy
import androidx.room.Query
import kotlinx.coroutines.flow.Flow

@Dao
interface PendingMessageDao {
  @Query(
    "SELECT * FROM pending_outgoing_messages " +
      "WHERE status IN ('PENDING', 'SENDING') " +
      "ORDER BY timestampMillis ASC"
  )
  fun observePendingMessages(): Flow<List<PendingMessageEntity>>

  @Query(
    "SELECT * FROM pending_outgoing_messages " +
      "WHERE status IN ('PENDING', 'SENDING') " +
      "ORDER BY timestampMillis ASC"
  )
  suspend fun getPendingMessages(): List<PendingMessageEntity>

  @Query(
    "SELECT * FROM pending_outgoing_messages " +
      "WHERE status IN ('PENDING', 'SENDING') AND isAttachment = 0 " +
      "ORDER BY timestampMillis ASC"
  )
  suspend fun getPendingTextMessages(): List<PendingMessageEntity>

  @Query(
    "SELECT * FROM pending_outgoing_messages " +
      "WHERE status IN ('PENDING', 'SENDING') AND isAttachment = 1 " +
      "ORDER BY timestampMillis ASC"
  )
  suspend fun getPendingFileMessages(): List<PendingMessageEntity>

  @Query("SELECT * FROM pending_outgoing_messages ORDER BY timestampMillis ASC")
  suspend fun getAllMessages(): List<PendingMessageEntity>

  @Insert(onConflict = OnConflictStrategy.REPLACE)
  suspend fun upsertPendingMessage(entity: PendingMessageEntity)

  @Insert(onConflict = OnConflictStrategy.REPLACE)
  suspend fun upsertPendingMessages(entities: List<PendingMessageEntity>)

  @Query("UPDATE pending_outgoing_messages SET status = :status, failureReason = NULL WHERE messageId = :messageId")
  suspend fun updateStatus(messageId: String, status: String)

  @Query("UPDATE pending_outgoing_messages SET status = :status, retryCount = :retryCount WHERE messageId = :messageId")
  suspend fun updateStatusAndRetry(messageId: String, status: String, retryCount: Int)

  @Query(
    "UPDATE pending_outgoing_messages " +
      "SET status = :status, retryCount = :retryCount, failureReason = :failureReason " +
      "WHERE messageId = :messageId"
  )
  suspend fun updateStatusAndFailure(
    messageId: String,
    status: String,
    retryCount: Int,
    failureReason: String?,
  )

  @Query("UPDATE pending_outgoing_messages SET status = 'PENDING' WHERE status = 'SENDING'")
  suspend fun resetStuckSendingToPending()

  @Query("UPDATE pending_outgoing_messages SET status = 'SENT', failureReason = NULL WHERE messageId IN (:messageIds)")
  suspend fun markSentBatch(messageIds: List<String>)

  @Query("DELETE FROM pending_outgoing_messages WHERE messageId = :messageId")
  suspend fun deleteByMessageId(messageId: String)

  @Query("DELETE FROM pending_outgoing_messages WHERE conversationId = :conversationId")
  suspend fun deleteByConversation(conversationId: String)
}
