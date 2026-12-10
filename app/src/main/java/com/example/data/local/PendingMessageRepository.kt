package com.example.data.local

import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.withContext

class PendingMessageRepository(
  private val dao: PendingMessageDao,
) {
  val pendingMessagesFlow: Flow<List<PendingMessageEntity>> = dao.observePendingMessages()

  suspend fun enqueuePending(entity: PendingMessageEntity) = withContext(Dispatchers.IO) {
    dao.upsertPendingMessage(entity)
  }

  suspend fun enqueuePendingBatch(entities: List<PendingMessageEntity>) = withContext(Dispatchers.IO) {
    if (entities.isEmpty()) return@withContext
    dao.upsertPendingMessages(entities)
  }

  suspend fun getPendingMessages(): List<PendingMessageEntity> = withContext(Dispatchers.IO) {
    dao.getPendingMessages()
  }

  suspend fun getPendingTextMessages(): List<PendingMessageEntity> = withContext(Dispatchers.IO) {
    dao.getPendingTextMessages()
  }

  suspend fun getPendingFileMessages(): List<PendingMessageEntity> = withContext(Dispatchers.IO) {
    dao.getPendingFileMessages()
  }

  suspend fun getAllRecords(): List<PendingMessageEntity> = withContext(Dispatchers.IO) {
    dao.getAllMessages()
  }

  suspend fun updateStatus(messageId: String, status: String) = withContext(Dispatchers.IO) {
    dao.updateStatus(messageId, status)
  }

  suspend fun updateStatusAndRetry(messageId: String, status: String, retryCount: Int) = withContext(Dispatchers.IO) {
    dao.updateStatusAndRetry(messageId, status, retryCount)
  }

  suspend fun updateStatusAndFailure(
    messageId: String,
    status: String,
    retryCount: Int,
    failureReason: String?,
  ) = withContext(Dispatchers.IO) {
    dao.updateStatusAndFailure(messageId, status, retryCount, failureReason)
  }

  suspend fun resetStuckSendingToPending() = withContext(Dispatchers.IO) {
    dao.resetStuckSendingToPending()
  }

  suspend fun markMessagesSent(messageIds: List<String>) = withContext(Dispatchers.IO) {
    if (messageIds.isEmpty()) return@withContext
    dao.markSentBatch(messageIds)
  }

  suspend fun deleteByMessageId(messageId: String) = withContext(Dispatchers.IO) {
    dao.deleteByMessageId(messageId)
  }

  suspend fun deleteByConversation(conversationId: String) = withContext(Dispatchers.IO) {
    dao.deleteByConversation(conversationId)
  }
}
