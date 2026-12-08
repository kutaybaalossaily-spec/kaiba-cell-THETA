package com.example

import com.example.data.local.PendingMessageDao
import com.example.data.local.PendingMessageEntity
import com.example.data.local.PendingMessageRepository
import com.example.model.MessageDeliveryState
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.runBlocking
import org.junit.Assert.assertEquals
import org.junit.Assert.assertTrue
import org.junit.Test

class StoreAndForwardUnitTest {

  private class FakePendingMessageDao : PendingMessageDao {
    private val store = LinkedHashMap<String, PendingMessageEntity>()
    private val state = MutableStateFlow<List<PendingMessageEntity>>(emptyList())

    private fun publish() {
      state.value = store.values.sortedBy { it.timestampMillis }
    }

    override fun observePendingMessages(): Flow<List<PendingMessageEntity>> =
      state.map { list ->
        list.filter {
          it.status == PendingMessageEntity.STATUS_PENDING ||
            it.status == PendingMessageEntity.STATUS_SENDING
        }
      }

    override suspend fun getPendingMessages(): List<PendingMessageEntity> =
      store.values
        .filter {
          it.status == PendingMessageEntity.STATUS_PENDING ||
            it.status == PendingMessageEntity.STATUS_SENDING
        }
        .sortedBy { it.timestampMillis }

    override suspend fun getAllMessages(): List<PendingMessageEntity> =
      store.values.sortedBy { it.timestampMillis }

    override suspend fun upsertPendingMessage(entity: PendingMessageEntity) {
      store[entity.messageId] = entity
      publish()
    }

    override suspend fun upsertPendingMessages(entities: List<PendingMessageEntity>) {
      entities.forEach { store[it.messageId] = it }
      publish()
    }

    override suspend fun updateStatus(messageId: String, status: String) {
      val current = store[messageId] ?: return
      store[messageId] = current.copy(status = status)
      publish()
    }

    override suspend fun markSentBatch(messageIds: List<String>) {
      messageIds.forEach { id ->
        store[id]?.let { store[id] = it.copy(status = PendingMessageEntity.STATUS_SENT) }
      }
      publish()
    }

    override suspend fun deleteByConversation(conversationId: String) {
      val toRemove = store.values.filter { it.conversationId == conversationId }.map { it.messageId }
      toRemove.forEach { store.remove(it) }
      publish()
    }
  }

  @Test
  fun pendingDeliveryStateDisplaysHourglassAndRanksBelowSent() {
    assertEquals("⏳", MessageDeliveryState.PENDING.symbol)
    assertEquals("⏳", MessageDeliveryState.SENDING.symbol)
    assertEquals("✓", MessageDeliveryState.SENT.symbol)
    assertTrue(MessageDeliveryState.PENDING.rank < MessageDeliveryState.SENT.rank)
  }

  @Test
  fun repositoryStoresPendingAndMarksSentOnFlush() = runBlocking {
    val dao = FakePendingMessageDao()
    val repo = PendingMessageRepository(dao)

    val entity = PendingMessageEntity(
      messageId = "m-100",
      conversationId = "conv-1",
      senderId = "peer-local",
      senderName = "Local",
      subscriberId = "SUB-1",
      text = "Offline hello",
      timestampMillis = 1_000L,
      status = PendingMessageEntity.STATUS_PENDING,
    )
    repo.enqueuePending(entity)

    val queued = repo.getPendingMessages()
    assertEquals(1, queued.size)
    assertEquals(PendingMessageEntity.STATUS_PENDING, queued.first().status)
    assertEquals(1, repo.pendingMessagesFlow.first().size)

    repo.updateStatus("m-100", PendingMessageEntity.STATUS_SENT)

    assertTrue(repo.getPendingMessages().isEmpty())
    assertTrue(repo.pendingMessagesFlow.first().isEmpty())
    val all = repo.getAllRecords()
    assertEquals(1, all.size)
    assertEquals(PendingMessageEntity.STATUS_SENT, all.first().status)
  }
}
