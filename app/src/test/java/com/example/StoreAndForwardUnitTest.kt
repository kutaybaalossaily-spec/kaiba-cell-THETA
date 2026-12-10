package com.example

import com.example.data.local.PendingMessageDao
import com.example.data.local.PendingMessageEntity
import com.example.data.local.PendingMessageRepository
import com.example.model.MessageDeliveryState
import com.example.model.PresenceStatus
import com.example.service.PresenceLivenessPolicy
import com.example.webrtc.DataChannelHeartbeatPolicy
import com.example.webrtc.FileTransferProgressThrottle
import com.example.webrtc.awaitDataChannelBufferBelowThreshold
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.runBlocking
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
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

    override suspend fun getPendingTextMessages(): List<PendingMessageEntity> =
      store.values
        .filter {
          (it.status == PendingMessageEntity.STATUS_PENDING ||
            it.status == PendingMessageEntity.STATUS_SENDING) &&
            !it.isAttachment
        }
        .sortedBy { it.timestampMillis }

    override suspend fun getPendingFileMessages(): List<PendingMessageEntity> =
      store.values
        .filter {
          (it.status == PendingMessageEntity.STATUS_PENDING ||
            it.status == PendingMessageEntity.STATUS_SENDING) &&
            it.isAttachment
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
      store[messageId] = current.copy(status = status, failureReason = null)
      publish()
    }

    override suspend fun updateStatusAndRetry(messageId: String, status: String, retryCount: Int) {
      val current = store[messageId] ?: return
      store[messageId] = current.copy(status = status, retryCount = retryCount)
      publish()
    }

    override suspend fun updateStatusAndFailure(
      messageId: String,
      status: String,
      retryCount: Int,
      failureReason: String?,
    ) {
      val current = store[messageId] ?: return
      store[messageId] = current.copy(status = status, retryCount = retryCount, failureReason = failureReason)
      publish()
    }

    override suspend fun resetStuckSendingToPending() {
      store.keys.toList().forEach { id ->
        val current = store[id] ?: return@forEach
        if (current.status == PendingMessageEntity.STATUS_SENDING) {
          store[id] = current.copy(status = PendingMessageEntity.STATUS_PENDING)
        }
      }
      publish()
    }

    override suspend fun markSentBatch(messageIds: List<String>) {
      messageIds.forEach { id ->
        store[id]?.let { store[id] = it.copy(status = PendingMessageEntity.STATUS_SENT, failureReason = null) }
      }
      publish()
    }

    override suspend fun deleteByMessageId(messageId: String) {
      if (store.remove(messageId) != null) publish()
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
    assertEquals("!", MessageDeliveryState.FAILED.symbol)
    assertEquals("✓", MessageDeliveryState.SENT.symbol)
    assertTrue(MessageDeliveryState.FAILED.rank < MessageDeliveryState.PENDING.rank)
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

  @Test
  fun repositorySeparatesTextAndFileQueuesAndMarksFailedAfterRetries() = runBlocking {
    val dao = FakePendingMessageDao()
    val repo = PendingMessageRepository(dao)

    repo.enqueuePending(
      PendingMessageEntity(
        messageId = "txt-1",
        conversationId = "conv-1",
        senderId = "peer-local",
        senderName = "Local",
        subscriberId = "SUB-1",
        text = "Text msg",
        timestampMillis = 1_000L,
        status = PendingMessageEntity.STATUS_PENDING,
        isAttachment = false,
      ),
    )
    repo.enqueuePending(
      PendingMessageEntity(
        messageId = "file-1",
        conversationId = "conv-1",
        senderId = "peer-local",
        senderName = "Local",
        subscriberId = "SUB-1",
        text = "[photo.jpg]",
        timestampMillis = 2_000L,
        status = PendingMessageEntity.STATUS_SENDING,
        isAttachment = true,
        fileId = "att-1",
        fileName = "photo.jpg",
        mimeType = "image/jpeg",
        sizeBytes = 2048L,
        localPathOrUri = "/tmp/photo.jpg",
      ),
    )

    assertEquals(listOf("txt-1"), repo.getPendingTextMessages().map { it.messageId })
    assertEquals(listOf("file-1"), repo.getPendingFileMessages().map { it.messageId })

    repo.resetStuckSendingToPending()
    assertEquals(
      PendingMessageEntity.STATUS_PENDING,
      repo.getPendingFileMessages().single().status,
    )

    repo.updateStatusAndRetry("file-1", PendingMessageEntity.STATUS_FAILED, 4)

    assertTrue(repo.getPendingFileMessages().isEmpty())
    assertEquals(listOf("txt-1"), repo.getPendingTextMessages().map { it.messageId })
    val storedFile = repo.getAllRecords().first { it.messageId == "file-1" }
    assertEquals(PendingMessageEntity.STATUS_FAILED, storedFile.status)
    assertEquals(4, storedFile.retryCount)
  }

  @Test
  fun dataChannelBackpressureWaitsUntilBufferedAmountDropsBelowOneMb() = runBlocking {
    var pollCount = 0
    val threshold = 1L * 1024L * 1024L
    val ready = awaitDataChannelBufferBelowThreshold(
      isChannelOpen = { true },
      bufferedAmountProvider = {
        pollCount += 1
        if (pollCount < 3) threshold + 512L else threshold - 1024L
      },
      thresholdBytes = threshold,
      pollDelayMs = 1L,
    )
    assertTrue(ready)
    assertEquals(3, pollCount)
  }

  @Test
  fun dataChannelBackpressureAbortsIfChannelClosesWhileWaiting() = runBlocking {
    var pollCount = 0
    val threshold = 1L * 1024L * 1024L
    val ready = awaitDataChannelBufferBelowThreshold(
      isChannelOpen = { pollCount < 2 },
      bufferedAmountProvider = {
        pollCount += 1
        threshold + 2048L
      },
      thresholdBytes = threshold,
      pollDelayMs = 1L,
    )
    assertFalse(ready)
    assertEquals(2, pollCount)
  }

  @Test
  fun dataChannelHeartbeatDetectsTimeoutAfter22Seconds() {
    val now = 100_000L
    assertFalse(DataChannelHeartbeatPolicy.isTimedOut(now, now - 10_000L))
    assertFalse(DataChannelHeartbeatPolicy.isTimedOut(now, now - 22_000L))
    assertTrue(DataChannelHeartbeatPolicy.isTimedOut(now, now - 22_001L))
    assertFalse(DataChannelHeartbeatPolicy.isTimedOut(now, 0L))
  }

  @Test
  fun presenceLivenessPolicyDemotesStalePeerToOfflineWithoutSignalingOrDc() {
    val now = 200_000L

    // 1. Open DataChannel or LAN always shows ONLINE
    assertEquals(
      PresenceStatus.ONLINE,
      PresenceLivenessPolicy.evaluateEffectivePresence(
        currentPresence = PresenceStatus.OFFLINE,
        isDataChannelOpen = true,
        isOnLan = false,
        hasActiveSignalingTransport = false,
        lastActivityAtMs = 0L,
        nowMs = now,
      )
    )
    assertEquals(
      PresenceStatus.ONLINE,
      PresenceLivenessPolicy.evaluateEffectivePresence(
        currentPresence = PresenceStatus.OFFLINE,
        isDataChannelOpen = false,
        isOnLan = true,
        hasActiveSignalingTransport = false,
        lastActivityAtMs = 0L,
        nowMs = now,
      )
    )

    // 2. Disconnected signaling immediately marks stale ONLINE peer as OFFLINE
    assertEquals(
      PresenceStatus.OFFLINE,
      PresenceLivenessPolicy.evaluateEffectivePresence(
        currentPresence = PresenceStatus.ONLINE,
        isDataChannelOpen = false,
        isOnLan = false,
        hasActiveSignalingTransport = false,
        lastActivityAtMs = now - 1_000L,
        nowMs = now,
      )
    )

    // 3. Connected signaling but stale activity (>22s) without DataChannel demotes to OFFLINE
    assertEquals(
      PresenceStatus.OFFLINE,
      PresenceLivenessPolicy.evaluateEffectivePresence(
        currentPresence = PresenceStatus.ONLINE,
        isDataChannelOpen = false,
        isOnLan = false,
        hasActiveSignalingTransport = true,
        lastActivityAtMs = now - 25_000L,
        nowMs = now,
      )
    )

    // 4. Connected signaling with recent activity keeps ONLINE/BUSY status
    assertEquals(
      PresenceStatus.BUSY,
      PresenceLivenessPolicy.evaluateEffectivePresence(
        currentPresence = PresenceStatus.BUSY,
        isDataChannelOpen = false,
        isOnLan = false,
        hasActiveSignalingTransport = true,
        lastActivityAtMs = now - 12_000L,
        nowMs = now,
      )
    )
  }

  @Test
  fun offlineVoiceAndMediaStayPendingAndClearFailureReasonOnRetrySuccess() = runBlocking {
    val dao = FakePendingMessageDao()
    val repo = PendingMessageRepository(dao)

    val voiceEntity = PendingMessageEntity(
      messageId = "voice-offline-1",
      conversationId = "dm_peer1",
      senderId = "me",
      senderName = "Me",
      subscriberId = "SUB-1",
      text = "[voice_note.m4a]",
      timestampMillis = 5_000L,
      isAttachment = true,
      fileId = "att-v1",
      fileName = "voice_note.m4a",
      mimeType = "audio/mp4",
      sizeBytes = 12_345L,
      localPathOrUri = "/tmp/voice_note.m4a",
      isVoiceNote = true,
      durationSeconds = 7L,
      status = PendingMessageEntity.STATUS_PENDING,
    )
    repo.enqueuePending(voiceEntity)

    assertEquals(listOf("voice-offline-1"), repo.getPendingFileMessages().map { it.messageId })

    val arabicError = "تعذر إرسال الملف حالياً. سيتم إعادة المحاولة عند تحسن الاتصال."
    repo.updateStatusAndFailure("voice-offline-1", PendingMessageEntity.STATUS_FAILED, 1, arabicError)
    val failed = repo.getAllRecords().single()
    assertEquals(PendingMessageEntity.STATUS_FAILED, failed.status)
    assertEquals(arabicError, failed.failureReason)
    assertTrue(repo.getPendingFileMessages().isEmpty())

    // Retry queues back to PENDING with cleared error, then SENT clears error on flush
    repo.updateStatusAndFailure("voice-offline-1", PendingMessageEntity.STATUS_PENDING, 0, null)
    assertEquals(1, repo.getPendingFileMessages().size)
    repo.markMessagesSent(listOf("voice-offline-1"))
    val flushed = repo.getAllRecords().single()
    assertEquals(PendingMessageEntity.STATUS_SENT, flushed.status)
    assertEquals(null, flushed.failureReason)
  }

  @Test
  fun fileTransferProgressThrottleLimitsUpdatesToTenHzAndAlwaysEmitsCompletion() {
    val t0 = 10_000L
    // Too soon (20ms) and tiny delta (0.5%) -> suppressed
    assertFalse(FileTransferProgressThrottle.shouldEmit(0.005f, 0f, t0 + 20L, t0))
    // Enough time (100ms) but tiny delta (1%) -> suppressed
    assertFalse(FileTransferProgressThrottle.shouldEmit(0.01f, 0f, t0 + 100L, t0))
    // Significant delta (5%) but too soon (40ms) -> suppressed
    assertFalse(FileTransferProgressThrottle.shouldEmit(0.05f, 0f, t0 + 40L, t0))
    // Both >=100ms and >=2% delta -> emitted
    assertTrue(FileTransferProgressThrottle.shouldEmit(0.05f, 0f, t0 + 100L, t0))
    // Final 100% completion always emits even if immediate
    assertTrue(FileTransferProgressThrottle.shouldEmit(1f, 0.99f, t0 + 105L, t0 + 100L))
  }
}
