package com.example

import android.content.Context
import androidx.test.core.app.ApplicationProvider
import com.example.crypto.SecureStorageCrypto
import com.example.data.DecentralizedRepository
import com.example.data.WorkspaceRepository
import com.example.data.WorkspaceSnapshot
import com.example.model.ChatMessage
import com.example.model.ConversationThread
import com.example.model.ConversationType
import com.example.model.DecentralizedPeer
import com.example.model.PresenceStatus
import kotlinx.coroutines.runBlocking
import org.junit.Assert.assertEquals
import org.junit.Assert.assertTrue
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner
import org.robolectric.annotation.Config
import javax.crypto.KeyGenerator

@RunWith(RobolectricTestRunner::class)
@Config(sdk = [36])
class WorkspaceAndContactsPersistenceTest {

  @Test
  fun `workspace deduplicates direct threads by peerId and merges messages`() = runBlocking {
    val context = ApplicationProvider.getApplicationContext<Context>()
    val repo = WorkspaceRepository(context)
    val peerHex = "0123456789abcdef0123456789abcdef01234567"

    val firstConv = ConversationThread(
      id = "dm_$peerHex",
      type = ConversationType.DIRECT,
      title = "أحمد",
      peerId = peerHex,
      presence = PresenceStatus.OFFLINE,
      lastMessagePreview = "الأولى",
      lastTimestampMillis = 1_000L,
    )
    val dupConv = ConversationThread(
      id = "legacy_$peerHex",
      type = ConversationType.DIRECT,
      title = "أحمد",
      peerId = peerHex.uppercase(),
      presence = PresenceStatus.ONLINE,
      lastMessagePreview = "الثانية",
      lastTimestampMillis = 2_000L,
    )
    val msg1 = ChatMessage(
      id = "m1",
      conversationId = firstConv.id,
      senderId = peerHex,
      senderName = "أحمد",
      text = "الأولى",
      timestampMillis = 1_000L,
      isLocal = false,
    )
    val msg2 = ChatMessage(
      id = "m2",
      conversationId = dupConv.id,
      senderId = "me",
      senderName = "أنا",
      text = "الثانية",
      timestampMillis = 2_000L,
      isLocal = true,
    )

    repo.saveWorkspace(
      WorkspaceSnapshot(
        conversations = listOf(firstConv, dupConv),
        messagesByConversation = mapOf(
          firstConv.id to listOf(msg1),
          dupConv.id to listOf(msg2),
        ),
      )
    )

    val loaded = repo.loadWorkspace()
    assertEquals(1, loaded.conversations.size)
    assertEquals(firstConv.id, loaded.conversations.first().id)
    assertEquals(firstConv.id, repo.findDirectConversationIdByPeerId(peerHex.uppercase()))
    val mergedMessages = loaded.messagesByConversation[firstConv.id].orEmpty()
    assertEquals(listOf("m1", "m2"), mergedMessages.map { it.id })
    assertTrue(mergedMessages.all { it.conversationId == firstConv.id })
  }

  @Test
  fun `decentralized repository persists contacts and preserves trust on upsert`() = runBlocking {
    val context = ApplicationProvider.getApplicationContext<Context>()
    val keyGen = KeyGenerator.getInstance("AES").apply { init(256) }
    val testCrypto = SecureStorageCrypto(keyGen.generateKey())
    val repo = DecentralizedRepository(context, testCrypto)
    val peerId = "abcdef0123456789abcdef0123456789abcdef01"

    repo.upsertContact(
      DecentralizedPeer(
        peerId = peerId.uppercase(),
        displayName = "سارة",
        alias = "sara",
        isTrusted = true,
        presence = PresenceStatus.ONLINE,
      )
    )
    repo.upsertContact(
      DecentralizedPeer(
        peerId = peerId,
        displayName = "سارة",
        isTrusted = false,
        presence = PresenceStatus.OFFLINE,
      )
    )

    val restored = repo.getContacts()
    assertEquals(1, restored.size)
    assertEquals(peerId, restored.first().peerId)
    assertEquals("سارة", restored.first().displayName)
    assertTrue(restored.first().isTrusted)
  }

  @Test
  fun `decentralized repository persists and clears custom bootstrap node url`() = runBlocking {
    val context = ApplicationProvider.getApplicationContext<Context>()
    val keyGen = KeyGenerator.getInstance("AES").apply { init(256) }
    val testCrypto = SecureStorageCrypto(keyGen.generateKey())
    val repo = DecentralizedRepository(context, testCrypto)

    repo.saveCustomBootstrapUrl("  ws://192.168.1.5:8080  ")
    assertEquals("ws://192.168.1.5:8080", repo.getCustomBootstrapUrl())

    repo.saveCustomBootstrapUrl("")
    assertEquals("", repo.getCustomBootstrapUrl())
  }
}
