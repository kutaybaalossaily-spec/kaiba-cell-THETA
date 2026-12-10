package com.example

import android.content.Context
import android.content.Intent
import android.provider.ContactsContract
import androidx.test.core.app.ApplicationProvider
import com.example.crypto.DecentralizedIdentityCrypto
import com.example.data.local.ConversationRepository
import com.example.data.local.KaibaRoomDatabase
import com.example.model.ConversationThread
import com.example.model.ConversationType
import com.example.model.PresenceStatus
import com.example.notifications.CallerDisplayNameResolver
import com.example.notifications.DeviceNotificationAdapter
import com.example.ui.components.buildSaveToPhoneContactsIntent
import kotlinx.coroutines.runBlocking
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner
import org.robolectric.annotation.Config

@RunWith(RobolectricTestRunner::class)
@Config(sdk = [36])
class CallerNameAndContactsIntentTest {

  private lateinit var context: Context
  private lateinit var repo: ConversationRepository
  private val samplePeerId = "a1b2c3d4e5f60718293a4b5c6d7e8f9012345678"

  @Before
  fun setUp() {
    context = ApplicationProvider.getApplicationContext()
    repo = ConversationRepository(KaibaRoomDatabase.getInstance(context).conversationDao())
  }

  @After
  fun tearDown() = runBlocking {
    repo.deleteById("dm_$samplePeerId")
    repo.deleteById("group_test_1")
  }

  @Test
  fun `resolver prioritizes Room saved name over signaling callerName and 40-char Peer ID`() {
    val resolved = CallerDisplayNameResolver.selectBestCallerName(
      roomSavedTitle = "أحمد المحفوظ",
      contactSavedName = "أحمد من جهات الاتصال",
      signalingCallerName = samplePeerId,
      peerId = samplePeerId,
    )
    assertEquals("أحمد المحفوظ", resolved)
  }

  @Test
  fun `resolver uses signaling callerName when Room has only 40-char Peer ID or generic placeholder`() {
    val resolvedWhenRoomHasPeerId = CallerDisplayNameResolver.selectBestCallerName(
      roomSavedTitle = samplePeerId,
      contactSavedName = "Kaiba Peer",
      signalingCallerName = "سارة العلي",
      peerId = samplePeerId,
    )
    assertEquals("سارة العلي", resolvedWhenRoomHasPeerId)
  }

  @Test
  fun `resolver falls back to shortened Peer ID when neither Room nor signaling provides a custom name`() {
    val resolved = CallerDisplayNameResolver.selectBestCallerName(
      roomSavedTitle = null,
      contactSavedName = "طرف متصل",
      signalingCallerName = samplePeerId,
      peerId = samplePeerId,
    )
    assertEquals(DecentralizedIdentityCrypto.shortPeerId(samplePeerId), resolved)
  }

  @Test
  fun `DeviceNotificationAdapter queries Room via Peer ID on IO and falls back properly`() = runBlocking {
    val adapter = DeviceNotificationAdapter(context)

    // 1. Saved conversation in Room wins even if signaling sends 40-char ID or a different label
    repo.upsertConversation(
      ConversationThread(
        id = "dm_$samplePeerId",
        type = ConversationType.DIRECT,
        title = "خالد القحطاني",
        peerId = samplePeerId,
        presence = PresenceStatus.ONLINE,
      )
    )
    val fromRoom = adapter.resolveCallerNameForNotification(
      peerId = samplePeerId.uppercase(),
      conversationId = "",
      callerName = samplePeerId,
    )
    assertEquals("خالد القحطاني", fromRoom)

    // 2. When Room has no row, valid signaling callerName is used
    repo.deleteById("dm_$samplePeerId")
    val fromSignaling = adapter.resolveCallerNameForNotification(
      peerId = samplePeerId,
      conversationId = "",
      callerName = "عمر من الإشارة",
    )
    assertEquals("عمر من الإشارة", fromSignaling)

    // 3. When Room has no row and signaling callerName is raw 40-char Peer ID, shortened Peer ID is used
    val fromShortId = adapter.resolveCallerNameForNotification(
      peerId = samplePeerId,
      conversationId = "",
      callerName = samplePeerId,
    )
    assertEquals(DecentralizedIdentityCrypto.shortPeerId(samplePeerId), fromShortId)
  }

  @Test
  fun `DeviceNotificationAdapter ignores group title when resolving individual caller name`() = runBlocking {
    val adapter = DeviceNotificationAdapter(context)
    repo.upsertConversation(
      ConversationThread(
        id = "group_test_1",
        type = ConversationType.SWARM_GROUP,
        title = "مجموعة الطوارئ",
        presence = PresenceStatus.ONLINE,
      )
    )
    val resolved = adapter.resolveCallerNameForNotification(
      peerId = samplePeerId,
      conversationId = "group_test_1",
      callerName = "ليلى",
    )
    assertEquals("ليلى", resolved)
  }

  @Test
  fun `buildSaveToPhoneContactsIntent uses ACTION_INSERT without WRITE_CONTACTS and includes name and Peer ID notes`() {
    val intent = buildSaveToPhoneContactsIntent(
      displayName = "يوسف",
      peerId = samplePeerId,
    )
    assertEquals(Intent.ACTION_INSERT, intent.action)
    assertEquals(ContactsContract.RawContacts.CONTENT_TYPE, intent.type)
    assertEquals("يوسف", intent.getStringExtra(ContactsContract.Intents.Insert.NAME))
    val notes = intent.getStringExtra(ContactsContract.Intents.Insert.NOTES).orEmpty()
    assertTrue(notes.contains(samplePeerId))
  }
}
