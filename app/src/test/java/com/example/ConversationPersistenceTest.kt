package com.example

import android.content.Context
import androidx.room.Room
import androidx.sqlite.db.SupportSQLiteDatabase
import androidx.sqlite.db.SupportSQLiteOpenHelper
import androidx.sqlite.db.framework.FrameworkSQLiteOpenHelperFactory
import androidx.test.core.app.ApplicationProvider
import com.example.data.local.ConversationEntity
import com.example.data.local.ConversationRepository
import com.example.data.local.KaibaRoomDatabase
import com.example.data.local.PendingMessageEntity
import com.example.data.local.PendingMessageRepository
import com.example.data.local.deterministicDirectConversationId
import com.example.data.local.normalizeDirectPeerId
import com.example.model.ConversationThread
import com.example.model.ConversationType
import com.example.model.PresenceStatus
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.runBlocking
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNotNull
import org.junit.Before
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner
import org.robolectric.annotation.Config

@RunWith(RobolectricTestRunner::class)
@Config(sdk = [36])
class ConversationPersistenceTest {

  private lateinit var db: KaibaRoomDatabase
  private lateinit var repo: ConversationRepository

  @Before
  fun setUp() {
    val context = ApplicationProvider.getApplicationContext<Context>()
    db = Room.inMemoryDatabaseBuilder(context, KaibaRoomDatabase::class.java)
      .allowMainThreadQueries()
      .build()
    repo = ConversationRepository(db.conversationDao())
  }

  @After
  fun tearDown() {
    db.close()
  }

  @Test
  fun `deterministic direct conversation id always uses lowercase dm_ prefix`() {
    val peer = "ABCDEF0123456789ABCDEF0123456789ABCDEF01"
    assertEquals("abcdef0123456789abcdef0123456789abcdef01", normalizeDirectPeerId(peer))
    assertEquals("abcdef0123456789abcdef0123456789abcdef01", normalizeDirectPeerId("dm_$peer"))
    assertEquals("dm_abcdef0123456789abcdef0123456789abcdef01", deterministicDirectConversationId("  $peer "))
  }

  @Test
  fun `room unique peerId index replaces existing direct row and allows multiple groups`() = runBlocking {
    val peerHex = "0123456789abcdef0123456789abcdef01234567"
    val first = ConversationThread(
      id = "dm_$peerHex",
      type = ConversationType.DIRECT,
      title = "أحمد",
      peerId = peerHex.uppercase(),
      presence = PresenceStatus.OFFLINE,
      lastMessagePreview = "مرحباً",
      lastTimestampMillis = 1_000L,
    )
    repo.upsertConversation(first)

    // Lookup finds the offline conversation by peerId regardless of case
    val found = repo.findDirectConversationByPeerId(peerHex.uppercase())
    assertNotNull(found)
    assertEquals("dm_$peerHex", found!!.id)
    assertEquals(PresenceStatus.OFFLINE, found.presence)

    // Updating with OnConflictStrategy.REPLACE updates instead of adding a duplicate row
    repo.upsertConversation(first.copy(presence = PresenceStatus.ONLINE, lastTimestampMillis = 2_000L))
    val allAfterUpdate = repo.getAllConversations()
    assertEquals(1, allAfterUpdate.size)
    assertEquals(PresenceStatus.ONLINE, allAfterUpdate.first().presence)

    // Multiple SWARM_GROUP conversations (peerId = null) coexist without violating unique peerId index
    repo.upsertConversation(
      ConversationThread(
        id = "swarm_1",
        type = ConversationType.SWARM_GROUP,
        title = "Group 1",
        lastTimestampMillis = 3_000L,
      )
    )
    repo.upsertConversation(
      ConversationThread(
        id = "swarm_2",
        type = ConversationType.SWARM_GROUP,
        title = "Group 2",
        lastTimestampMillis = 4_000L,
      )
    )

    val flowList = repo.conversationsFlow.first()
    assertEquals(3, flowList.size)
    assertEquals(1, flowList.count { it.type == ConversationType.DIRECT })
  }

  @Test
  fun `migration 2 to 3 creates conversations table with unique peerId index`() {
    val context = ApplicationProvider.getApplicationContext<Context>()
    val helper = FrameworkSQLiteOpenHelperFactory().create(
      SupportSQLiteOpenHelper.Configuration.builder(context)
        .name(null)
        .callback(object : SupportSQLiteOpenHelper.Callback(2) {
          override fun onCreate(db: SupportSQLiteDatabase) {
            db.execSQL(
              """
              CREATE TABLE IF NOT EXISTS pending_outgoing_messages (
                messageId TEXT NOT NULL PRIMARY KEY,
                conversationId TEXT NOT NULL,
                senderId TEXT NOT NULL,
                senderName TEXT NOT NULL,
                subscriberId TEXT NOT NULL,
                text TEXT NOT NULL,
                timestampMillis INTEGER NOT NULL,
                replyToId TEXT,
                replyToSender TEXT,
                replyToPreview TEXT,
                isAttachment INTEGER NOT NULL,
                fileId TEXT NOT NULL,
                fileName TEXT NOT NULL,
                mimeType TEXT NOT NULL,
                sizeBytes INTEGER NOT NULL,
                localPathOrUri TEXT NOT NULL,
                isVoiceNote INTEGER NOT NULL,
                durationSeconds INTEGER NOT NULL,
                isViewOnce INTEGER NOT NULL,
                status TEXT NOT NULL,
                retryCount INTEGER NOT NULL DEFAULT 0
              )
              """.trimIndent()
            )
          }

          override fun onUpgrade(db: SupportSQLiteDatabase, oldVersion: Int, newVersion: Int) = Unit
        })
        .build()
    )
    val sqliteDb = helper.writableDatabase
    KaibaRoomDatabase.MIGRATION_2_3.migrate(sqliteDb)

    sqliteDb.execSQL(
      """
      INSERT INTO conversations (id, type, title, peerId, alias, cellKey, presence, membersJson, lastMessagePreview, lastTimestampMillis, unreadCount, isMuted, pinnedMessageId, disappearingDurationMillis)
      VALUES ('dm_abc', 'DIRECT', 'Peer', 'abc', '', '', 'ONLINE', '[]', '', 100, 0, 0, NULL, 0)
      """.trimIndent()
    )
    sqliteDb.query("SELECT COUNT(*) FROM conversations WHERE peerId = 'abc'").use { cursor ->
      cursor.moveToFirst()
      assertEquals(1, cursor.getInt(0))
    }
    sqliteDb.close()
  }

  @Test
  fun `migration 3 to 4 adds isPinned column defaulting to false`() {
    val context = ApplicationProvider.getApplicationContext<Context>()
    val helper = FrameworkSQLiteOpenHelperFactory().create(
      SupportSQLiteOpenHelper.Configuration.builder(context)
        .name(null)
        .callback(object : SupportSQLiteOpenHelper.Callback(3) {
          override fun onCreate(db: SupportSQLiteDatabase) {
            KaibaRoomDatabase.MIGRATION_2_3.migrate(db)
          }

          override fun onUpgrade(db: SupportSQLiteDatabase, oldVersion: Int, newVersion: Int) = Unit
        })
        .build()
    )
    val sqliteDb = helper.writableDatabase
    sqliteDb.execSQL(
      """
      INSERT INTO conversations (id, type, title, peerId, alias, cellKey, presence, membersJson, lastMessagePreview, lastTimestampMillis, unreadCount, isMuted, pinnedMessageId, disappearingDurationMillis)
      VALUES ('dm_v3', 'DIRECT', 'Legacy Peer', 'def', '', '', 'ONLINE', '[]', 'hello', 500, 2, 0, NULL, 0)
      """.trimIndent()
    )

    KaibaRoomDatabase.MIGRATION_3_4.migrate(sqliteDb)

    sqliteDb.query("SELECT isPinned FROM conversations WHERE id = 'dm_v3'").use { cursor ->
      cursor.moveToFirst()
      assertEquals(0, cursor.getInt(0))
    }
    sqliteDb.close()
  }

  @Test
  fun `pinned conversations always sort first and markAllAsRead clears unread counts in Room`() = runBlocking {
    val pinnedId = "dm_1111111111111111111111111111111111111111"
    val newerId = "dm_2222222222222222222222222222222222222222"
    val olderPinned = ConversationThread(
      id = pinnedId,
      type = ConversationType.DIRECT,
      title = "Pinned Peer",
      peerId = "1111111111111111111111111111111111111111",
      lastTimestampMillis = 1_000L,
      unreadCount = 4,
      isPinned = false,
    )
    val newerUnpinned = ConversationThread(
      id = newerId,
      type = ConversationType.DIRECT,
      title = "Newer Peer",
      peerId = "2222222222222222222222222222222222222222",
      lastTimestampMillis = 9_000L,
      unreadCount = 7,
      isPinned = false,
    )
    repo.upsertConversations(listOf(olderPinned, newerUnpinned))

    // Before pinning, newerUnpinned is first
    assertEquals(listOf(newerId, pinnedId), repo.getAllConversations().map { it.id })

    // Pin olderPinned -> it moves to top despite older timestamp
    repo.setPinned(pinnedId, true)
    val afterPin = repo.getAllConversations()
    assertEquals(listOf(pinnedId, newerId), afterPin.map { it.id })
    assertEquals(true, afterPin.first().isPinned)

    // Mark all as read -> persists unreadCount = 0 for all rows
    repo.markAllAsRead()
    val afterMarkRead = repo.getAllConversations()
    assertEquals(listOf(0, 0), afterMarkRead.map { it.unreadCount })
  }

  @Test
  fun `migration 4 to 5 adds nullable failureReason column and preserves pending rows`() = runBlocking {
    val context = ApplicationProvider.getApplicationContext<Context>()
    val helper = FrameworkSQLiteOpenHelperFactory().create(
      SupportSQLiteOpenHelper.Configuration.builder(context)
        .name(null)
        .callback(object : SupportSQLiteOpenHelper.Callback(4) {
          override fun onCreate(db: SupportSQLiteDatabase) {
            db.execSQL(
              """
              CREATE TABLE IF NOT EXISTS pending_outgoing_messages (
                messageId TEXT NOT NULL PRIMARY KEY,
                conversationId TEXT NOT NULL,
                senderId TEXT NOT NULL,
                senderName TEXT NOT NULL,
                subscriberId TEXT NOT NULL,
                text TEXT NOT NULL,
                timestampMillis INTEGER NOT NULL,
                replyToId TEXT,
                replyToSender TEXT,
                replyToPreview TEXT,
                isAttachment INTEGER NOT NULL,
                fileId TEXT NOT NULL,
                fileName TEXT NOT NULL,
                mimeType TEXT NOT NULL,
                sizeBytes INTEGER NOT NULL,
                localPathOrUri TEXT NOT NULL,
                isVoiceNote INTEGER NOT NULL,
                durationSeconds INTEGER NOT NULL,
                isViewOnce INTEGER NOT NULL,
                status TEXT NOT NULL,
                retryCount INTEGER NOT NULL DEFAULT 0
              )
              """.trimIndent()
            )
            KaibaRoomDatabase.MIGRATION_2_3.migrate(db)
            KaibaRoomDatabase.MIGRATION_3_4.migrate(db)
          }

          override fun onUpgrade(db: SupportSQLiteDatabase, oldVersion: Int, newVersion: Int) = Unit
        })
        .build()
    )
    val sqliteDb = helper.writableDatabase
    sqliteDb.execSQL(
      """
      INSERT INTO pending_outgoing_messages (
        messageId, conversationId, senderId, senderName, subscriberId, text, timestampMillis,
        isAttachment, fileId, fileName, mimeType, sizeBytes, localPathOrUri, isVoiceNote,
        durationSeconds, isViewOnce, status, retryCount
      ) VALUES (
        'msg-v4', 'dm_abc', 'peer-1', 'Ali', 'SUB-1', '[voice.m4a]', 12345,
        1, 'file-1', 'voice.m4a', 'audio/mp4', 4096, '/tmp/voice.m4a', 1, 5, 0, 'PENDING', 0
      )
      """.trimIndent()
    )

    KaibaRoomDatabase.MIGRATION_4_5.migrate(sqliteDb)

    sqliteDb.query("SELECT status, failureReason FROM pending_outgoing_messages WHERE messageId = 'msg-v4'").use { cursor ->
      cursor.moveToFirst()
      assertEquals("PENDING", cursor.getString(0))
      assertEquals(true, cursor.isNull(1))
    }
    sqliteDb.close()

    // Also verify v5 Room database persists and clears failureReason accurately
    val pendingRepo = PendingMessageRepository(db.pendingMessageDao())
    pendingRepo.enqueuePending(
      PendingMessageEntity(
        messageId = "msg-v5",
        conversationId = "dm_abc",
        senderId = "peer-1",
        senderName = "Ali",
        subscriberId = "SUB-1",
        text = "[video.mp4]",
        timestampMillis = 2000L,
        isAttachment = true,
        fileId = "f-5",
        fileName = "video.mp4",
        mimeType = "video/mp4",
        sizeBytes = 5000L,
        localPathOrUri = "/tmp/video.mp4",
        status = PendingMessageEntity.STATUS_PENDING,
      )
    )
    val errMsg = "تعذر إرسال الملف حالياً. سيتم إعادة المحاولة عند تحسن الاتصال."
    pendingRepo.updateStatusAndFailure("msg-v5", PendingMessageEntity.STATUS_FAILED, 1, errMsg)
    val failed = pendingRepo.getAllRecords().first { it.messageId == "msg-v5" }
    assertEquals(PendingMessageEntity.STATUS_FAILED, failed.status)
    assertEquals(errMsg, failed.failureReason)

    pendingRepo.markMessagesSent(listOf("msg-v5"))
    val sent = pendingRepo.getAllRecords().first { it.messageId == "msg-v5" }
    assertEquals(PendingMessageEntity.STATUS_SENT, sent.status)
    assertEquals(null, sent.failureReason)
  }

  @Test
  fun `migration 5 to 6 creates isPinned index and preserves conversations`() {
    val context = ApplicationProvider.getApplicationContext<Context>()
    val helper = FrameworkSQLiteOpenHelperFactory().create(
      SupportSQLiteOpenHelper.Configuration.builder(context)
        .name(null)
        .callback(object : SupportSQLiteOpenHelper.Callback(5) {
          override fun onCreate(db: SupportSQLiteDatabase) {
            KaibaRoomDatabase.MIGRATION_2_3.migrate(db)
            KaibaRoomDatabase.MIGRATION_3_4.migrate(db)
          }

          override fun onUpgrade(db: SupportSQLiteDatabase, oldVersion: Int, newVersion: Int) = Unit
        })
        .build()
    )
    val sqliteDb = helper.writableDatabase
    sqliteDb.execSQL(
      """
      INSERT INTO conversations (id, type, title, peerId, alias, cellKey, presence, membersJson, lastMessagePreview, lastTimestampMillis, unreadCount, isMuted, isPinned, pinnedMessageId, disappearingDurationMillis)
      VALUES ('dm_v5', 'DIRECT', 'Pinned Peer', 'aaa111', '', '', 'OFFLINE', '[]', 'hi', 999, 0, 0, 1, NULL, 0)
      """.trimIndent()
    )

    KaibaRoomDatabase.MIGRATION_5_6.migrate(sqliteDb)

    sqliteDb.query("PRAGMA index_list('conversations')").use { cursor ->
      val indexNames = mutableListOf<String>()
      while (cursor.moveToNext()) {
        indexNames += cursor.getString(1)
      }
      assertEquals(true, indexNames.contains("index_conversations_isPinned"))
    }
    sqliteDb.query("SELECT isPinned FROM conversations WHERE id = 'dm_v5'").use { cursor ->
      cursor.moveToFirst()
      assertEquals(1, cursor.getInt(0))
    }
    sqliteDb.close()
  }
}
