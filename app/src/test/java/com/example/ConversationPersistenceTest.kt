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
}
