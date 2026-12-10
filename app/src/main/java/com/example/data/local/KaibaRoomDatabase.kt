package com.example.data.local

import android.content.Context
import androidx.room.Database
import androidx.room.Room
import androidx.room.RoomDatabase
import androidx.room.migration.Migration
import androidx.sqlite.db.SupportSQLiteDatabase

@Database(
  entities = [PendingMessageEntity::class, ConversationEntity::class],
  version = 6,
  exportSchema = false,
)
abstract class KaibaRoomDatabase : RoomDatabase() {
  abstract fun pendingMessageDao(): PendingMessageDao
  abstract fun conversationDao(): ConversationDao

  companion object {
    @Volatile
    private var INSTANCE: KaibaRoomDatabase? = null

    internal val MIGRATION_1_2 = object : Migration(1, 2) {
      override fun migrate(db: SupportSQLiteDatabase) {
        db.execSQL("ALTER TABLE pending_outgoing_messages ADD COLUMN retryCount INTEGER NOT NULL DEFAULT 0")
      }
    }

    internal val MIGRATION_2_3 = object : Migration(2, 3) {
      override fun migrate(db: SupportSQLiteDatabase) {
        db.execSQL(
          """
          CREATE TABLE IF NOT EXISTS `conversations` (
            `id` TEXT NOT NULL,
            `type` TEXT NOT NULL,
            `title` TEXT NOT NULL,
            `peerId` TEXT,
            `alias` TEXT NOT NULL,
            `cellKey` TEXT NOT NULL,
            `presence` TEXT NOT NULL,
            `membersJson` TEXT NOT NULL,
            `lastMessagePreview` TEXT NOT NULL,
            `lastTimestampMillis` INTEGER NOT NULL,
            `unreadCount` INTEGER NOT NULL,
            `isMuted` INTEGER NOT NULL,
            `pinnedMessageId` TEXT,
            `disappearingDurationMillis` INTEGER NOT NULL,
            PRIMARY KEY(`id`)
          )
          """.trimIndent()
        )
        db.execSQL(
          "CREATE UNIQUE INDEX IF NOT EXISTS `index_conversations_peerId` ON `conversations` (`peerId`)"
        )
      }
    }

    internal val MIGRATION_3_4 = object : Migration(3, 4) {
      override fun migrate(db: SupportSQLiteDatabase) {
        db.execSQL("ALTER TABLE `conversations` ADD COLUMN `isPinned` INTEGER NOT NULL DEFAULT 0")
      }
    }

    internal val MIGRATION_4_5 = object : Migration(4, 5) {
      override fun migrate(db: SupportSQLiteDatabase) {
        db.execSQL("ALTER TABLE `pending_outgoing_messages` ADD COLUMN `failureReason` TEXT")
      }
    }

    internal val MIGRATION_5_6 = object : Migration(5, 6) {
      override fun migrate(db: SupportSQLiteDatabase) {
        db.execSQL("CREATE INDEX IF NOT EXISTS `index_conversations_isPinned` ON `conversations` (`isPinned`)")
      }
    }

    fun getInstance(context: Context): KaibaRoomDatabase {
      return INSTANCE ?: synchronized(this) {
        INSTANCE ?: Room.databaseBuilder(
          context.applicationContext,
          KaibaRoomDatabase::class.java,
          "kaiba_store_forward.db",
        )
          .addMigrations(MIGRATION_1_2, MIGRATION_2_3, MIGRATION_3_4, MIGRATION_4_5, MIGRATION_5_6)
          .build()
          .also { INSTANCE = it }
      }
    }
  }
}
