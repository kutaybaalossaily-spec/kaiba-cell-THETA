package com.example.data.local

import android.content.Context
import androidx.room.Database
import androidx.room.Room
import androidx.room.RoomDatabase

@Database(
  entities = [PendingMessageEntity::class],
  version = 1,
  exportSchema = false,
)
abstract class KaibaRoomDatabase : RoomDatabase() {
  abstract fun pendingMessageDao(): PendingMessageDao

  companion object {
    @Volatile
    private var INSTANCE: KaibaRoomDatabase? = null

    fun getInstance(context: Context): KaibaRoomDatabase {
      return INSTANCE ?: synchronized(this) {
        INSTANCE ?: Room.databaseBuilder(
          context.applicationContext,
          KaibaRoomDatabase::class.java,
          "kaiba_store_forward.db",
        ).build().also { INSTANCE = it }
      }
    }
  }
}
