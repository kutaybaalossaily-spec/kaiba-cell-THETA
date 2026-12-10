package com.example.data.local

import androidx.room.Dao
import androidx.room.Insert
import androidx.room.OnConflictStrategy
import androidx.room.Query
import kotlinx.coroutines.flow.Flow

@Dao
interface ConversationDao {
  @Query("SELECT * FROM conversations ORDER BY isPinned DESC, lastTimestampMillis DESC")
  fun observeConversations(): Flow<List<ConversationEntity>>

  @Query("SELECT * FROM conversations ORDER BY isPinned DESC, lastTimestampMillis DESC")
  suspend fun getAllConversations(): List<ConversationEntity>

  @Query("SELECT * FROM conversations WHERE id = :id LIMIT 1")
  suspend fun findById(id: String): ConversationEntity?

  @Query("SELECT * FROM conversations WHERE LOWER(peerId) = LOWER(:peerId) AND type = 'DIRECT' LIMIT 1")
  suspend fun findDirectByPeerId(peerId: String): ConversationEntity?

  @Insert(onConflict = OnConflictStrategy.REPLACE)
  suspend fun insertWithOnConflict(entity: ConversationEntity)

  @Insert(onConflict = OnConflictStrategy.REPLACE)
  suspend fun upsertAll(entities: List<ConversationEntity>)

  @Query("UPDATE conversations SET isPinned = :isPinned WHERE id = :id")
  suspend fun setPinned(id: String, isPinned: Boolean)

  @Query("UPDATE conversations SET unreadCount = 0 WHERE unreadCount != 0")
  suspend fun markAllAsRead()

  @Query("DELETE FROM conversations WHERE id = :id")
  suspend fun deleteById(id: String)

  @Query("DELETE FROM conversations")
  suspend fun deleteAll()
}
