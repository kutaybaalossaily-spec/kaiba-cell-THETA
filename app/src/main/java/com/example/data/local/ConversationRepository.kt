package com.example.data.local

import com.example.model.ConversationThread
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.withContext

class ConversationRepository(
  private val dao: ConversationDao,
) {
  val conversationsFlow: Flow<List<ConversationThread>> = dao.observeConversations().map { entities ->
    entities.map { it.toConversationThread() }.distinctBy { it.id }
  }

  suspend fun getAllConversations(): List<ConversationThread> = withContext(Dispatchers.IO) {
    dao.getAllConversations().map { it.toConversationThread() }.distinctBy { it.id }
  }

  suspend fun findById(id: String): ConversationThread? = withContext(Dispatchers.IO) {
    val cleanId = id.trim()
    if (cleanId.isEmpty()) return@withContext null
    dao.findById(cleanId)?.toConversationThread()
  }

  suspend fun findDirectConversationByPeerId(peerId: String): ConversationThread? = withContext(Dispatchers.IO) {
    val normalized = normalizeDirectPeerId(peerId)
    if (normalized.isEmpty()) return@withContext null
    dao.findDirectByPeerId(normalized)?.toConversationThread()
      ?: dao.findById("dm_$normalized")?.toConversationThread()
  }

  suspend fun upsertConversation(conversation: ConversationThread) = withContext(Dispatchers.IO) {
    dao.insertWithOnConflict(ConversationEntity.fromConversationThread(conversation))
  }

  suspend fun upsertConversations(conversations: List<ConversationThread>) = withContext(Dispatchers.IO) {
    if (conversations.isEmpty()) return@withContext
    dao.upsertAll(conversations.map { ConversationEntity.fromConversationThread(it) })
  }

  suspend fun syncConversationsSnapshot(conversations: List<ConversationThread>) = withContext(Dispatchers.IO) {
    val currentIds = dao.getAllConversations().map { it.id }.toSet()
    val nextIds = conversations.map { ConversationEntity.fromConversationThread(it).id }.toSet()
    val removedIds = currentIds - nextIds
    removedIds.forEach { dao.deleteById(it) }
    if (conversations.isNotEmpty()) {
      dao.upsertAll(conversations.map { ConversationEntity.fromConversationThread(it) })
    }
  }

  suspend fun setPinned(id: String, isPinned: Boolean) = withContext(Dispatchers.IO) {
    val cleanId = id.trim()
    if (cleanId.isNotEmpty()) {
      dao.setPinned(cleanId, isPinned)
    }
  }

  suspend fun markAllAsRead() = withContext(Dispatchers.IO) {
    dao.markAllAsRead()
  }

  suspend fun deleteById(id: String) = withContext(Dispatchers.IO) {
    val cleanId = id.trim()
    if (cleanId.isNotEmpty()) {
      dao.deleteById(cleanId)
    }
  }
}
