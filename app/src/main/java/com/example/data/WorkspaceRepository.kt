package com.example.data

import android.content.ContentValues
import android.content.Context
import android.graphics.Bitmap
import android.graphics.BitmapFactory
import android.media.MediaScannerConnection
import android.net.Uri
import android.os.Build
import android.os.Environment
import android.provider.MediaStore
import android.provider.OpenableColumns
import android.webkit.MimeTypeMap
import com.example.data.local.normalizeDirectPeerId
import com.example.model.AttachmentInfo
import com.example.model.ChatMessage
import com.example.model.ConversationThread
import com.example.model.ConversationType
import com.example.model.MessageDeliveryState
import com.example.model.PendingRequest
import com.example.model.PresenceStatus
import com.example.model.SwarmMember
import com.example.signaling.safeBoolean
import com.example.signaling.safeInt
import com.example.signaling.safeLong
import com.example.signaling.safeString
import com.example.signaling.safeStringAt
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import org.json.JSONArray
import org.json.JSONObject
import java.io.File
import java.util.UUID

data class WorkspaceSnapshot(
  val conversations: List<ConversationThread> = emptyList(),
  val messagesByConversation: Map<String, List<ChatMessage>> = emptyMap(),
  val pendingRequests: List<PendingRequest> = emptyList(),
)

class WorkspaceRepository(private val context: Context) {
  private val saveMutex = Mutex()
  private val workspaceFile: File get() = File(context.filesDir, "mirsal_workspace.json")
  private val attachmentsDir: File
    get() = File(context.filesDir, "attachments").apply { mkdirs() }

  suspend fun loadWorkspace(): WorkspaceSnapshot = withContext(Dispatchers.IO) {
    if (!workspaceFile.exists()) return@withContext WorkspaceSnapshot()
    runCatching {
      decodeWorkspace(JSONObject(workspaceFile.readText(Charsets.UTF_8)))
    }.getOrDefault(WorkspaceSnapshot())
  }

  suspend fun findDirectConversationIdByPeerId(peerId: String): String? = withContext(Dispatchers.IO) {
    val normalized = normalizeDirectPeerId(peerId)
    if (normalized.isEmpty()) return@withContext null
    val snapshot = loadWorkspace()
    snapshot.conversations.firstOrNull { conv ->
      conv.type == ConversationType.DIRECT &&
        (normalizeDirectPeerId(conv.peerId) == normalized || conv.id.equals("dm_$normalized", ignoreCase = true))
    }?.id
  }

  suspend fun saveWorkspace(snapshot: WorkspaceSnapshot) = withContext(Dispatchers.IO) {
    saveMutex.withLock {
      runCatching {
        val cleanSnapshot = deduplicateWorkspaceSnapshot(snapshot)
        val json = encodeWorkspace(cleanSnapshot).toString()
        val tmp = File(context.filesDir, "mirsal_workspace.tmp")
        tmp.writeText(json, Charsets.UTF_8)
        if (!tmp.renameTo(workspaceFile)) {
          tmp.copyTo(workspaceFile, overwrite = true)
          tmp.delete()
        }
      }
    }
  }

  fun deduplicateWorkspaceSnapshot(snapshot: WorkspaceSnapshot): WorkspaceSnapshot {
    if (snapshot.conversations.isEmpty()) return snapshot

    val mergedMessages = snapshot.messagesByConversation.toMutableMap()
    val grouped = linkedMapOf<String, MutableList<ConversationThread>>()

    snapshot.conversations.forEach { conv ->
      val key = if (conv.type == ConversationType.DIRECT) {
        val normPeer = normalizeDirectPeerId(conv.peerId).ifBlank {
          if (conv.id.startsWith("dm_", ignoreCase = true)) normalizeDirectPeerId(conv.id) else ""
        }
        if (normPeer.isNotBlank()) "direct:$normPeer" else "id:${conv.id.lowercase()}"
      } else {
        "id:${conv.id.lowercase()}"
      }
      grouped.getOrPut(key) { mutableListOf() }.add(conv)
    }

    val dedupedConvs = mutableListOf<ConversationThread>()
    grouped.values.forEach { duplicates ->
      if (duplicates.size == 1) {
        val single = duplicates.first()
        if (single.type == ConversationType.DIRECT) {
          val normPeer = normalizeDirectPeerId(single.peerId).ifBlank {
            if (single.id.startsWith("dm_", ignoreCase = true)) normalizeDirectPeerId(single.id) else ""
          }
          val canonicalId = if (normPeer.isNotBlank()) "dm_$normPeer" else single.id
          if (normPeer.isNotBlank() && single.id != canonicalId) {
            val moved = mergedMessages.remove(single.id).orEmpty().map { m ->
              if (m.conversationId == canonicalId) m else m.copy(conversationId = canonicalId)
            }
            if (moved.isNotEmpty()) {
              val existing = mergedMessages[canonicalId].orEmpty()
              mergedMessages[canonicalId] = (existing + moved).associateBy { it.id }.values.sortedBy { it.timestampMillis }
            }
            dedupedConvs += single.copy(id = canonicalId, peerId = normPeer)
          } else {
            dedupedConvs += if (normPeer.isNotBlank() && single.peerId != normPeer) single.copy(peerId = normPeer) else single
          }
        } else {
          dedupedConvs += single
        }
        return@forEach
      }

      val primary = duplicates.firstOrNull { conv ->
        val normPeer = normalizeDirectPeerId(conv.peerId)
        normPeer.isNotBlank() && conv.id.equals("dm_$normPeer", ignoreCase = true)
      } ?: duplicates.maxByOrNull { it.lastTimestampMillis } ?: duplicates.first()

      val combinedMsgs = linkedMapOf<String, ChatMessage>()
      duplicates.forEach { dup ->
        mergedMessages.remove(dup.id).orEmpty().forEach { msg ->
          val normalizedMsg = if (msg.conversationId == primary.id) msg else msg.copy(conversationId = primary.id)
          val existingMsg = combinedMsgs[normalizedMsg.id]
          if (existingMsg == null || normalizedMsg.timestampMillis >= existingMsg.timestampMillis) {
            combinedMsgs[normalizedMsg.id] = normalizedMsg
          }
        }
      }
      val sortedMsgs = combinedMsgs.values.sortedBy { it.timestampMillis }
      if (sortedMsgs.isNotEmpty()) {
        mergedMessages[primary.id] = sortedMsgs
      }

      val bestTitle = duplicates
        .map { it.title.trim() }
        .firstOrNull { it.isNotBlank() && !it.equals("محادثة", ignoreCase = true) && !it.equals("Connected Peer", ignoreCase = true) }
        ?: primary.title
      val bestPeerId = duplicates.map { it.peerId.trim() }.firstOrNull { it.isNotBlank() } ?: primary.peerId
      val bestAlias = duplicates.map { it.alias.trim() }.firstOrNull { it.isNotBlank() } ?: primary.alias
      val bestCellKey = duplicates.map { it.cellKey.trim() }.firstOrNull { it.isNotBlank() } ?: primary.cellKey
      val bestPresence = duplicates.firstOrNull { it.presence == PresenceStatus.ONLINE }?.presence
        ?: duplicates.firstOrNull { it.presence == PresenceStatus.BUSY }?.presence
        ?: primary.presence
      val newestConv = duplicates.maxByOrNull { it.lastTimestampMillis } ?: primary
      val newestMsg = sortedMsgs.lastOrNull()
      val bestLastTs = maxOf(
        duplicates.maxOfOrNull { it.lastTimestampMillis } ?: 0L,
        newestMsg?.timestampMillis ?: 0L,
      )
      val bestPreview = newestConv.lastMessagePreview.ifBlank {
        newestMsg?.text?.ifBlank { newestMsg.attachment?.fileName.orEmpty() }.orEmpty()
      }

      dedupedConvs += primary.copy(
        title = bestTitle,
        peerId = bestPeerId,
        alias = bestAlias,
        cellKey = bestCellKey,
        presence = bestPresence,
        lastMessagePreview = bestPreview,
        lastTimestampMillis = bestLastTs,
        unreadCount = duplicates.maxOfOrNull { it.unreadCount } ?: 0,
        isMuted = duplicates.any { it.isMuted },
        isPinned = duplicates.any { it.isPinned },
        pinnedMessageId = duplicates.firstNotNullOfOrNull { it.pinnedMessageId?.takeIf { p -> p.isNotBlank() } },
        disappearingDurationMillis = duplicates.maxOfOrNull { it.disappearingDurationMillis } ?: 0L,
      )
    }

    return snapshot.copy(
      conversations = dedupedConvs,
      messagesByConversation = mergedMessages,
    )
  }

  companion object {
    private const val MAX_ATTACHMENT_BYTES = 20 * 1024 * 1024
    private const val PUBLIC_FOLDER_NAME = "Kaiba Cell"
    private const val IMAGE_COMPRESS_THRESHOLD_BYTES = 350L * 1024L
    private const val MAX_IMAGE_DIMENSION_PX = 1600
  }

  fun readAttachmentBytesSync(pathOrUri: String): ByteArray? {
    val clean = pathOrUri.trim()
    if (clean.isBlank()) return null
    return runCatching {
      if (clean.startsWith("content://") || clean.startsWith("file://")) {
        context.contentResolver.openInputStream(Uri.parse(clean))?.use { input ->
          val buffer = java.io.ByteArrayOutputStream()
          val chunk = ByteArray(8192)
          var total = 0
          while (true) {
            val read = input.read(chunk)
            if (read <= 0) break
            total += read
            if (total > MAX_ATTACHMENT_BYTES) return null
            buffer.write(chunk, 0, read)
          }
          buffer.toByteArray()
        }
      } else {
        val file = File(clean)
        if (file.exists() && file.length() in 1L..MAX_ATTACHMENT_BYTES.toLong()) {
          file.readBytes()
        } else {
          null
        }
      }
    }.getOrNull()
  }

  private fun resolveEffectiveMimeType(fileName: String, rawMimeType: String): String {
    val trimmed = rawMimeType.trim()
    if (trimmed.isNotBlank() && trimmed != "application/octet-stream") {
      return trimmed
    }
    val ext = fileName.substringAfterLast('.', "").lowercase()
    if (ext.isNotBlank()) {
      MimeTypeMap.getSingleton().getMimeTypeFromExtension(ext)?.let { inferred ->
        if (inferred.isNotBlank()) return inferred
      }
    }
    return when (ext) {
      "jpg", "jpeg" -> "image/jpeg"
      "png" -> "image/png"
      "webp" -> "image/webp"
      "gif" -> "image/gif"
      "mp4" -> "video/mp4"
      "pdf" -> "application/pdf"
      else -> trimmed.ifBlank { "application/octet-stream" }
    }
  }

  private fun saveToPublicStorage(
    uniqueFileName: String,
    mimeType: String,
    bytes: ByteArray,
    isImage: Boolean,
  ): String? {
    if (bytes.size > MAX_ATTACHMENT_BYTES) return null
    val effectiveMime = resolveEffectiveMimeType(uniqueFileName, mimeType)

    if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q) {
      val savedUri = runCatching {
        val resolver = context.contentResolver
        val relativePath = if (isImage) {
          "${Environment.DIRECTORY_PICTURES}/$PUBLIC_FOLDER_NAME"
        } else {
          "${Environment.DIRECTORY_DOWNLOADS}/$PUBLIC_FOLDER_NAME"
        }
        val collectionUri = if (isImage) {
          MediaStore.Images.Media.getContentUri(MediaStore.VOLUME_EXTERNAL_PRIMARY)
        } else {
          MediaStore.Downloads.getContentUri(MediaStore.VOLUME_EXTERNAL_PRIMARY)
        }
        val values = ContentValues().apply {
          put(MediaStore.MediaColumns.DISPLAY_NAME, uniqueFileName)
          put(MediaStore.MediaColumns.MIME_TYPE, effectiveMime)
          put(MediaStore.MediaColumns.RELATIVE_PATH, relativePath)
          put(MediaStore.MediaColumns.IS_PENDING, 1)
        }
        val itemUri = resolver.insert(collectionUri, values) ?: return@runCatching null
        val wrote = runCatching {
          resolver.openOutputStream(itemUri)?.use { out ->
            out.write(bytes)
            out.flush()
          } != null
        }.getOrDefault(false)
        if (!wrote) {
          runCatching { resolver.delete(itemUri, null, null) }
          return@runCatching null
        }
        runCatching {
          resolver.update(
            itemUri,
            ContentValues().apply { put(MediaStore.MediaColumns.IS_PENDING, 0) },
            null,
            null,
          )
        }

        val resolvedDiskPath = runCatching {
          resolver.query(itemUri, arrayOf(MediaStore.MediaColumns.DATA), null, null, null)?.use { cursor ->
            val idx = cursor.getColumnIndex(MediaStore.MediaColumns.DATA)
            if (idx >= 0 && cursor.moveToFirst()) cursor.getString(idx) else null
          }
        }.getOrNull() ?: runCatching {
          @Suppress("DEPRECATION")
          val publicRoot = Environment.getExternalStoragePublicDirectory(
            if (isImage) Environment.DIRECTORY_PICTURES else Environment.DIRECTORY_DOWNLOADS
          )
          File(File(publicRoot, PUBLIC_FOLDER_NAME), uniqueFileName).absolutePath
        }.getOrNull()

        if (!resolvedDiskPath.isNullOrBlank()) {
          runCatching {
            MediaScannerConnection.scanFile(
              context,
              arrayOf(resolvedDiskPath),
              arrayOf(effectiveMime),
              null,
            )
          }
        }
        itemUri.toString()
      }.getOrNull()
      if (!savedUri.isNullOrBlank()) return savedUri
    }

    return runCatching {
      @Suppress("DEPRECATION")
      val basePublicDir = Environment.getExternalStoragePublicDirectory(
        if (isImage) Environment.DIRECTORY_PICTURES else Environment.DIRECTORY_DOWNLOADS
      )
      val targetDir = File(basePublicDir, PUBLIC_FOLDER_NAME).apply { mkdirs() }
      val destFile = File(targetDir, uniqueFileName)
      if (!destFile.canonicalPath.startsWith(targetDir.canonicalPath + File.separator)) {
        return@runCatching null
      }
      destFile.writeBytes(bytes)
      MediaScannerConnection.scanFile(
        context,
        arrayOf(destFile.absolutePath),
        arrayOf(effectiveMime),
        null,
      )
      destFile.absolutePath
    }.getOrNull()
  }

  private fun saveStreamToPublicStorage(
    uniqueFileName: String,
    mimeType: String,
    sourceFile: File,
    isImage: Boolean,
  ): String? {
    val fileLen = sourceFile.length()
    if (fileLen <= 0L || fileLen > MAX_ATTACHMENT_BYTES) return null
    val effectiveMime = resolveEffectiveMimeType(uniqueFileName, mimeType)

    if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q) {
      val savedUri = runCatching {
        val resolver = context.contentResolver
        val relativePath = if (isImage) {
          "${Environment.DIRECTORY_PICTURES}/$PUBLIC_FOLDER_NAME"
        } else {
          "${Environment.DIRECTORY_DOWNLOADS}/$PUBLIC_FOLDER_NAME"
        }
        val collectionUri = if (isImage) {
          MediaStore.Images.Media.getContentUri(MediaStore.VOLUME_EXTERNAL_PRIMARY)
        } else {
          MediaStore.Downloads.getContentUri(MediaStore.VOLUME_EXTERNAL_PRIMARY)
        }
        val values = ContentValues().apply {
          put(MediaStore.MediaColumns.DISPLAY_NAME, uniqueFileName)
          put(MediaStore.MediaColumns.MIME_TYPE, effectiveMime)
          put(MediaStore.MediaColumns.RELATIVE_PATH, relativePath)
          put(MediaStore.MediaColumns.IS_PENDING, 1)
        }
        val itemUri = resolver.insert(collectionUri, values) ?: return@runCatching null
        val wrote = runCatching {
          sourceFile.inputStream().use { input ->
            resolver.openOutputStream(itemUri)?.use { out ->
              val buf = ByteArray(8192)
              while (true) {
                val read = input.read(buf)
                if (read <= 0) break
                out.write(buf, 0, read)
              }
              out.flush()
              true
            } ?: false
          }
        }.getOrDefault(false)
        if (!wrote) {
          runCatching { resolver.delete(itemUri, null, null) }
          return@runCatching null
        }
        runCatching {
          resolver.update(
            itemUri,
            ContentValues().apply { put(MediaStore.MediaColumns.IS_PENDING, 0) },
            null,
            null,
          )
        }
        itemUri.toString()
      }.getOrNull()
      if (!savedUri.isNullOrBlank()) return savedUri
    }

    return runCatching {
      @Suppress("DEPRECATION")
      val basePublicDir = Environment.getExternalStoragePublicDirectory(
        if (isImage) Environment.DIRECTORY_PICTURES else Environment.DIRECTORY_DOWNLOADS
      )
      val targetDir = File(basePublicDir, PUBLIC_FOLDER_NAME).apply { mkdirs() }
      val destFile = File(targetDir, uniqueFileName)
      if (!destFile.canonicalPath.startsWith(targetDir.canonicalPath + File.separator)) {
        return@runCatching null
      }
      sourceFile.inputStream().use { input ->
        destFile.outputStream().use { out ->
          val buf = ByteArray(8192)
          while (true) {
            val read = input.read(buf)
            if (read <= 0) break
            out.write(buf, 0, read)
          }
          out.flush()
        }
      }
      MediaScannerConnection.scanFile(
        context,
        arrayOf(destFile.absolutePath),
        arrayOf(effectiveMime),
        null,
      )
      destFile.absolutePath
    }.getOrNull()
  }

  suspend fun copyUriToLocalAttachmentInfo(
    uri: Uri,
    isViewOnce: Boolean = false,
  ): AttachmentInfo? = withContext(Dispatchers.IO) {
    runCatching {
      val resolver = context.contentResolver
      val rawMimeType = resolver.getType(uri) ?: "application/octet-stream"
      var fileName = "ملف_مرفق"
      runCatching {
        resolver.query(uri, null, null, null, null)?.use { cursor ->
          val idx = cursor.getColumnIndex(OpenableColumns.DISPLAY_NAME)
          if (idx >= 0 && cursor.moveToFirst()) {
            fileName = cursor.getString(idx) ?: fileName
          }
        }
      }
      val mimeType = resolveEffectiveMimeType(fileName, rawMimeType)
      val id = UUID.randomUUID().toString()
      val safeName = fileName.replace(Regex("[^a-zA-Z0-9._\\-\\u0600-\\u06FF]"), "_")
        .trim('.')
        .take(80)
        .ifBlank { "file" }

      val baseDir = attachmentsDir
      val destFile = File(baseDir, "${id}_$safeName")
      if (!destFile.canonicalPath.startsWith(baseDir.canonicalPath + File.separator)) {
        return@runCatching null
      }

      var totalBytes = 0L
      val copied = resolver.openInputStream(uri)?.use { input ->
        destFile.outputStream().use { output ->
          val chunk = ByteArray(8192)
          while (true) {
            val read = input.read(chunk)
            if (read <= 0) break
            totalBytes += read
            if (totalBytes > MAX_ATTACHMENT_BYTES) {
              return@use false
            }
            output.write(chunk, 0, read)
          }
          output.flush()
          totalBytes > 0L
        }
      } ?: false

      if (!copied) {
        runCatching { destFile.delete() }
        return@runCatching null
      }

      val (finalFile, finalFileName, finalMimeType) = compressOversizedImageOffMain(
        sourceFile = destFile,
        originalFileName = fileName,
        mimeType = mimeType,
      )
      totalBytes = finalFile.length()

      val isCameraOrAppLocalUri = uri.authority == "${context.packageName}.fileprovider" || uri.scheme == "file"
      val publicSavedPathOrUri = if (!isViewOnce && isCameraOrAppLocalUri) {
        saveStreamToPublicStorage(
          uniqueFileName = "${id.take(8)}_${finalFile.name.substringAfter('_', safeName)}",
          mimeType = finalMimeType,
          sourceFile = finalFile,
          isImage = finalMimeType.startsWith("image/"),
        )
      } else {
        null
      }

      val resolvedLocalPath = if (!publicSavedPathOrUri.isNullOrBlank()) {
        runCatching { finalFile.delete() }
        publicSavedPathOrUri
      } else {
        finalFile.absolutePath
      }

      AttachmentInfo(
        id = id,
        fileName = finalFileName,
        mimeType = finalMimeType,
        sizeBytes = totalBytes,
        localPathOrUri = resolvedLocalPath,
        isVoiceNote = false,
      )
    }.getOrNull()
  }

  suspend fun inspectUriMetadata(uri: Uri): Triple<String, String, Long> = withContext(Dispatchers.IO) {
    val resolver = context.contentResolver
    val rawMimeType = runCatching { resolver.getType(uri) }.getOrNull() ?: "application/octet-stream"
    var fileName = "ملف_مرفق"
    var sizeBytes = 0L
    runCatching {
      resolver.query(uri, null, null, null, null)?.use { cursor ->
        if (cursor.moveToFirst()) {
          val nameIdx = cursor.getColumnIndex(OpenableColumns.DISPLAY_NAME)
          if (nameIdx >= 0) {
            fileName = cursor.getString(nameIdx) ?: fileName
          }
          val sizeIdx = cursor.getColumnIndex(OpenableColumns.SIZE)
          if (sizeIdx >= 0 && !cursor.isNull(sizeIdx)) {
            sizeBytes = cursor.getLong(sizeIdx).coerceAtLeast(0L)
          }
        }
      }
    }
    if (sizeBytes <= 0L) {
      runCatching {
        resolver.openAssetFileDescriptor(uri, "r")?.use { afd ->
          if (afd.length > 0L) sizeBytes = afd.length
        }
      }
    }
    val effectiveMime = resolveEffectiveMimeType(fileName, rawMimeType)
    Triple(fileName, effectiveMime, sizeBytes)
  }

  private suspend fun compressOversizedImageOffMain(
    sourceFile: File,
    originalFileName: String,
    mimeType: String,
  ): Triple<File, String, String> = withContext(Dispatchers.Default) {
    val shouldCompress = mimeType.startsWith("image/", ignoreCase = true) &&
      !mimeType.contains("gif", ignoreCase = true) &&
      !mimeType.contains("svg", ignoreCase = true) &&
      sourceFile.length() > IMAGE_COMPRESS_THRESHOLD_BYTES
    if (!shouldCompress) {
      return@withContext Triple(sourceFile, originalFileName, mimeType)
    }

    var decoded: Bitmap? = null
    var scaled: Bitmap? = null
    val compressedTemp = File(sourceFile.parentFile, "${sourceFile.nameWithoutExtension}_cmp.jpg")
    try {
      val bounds = BitmapFactory.Options().apply { inJustDecodeBounds = true }
      BitmapFactory.decodeFile(sourceFile.absolutePath, bounds)
      val origW = bounds.outWidth
      val origH = bounds.outHeight
      if (origW <= 0 || origH <= 0) {
        return@withContext Triple(sourceFile, originalFileName, mimeType)
      }

      var sampleSize = 1
      while ((origW / sampleSize) > MAX_IMAGE_DIMENSION_PX || (origH / sampleSize) > MAX_IMAGE_DIMENSION_PX) {
        sampleSize *= 2
      }
      val decodeOpts = BitmapFactory.Options().apply {
        inSampleSize = sampleSize
        inPreferredConfig = Bitmap.Config.ARGB_8888
      }
      decoded = BitmapFactory.decodeFile(sourceFile.absolutePath, decodeOpts)
        ?: return@withContext Triple(sourceFile, originalFileName, mimeType)

      val maxCurrentDim = maxOf(decoded.width, decoded.height)
      val bitmapToEncode = if (maxCurrentDim > MAX_IMAGE_DIMENSION_PX) {
        val ratio = MAX_IMAGE_DIMENSION_PX.toFloat() / maxCurrentDim.toFloat()
        val targetW = (decoded.width * ratio).toInt().coerceAtLeast(1)
        val targetH = (decoded.height * ratio).toInt().coerceAtLeast(1)
        Bitmap.createScaledBitmap(decoded, targetW, targetH, true).also { scaled = it }
      } else {
        decoded
      }

      val compressedOk = compressedTemp.outputStream().use { out ->
        val ok = bitmapToEncode.compress(Bitmap.CompressFormat.JPEG, 82, out)
        out.flush()
        ok
      }

      if (compressedOk && compressedTemp.exists() && compressedTemp.length() in 1L until sourceFile.length()) {
        val targetFile = File(sourceFile.parentFile, "${sourceFile.nameWithoutExtension}.jpg")
        if (targetFile != sourceFile && compressedTemp.renameTo(targetFile)) {
          runCatching { sourceFile.delete() }
          val baseName = originalFileName.substringBeforeLast('.').ifBlank { originalFileName }
          return@withContext Triple(targetFile, "$baseName.jpg", "image/jpeg")
        } else if (sourceFile.delete() && compressedTemp.renameTo(sourceFile)) {
          val baseName = originalFileName.substringBeforeLast('.').ifBlank { originalFileName }
          return@withContext Triple(sourceFile, "$baseName.jpg", "image/jpeg")
        }
      }
      runCatching { compressedTemp.delete() }
      Triple(sourceFile, originalFileName, mimeType)
    } catch (_: Throwable) {
      runCatching { compressedTemp.delete() }
      Triple(sourceFile, originalFileName, mimeType)
    } finally {
      if (scaled != null && scaled !== decoded) runCatching { scaled?.recycle() }
      runCatching { decoded?.recycle() }
    }
  }

  suspend fun copyUriToLocalAttachment(
    uri: Uri,
    isViewOnce: Boolean = false,
  ): Pair<AttachmentInfo, ByteArray>? =
    withContext(Dispatchers.IO) {
      runCatching {
        val resolver = context.contentResolver
        val rawMimeType = resolver.getType(uri) ?: "application/octet-stream"
        var fileName = "ملف_مرفق"
        runCatching {
          resolver.query(uri, null, null, null, null)?.use { cursor ->
            val idx = cursor.getColumnIndex(OpenableColumns.DISPLAY_NAME)
            if (idx >= 0 && cursor.moveToFirst()) {
              fileName = cursor.getString(idx) ?: fileName
            }
          }
        }
        val mimeType = resolveEffectiveMimeType(fileName, rawMimeType)
        val bytes = resolver.openInputStream(uri)?.use { input ->
          val buffer = java.io.ByteArrayOutputStream()
          val chunk = ByteArray(8192)
          var total = 0
          while (true) {
            val read = input.read(chunk)
            if (read <= 0) break
            total += read
            if (total > MAX_ATTACHMENT_BYTES) {
              return@runCatching null
            }
            buffer.write(chunk, 0, read)
          }
          buffer.toByteArray()
        } ?: return@runCatching null
        val id = UUID.randomUUID().toString()
        val safeName = fileName.replace(Regex("[^a-zA-Z0-9._\\-\\u0600-\\u06FF]"), "_")
          .trim('.')
          .take(80)
          .ifBlank { "file" }

        val isCameraOrAppLocalUri = uri.authority == "${context.packageName}.fileprovider" || uri.scheme == "file"
        val publicSavedPathOrUri = if (!isViewOnce && isCameraOrAppLocalUri) {
          saveToPublicStorage(
            uniqueFileName = "${id.take(8)}_$safeName",
            mimeType = mimeType,
            bytes = bytes,
            isImage = mimeType.startsWith("image/"),
          )
        } else {
          null
        }

        val resolvedLocalPath = if (!publicSavedPathOrUri.isNullOrBlank()) {
          publicSavedPathOrUri
        } else {
          val baseDir = attachmentsDir
          val destFile = File(baseDir, "${id}_$safeName")
          if (!destFile.canonicalPath.startsWith(baseDir.canonicalPath + File.separator)) {
            return@runCatching null
          }
          destFile.writeBytes(bytes)
          destFile.absolutePath
        }
        val info = AttachmentInfo(
          id = id,
          fileName = fileName,
          mimeType = mimeType,
          sizeBytes = bytes.size.toLong(),
          localPathOrUri = resolvedLocalPath,
          isVoiceNote = false,
        )
        info to bytes
      }.getOrNull()
    }

  suspend fun saveReceivedAttachmentBytes(
    id: String,
    fileName: String,
    mimeType: String,
    bytes: ByteArray,
    isVoiceNote: Boolean,
    durationSeconds: Long,
    isViewOnce: Boolean = false,
  ): AttachmentInfo = withContext(Dispatchers.IO) {
    val safeId = id.replace(Regex("[^a-zA-Z0-9_\\-]"), "_").take(64).ifBlank {
      UUID.randomUUID().toString()
    }
    val safeName = fileName.replace(Regex("[^a-zA-Z0-9._\\-\\u0600-\\u06FF]"), "_")
      .trim('.')
      .take(80)
      .ifBlank { "file" }
    val effectiveMime = resolveEffectiveMimeType(safeName, mimeType)
    val withinSizeLimit = bytes.size in 0..MAX_ATTACHMENT_BYTES

    val publicPathOrUri = if (withinSizeLimit && !isVoiceNote && !isViewOnce) {
      saveToPublicStorage(
        uniqueFileName = "${safeId.take(8)}_$safeName",
        mimeType = effectiveMime,
        bytes = bytes,
        isImage = effectiveMime.startsWith("image/"),
      )
    } else {
      null
    }

    val (saved, localPathOrUri) = if (!publicPathOrUri.isNullOrBlank()) {
      true to publicPathOrUri
    } else {
      val baseDir = attachmentsDir
      val destFile = File(baseDir, "${safeId}_$safeName")
      val isSafePath = runCatching {
        destFile.canonicalPath.startsWith(baseDir.canonicalPath + File.separator)
      }.getOrDefault(false)
      val wrotePrivate = if (isSafePath && withinSizeLimit) {
        runCatching { destFile.writeBytes(bytes) }.isSuccess
      } else {
        false
      }
      wrotePrivate to if (wrotePrivate) destFile.absolutePath else ""
    }

    AttachmentInfo(
      id = safeId,
      fileName = safeName,
      mimeType = effectiveMime,
      sizeBytes = bytes.size.toLong().coerceAtLeast(0L),
      localPathOrUri = localPathOrUri,
      isVoiceNote = isVoiceNote,
      durationSeconds = durationSeconds.coerceAtLeast(0L),
      isDownloaded = saved,
      isViewOnce = isViewOnce,
      isOpened = false,
    )
  }

  fun encodeWorkspace(snapshot: WorkspaceSnapshot): JSONObject {
    return JSONObject().apply {
      put("conversations", JSONArray().apply {
        snapshot.conversations.forEach { c ->
          put(
            JSONObject().apply {
              put("id", c.id)
              put("type", c.type.name)
              put("title", c.title)
              put("peerId", c.peerId)
              put("alias", c.alias)
              if (c.cellKey.isNotBlank()) put("cellKey", c.cellKey)
              put("presence", c.presence.name)
              put("lastMessagePreview", c.lastMessagePreview)
              put("lastTimestampMillis", c.lastTimestampMillis)
              put("unreadCount", c.unreadCount)
              put("isMuted", c.isMuted)
              put("isPinned", c.isPinned)
              if (!c.pinnedMessageId.isNullOrBlank()) put("pinnedMessageId", c.pinnedMessageId)
              if (c.disappearingDurationMillis > 0L) {
                put("disappearingDurationMillis", c.disappearingDurationMillis)
              }
              put("members", JSONArray().apply {
                c.members.forEach { m ->
                  put(
                    JSONObject().apply {
                      put("peerId", m.peerId)
                      put("displayName", m.displayName)
                      put("isAdmin", m.isAdmin)
                      put("presence", m.presence.name)
                    }
                  )
                }
              })
            }
          )
        }
      })

      put("messagesByConversation", JSONObject().apply {
        snapshot.messagesByConversation.forEach { (convId, list) ->
          put(convId, JSONArray().apply {
            list.forEach { msg ->
              put(
                JSONObject().apply {
                  put("id", msg.id)
                  put("conversationId", msg.conversationId)
                  put("senderId", msg.senderId)
                  put("senderName", msg.senderName)
                  put("subscriberId", msg.subscriberId)
                  put("text", msg.text)
                  put("timestampMillis", msg.timestampMillis)
                  put("isLocal", msg.isLocal)
                  put("isSystem", msg.isSystem)
                  put("deliveryState", msg.deliveryState.name)
                  if (msg.replyToId != null) put("replyToId", msg.replyToId)
                  if (msg.replyToSender != null) put("replyToSender", msg.replyToSender)
                  if (msg.replyToPreview != null) put("replyToPreview", msg.replyToPreview)
                  if (msg.isEdited) put("isEdited", true)
                  if (msg.expiryTimeMillis != null) put("expiryTimeMillis", msg.expiryTimeMillis)
                  if (!msg.failureReason.isNullOrBlank()) put("failureReason", msg.failureReason)
                  put("reactions", JSONObject().apply {
                    msg.reactions.forEach { (emoji, users) ->
                      put(emoji, JSONArray(users))
                    }
                  })
                  msg.attachment?.let { att ->
                    put("attachment", JSONObject().apply {
                      put("id", att.id)
                      put("fileName", att.fileName)
                      put("mimeType", att.mimeType)
                      put("sizeBytes", att.sizeBytes)
                      put("localPathOrUri", att.localPathOrUri)
                      put("isVoiceNote", att.isVoiceNote)
                      put("durationSeconds", att.durationSeconds)
                      put("isDownloaded", att.isDownloaded)
                      if (att.senderPeerId.isNotBlank()) put("senderPeerId", att.senderPeerId)
                      if (att.isViewOnce) put("isViewOnce", true)
                      if (att.isOpened) put("isOpened", true)
                    })
                  }
                }
              )
            }
          })
        }
      })

      put("pendingRequests", JSONArray().apply {
        snapshot.pendingRequests.forEach { req ->
          put(
            JSONObject().apply {
              put("id", req.id)
              put("fromPeerId", req.fromPeerId)
              put("fromDisplayName", req.fromDisplayName)
              put("fromAlias", req.fromAlias)
              put("fromPublicKey", req.fromPublicKey)
              put("isCallRequest", req.isCallRequest)
              put("isEncrypted", req.isEncrypted)
              put("timestampMillis", req.timestampMillis)
            }
          )
        }
      })
    }
  }

  fun decodeWorkspace(root: JSONObject): WorkspaceSnapshot {
    val convs = buildList {
      val arr = root.optJSONArray("conversations") ?: JSONArray()
      for (i in 0 until arr.length()) {
        val o = arr.optJSONObject(i) ?: continue
        val convId = o.safeString("id").trim().ifBlank { continue }
        val members = buildList {
          val mArr = o.optJSONArray("members") ?: JSONArray()
          for (j in 0 until mArr.length()) {
            val mo = mArr.optJSONObject(j) ?: continue
            val memberPeerId = mo.safeString("peerId").trim().ifBlank { continue }
            add(
              SwarmMember(
                peerId = memberPeerId,
                displayName = mo.safeString("displayName", "عضو"),
                isAdmin = mo.safeBoolean("isAdmin", false),
                presence = runCatching {
                  PresenceStatus.valueOf(mo.safeString("presence", PresenceStatus.OFFLINE.name))
                }.getOrDefault(PresenceStatus.OFFLINE),
              )
            )
          }
        }
        add(
          ConversationThread(
            id = convId,
            type = runCatching {
              ConversationType.valueOf(o.safeString("type", ConversationType.DIRECT.name))
            }.getOrDefault(ConversationType.DIRECT),
            title = o.safeString("title", "محادثة"),
            peerId = o.safeString("peerId", ""),
            alias = o.safeString("alias", ""),
            cellKey = o.safeString("cellKey", ""),
            presence = runCatching {
              PresenceStatus.valueOf(o.safeString("presence", PresenceStatus.OFFLINE.name))
            }.getOrDefault(PresenceStatus.OFFLINE),
            members = members,
            lastMessagePreview = o.safeString("lastMessagePreview", ""),
            lastTimestampMillis = o.safeLong("lastTimestampMillis", 0L),
            unreadCount = o.safeInt("unreadCount", 0).coerceAtLeast(0),
            isMuted = o.safeBoolean("isMuted", false),
            isPinned = o.safeBoolean("isPinned", false),
            pinnedMessageId = o.safeString("pinnedMessageId").ifBlank { null },
            disappearingDurationMillis = o.safeLong("disappearingDurationMillis", 0L).coerceAtLeast(0L),
          )
        )
      }
    }

    val msgMap = mutableMapOf<String, List<ChatMessage>>()
    val msgObj = root.optJSONObject("messagesByConversation")
    if (msgObj != null) {
      val keys = msgObj.keys()
      while (keys.hasNext()) {
        val convId = keys.next()
        val arr = msgObj.optJSONArray(convId) ?: continue
        val list = buildList {
          for (i in 0 until arr.length()) {
            val mo = arr.optJSONObject(i) ?: continue
            val msgId = mo.safeString("id").trim().ifBlank { continue }
            val reactMap = mutableMapOf<String, List<String>>()
            mo.optJSONObject("reactions")?.let { rObj ->
              val rKeys = rObj.keys()
              while (rKeys.hasNext()) {
                val emoji = rKeys.next()
                val uArr = rObj.optJSONArray(emoji) ?: continue
                reactMap[emoji] = buildList {
                  for (u in 0 until uArr.length()) {
                    val user = uArr.safeStringAt(u).trim()
                    if (user.isNotEmpty()) add(user)
                  }
                }
              }
            }
            val att = mo.optJSONObject("attachment")?.let { ao ->
              val attId = ao.safeString("id").trim()
              if (attId.isBlank()) {
                null
              } else {
                AttachmentInfo(
                  id = attId,
                  fileName = ao.safeString("fileName", "ملف"),
                  mimeType = ao.safeString("mimeType", "application/octet-stream"),
                  sizeBytes = ao.safeLong("sizeBytes", 0L).coerceAtLeast(0L),
                  localPathOrUri = ao.safeString("localPathOrUri", ""),
                  isVoiceNote = ao.safeBoolean("isVoiceNote", false),
                  durationSeconds = ao.safeLong("durationSeconds", 0L).coerceAtLeast(0L),
                  isDownloaded = ao.safeBoolean("isDownloaded", true),
                  senderPeerId = ao.safeString("senderPeerId", ""),
                  isViewOnce = ao.safeBoolean("isViewOnce", false),
                  isOpened = ao.safeBoolean("isOpened", false),
                )
              }
            }
            add(
              ChatMessage(
                id = msgId,
                conversationId = mo.safeString("conversationId", convId),
                senderId = mo.safeString("senderId", ""),
                senderName = mo.safeString("senderName", "مستخدم"),
                subscriberId = mo.safeString("subscriberId", ""),
                text = mo.safeString("text", ""),
                timestampMillis = mo.safeLong("timestampMillis", 0L),
                isLocal = mo.safeBoolean("isLocal", false),
                isSystem = mo.safeBoolean("isSystem", false),
                deliveryState = runCatching {
                  MessageDeliveryState.valueOf(
                    mo.safeString("deliveryState", MessageDeliveryState.SENT.name)
                  )
                }.getOrDefault(MessageDeliveryState.SENT),
                replyToId = mo.safeString("replyToId").ifBlank { null },
                replyToSender = mo.safeString("replyToSender").ifBlank { null },
                replyToPreview = mo.safeString("replyToPreview").ifBlank { null },
                reactions = reactMap,
                attachment = att,
                isEdited = mo.safeBoolean("isEdited", false),
                expiryTimeMillis = mo.safeLong("expiryTimeMillis", 0L).takeIf { it > 0L },
                failureReason = mo.safeString("failureReason").ifBlank { null },
              )
            )
          }
        }
        msgMap[convId] = list
      }
    }

    val pending = buildList {
      val arr = root.optJSONArray("pendingRequests") ?: JSONArray()
      for (i in 0 until arr.length()) {
        val o = arr.optJSONObject(i) ?: continue
        val reqId = o.safeString("id").trim().ifBlank { continue }
        val fromId = o.safeString("fromPeerId").trim().ifBlank { continue }
        add(
          PendingRequest(
            id = reqId,
            fromPeerId = fromId,
            fromDisplayName = o.safeString("fromDisplayName", "مستخدم"),
            fromAlias = o.safeString("fromAlias", ""),
            fromPublicKey = o.safeString("fromPublicKey", ""),
            isCallRequest = o.safeBoolean("isCallRequest", false),
            isEncrypted = o.safeBoolean("isEncrypted", false),
            timestampMillis = o.safeLong("timestampMillis", 0L),
          )
        )
      }
    }

    return deduplicateWorkspaceSnapshot(WorkspaceSnapshot(convs, msgMap, pending))
  }
}
