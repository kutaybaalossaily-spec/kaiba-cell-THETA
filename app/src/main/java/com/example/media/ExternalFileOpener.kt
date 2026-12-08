package com.example.media

import android.app.Activity
import android.content.ContentResolver
import android.content.Context
import android.content.Intent
import android.net.Uri
import android.webkit.MimeTypeMap
import android.widget.Toast
import androidx.core.content.ContextCompat
import androidx.core.content.FileProvider
import java.io.File

fun openFileExternally(
  context: Context,
  fileUri: Uri,
  mimeType: String,
) {
  val resolvedUri = runCatching {
    when (fileUri.scheme) {
      ContentResolver.SCHEME_CONTENT -> fileUri
      ContentResolver.SCHEME_FILE, null, "" -> {
        val filePath = fileUri.path ?: fileUri.toString()
        val file = File(filePath)
        FileProvider.getUriForFile(
          context,
          "${context.packageName}.fileprovider",
          file,
        )
      }
      else -> fileUri
    }
  }.getOrElse {
    Toast.makeText(context, "لا يوجد تطبيق لفتح هذا الملف", Toast.LENGTH_SHORT).show()
    return
  }

  val resolvedMime = resolveOpenableMimeType(context, resolvedUri, mimeType)
  val intent = Intent(Intent.ACTION_VIEW).apply {
    setDataAndType(resolvedUri, resolvedMime)
    addFlags(Intent.FLAG_GRANT_READ_URI_PERMISSION)
    if (context !is Activity) {
      addFlags(Intent.FLAG_ACTIVITY_NEW_TASK)
    }
  }

  try {
    ContextCompat.startActivity(context, intent, null)
  } catch (_: Exception) {
    Toast.makeText(context, "لا يوجد تطبيق لفتح هذا الملف", Toast.LENGTH_SHORT).show()
  }
}

fun openFileExternally(
  context: Context,
  localPathOrUri: String,
  mimeType: String,
) {
  val trimmed = localPathOrUri.trim()
  if (trimmed.isBlank()) {
    Toast.makeText(context, "لا يوجد تطبيق لفتح هذا الملف", Toast.LENGTH_SHORT).show()
    return
  }
  val uri = if (trimmed.startsWith("content://") || trimmed.startsWith("file://")) {
    Uri.parse(trimmed)
  } else {
    Uri.fromFile(File(trimmed))
  }
  openFileExternally(context = context, fileUri = uri, mimeType = mimeType)
}

private fun resolveOpenableMimeType(
  context: Context,
  uri: Uri,
  rawMimeType: String,
): String {
  val trimmed = rawMimeType.trim()
  if (trimmed.isNotBlank() && trimmed != "application/octet-stream") {
    return trimmed
  }
  val resolverMime = runCatching { context.contentResolver.getType(uri) }.getOrNull().orEmpty().trim()
  if (resolverMime.isNotBlank() && resolverMime != "application/octet-stream") {
    return resolverMime
  }
  val ext = uri.toString().substringAfterLast('.', "").substringBefore('?').lowercase()
  if (ext.isNotBlank()) {
    MimeTypeMap.getSingleton().getMimeTypeFromExtension(ext)?.let { inferred ->
      if (inferred.isNotBlank()) return inferred
    }
  }
  return "*/*"
}
