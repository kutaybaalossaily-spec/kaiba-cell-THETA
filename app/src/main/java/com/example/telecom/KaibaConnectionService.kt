package com.example.telecom

import android.content.Context
import android.content.Intent
import android.media.AudioManager
import android.os.Build
import android.os.Bundle
import android.telecom.Connection
import android.telecom.ConnectionRequest
import android.telecom.ConnectionService
import android.telecom.DisconnectCause
import android.telecom.PhoneAccountHandle
import android.telecom.TelecomManager
import android.util.Log
import com.example.service.KaibaCellEngine
import java.lang.ref.WeakReference
import java.util.UUID
import java.util.concurrent.CopyOnWriteArraySet

/**
 * Self-Managed ConnectionService that creates [KaibaConnection] instances for
 * outgoing and incoming Kaiba Cell VoIP/video calls and stops itself once calls end.
 */
class KaibaConnectionService : ConnectionService() {

  override fun onCreate() {
    super.onCreate()
    activeServiceRef = WeakReference(this)
  }

  override fun onCreateOutgoingConnection(
    connectionManagerPhoneAccount: PhoneAccountHandle?,
    request: ConnectionRequest?,
  ): Connection {
    activeServiceRef = WeakReference(this)
    val extras = resolveCallExtras(request)
    val callId = extras?.getString(EXTRA_CALL_ID).orEmpty().ifBlank { UUID.randomUUID().toString() }
    val displayName = extras?.getString(EXTRA_DISPLAY_NAME).orEmpty().ifBlank { "Kaiba Cell" }
    val isVideo = extras?.getBoolean(EXTRA_IS_VIDEO, false) ?: false

    val connection = KaibaConnection(
      context = applicationContext,
      callId = callId,
      isOutgoing = true,
      isVideoCall = isVideo,
    ).apply {
      setAddress(request?.address, TelecomManager.PRESENTATION_ALLOWED)
      setCallerDisplayName(displayName, TelecomManager.PRESENTATION_ALLOWED)
      setInitializing()
      setDialing()
    }

    runCatching {
      KaibaCellEngine.getInstance(applicationContext).attachTelecomConnection(callId, connection)
    }
    return connection
  }

  override fun onCreateIncomingConnection(
    connectionManagerPhoneAccount: PhoneAccountHandle?,
    request: ConnectionRequest?,
  ): Connection {
    activeServiceRef = WeakReference(this)
    val extras = resolveCallExtras(request)
    val callId = extras?.getString(EXTRA_CALL_ID).orEmpty().ifBlank { UUID.randomUUID().toString() }
    val displayName = extras?.getString(EXTRA_DISPLAY_NAME).orEmpty().ifBlank { "Kaiba Cell" }
    val isVideo = extras?.getBoolean(EXTRA_IS_VIDEO, false) ?: false

    val connection = KaibaConnection(
      context = applicationContext,
      callId = callId,
      isOutgoing = false,
      isVideoCall = isVideo,
    ).apply {
      setAddress(request?.address, TelecomManager.PRESENTATION_ALLOWED)
      setCallerDisplayName(displayName, TelecomManager.PRESENTATION_ALLOWED)
      setRinging()
    }

    runCatching {
      KaibaCellEngine.getInstance(applicationContext).attachTelecomConnection(callId, connection)
    }
    return connection
  }

  override fun onCreateOutgoingConnectionFailed(
    connectionManagerPhoneAccount: PhoneAccountHandle?,
    request: ConnectionRequest?,
  ) {
    super.onCreateOutgoingConnectionFailed(connectionManagerPhoneAccount, request)
    val callId = resolveCallExtras(request)?.getString(EXTRA_CALL_ID).orEmpty()
    Log.w(TAG, "Outgoing Telecom connection creation failed for callId=$callId")
    stopServiceIfIdle(applicationContext)
  }

  override fun onCreateIncomingConnectionFailed(
    connectionManagerPhoneAccount: PhoneAccountHandle?,
    request: ConnectionRequest?,
  ) {
    super.onCreateIncomingConnectionFailed(connectionManagerPhoneAccount, request)
    val callId = resolveCallExtras(request)?.getString(EXTRA_CALL_ID).orEmpty()
    Log.w(TAG, "Incoming Telecom connection creation failed for callId=$callId")
    stopServiceIfIdle(applicationContext)
  }

  override fun onUnbind(intent: Intent?): Boolean {
    stopSelfIfNoActiveConnections()
    return super.onUnbind(intent)
  }

  override fun onDestroy() {
    if (activeServiceRef?.get() === this) {
      activeServiceRef = null
    }
    super.onDestroy()
    val hasActive = runCatching {
      activeConnections.isNotEmpty() ||
        KaibaCellEngine.getInstance(applicationContext).hasActiveTelecomConnection()
    }.getOrDefault(false)
    if (!hasActive) {
      val audioManager = applicationContext.getSystemService(Context.AUDIO_SERVICE) as? AudioManager
      if (audioManager != null) {
        runCatching { audioManager.mode = AudioManager.MODE_NORMAL }
        runCatching {
          @Suppress("DEPRECATION")
          audioManager.abandonAudioFocus(null)
        }
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.S) {
          runCatching { audioManager.clearCommunicationDevice() }
        } else {
          runCatching {
            @Suppress("DEPRECATION")
            audioManager.isSpeakerphoneOn = false
          }
        }
      }
    }
  }

  private fun stopSelfIfNoActiveConnections() {
    if (activeConnections.isEmpty()) {
      runCatching { stopSelf() }
    }
  }

  private fun resolveCallExtras(request: ConnectionRequest?): Bundle? {
    val base = request?.extras ?: return null
    val nestedOutgoing = base.getBundle(TelecomManager.EXTRA_OUTGOING_CALL_EXTRAS)
    return if (nestedOutgoing != null && !nestedOutgoing.isEmpty) {
      Bundle(base).apply { putAll(nestedOutgoing) }
    } else {
      base
    }
  }

  companion object {
    private const val TAG = "KaibaConnectionService"
    const val EXTRA_CALL_ID = "kaiba_telecom_call_id"
    const val EXTRA_PEER_ID = "kaiba_telecom_peer_id"
    const val EXTRA_DISPLAY_NAME = "kaiba_telecom_display_name"
    const val EXTRA_IS_VIDEO = "kaiba_telecom_is_video"
    const val EXTRA_CONVERSATION_ID = "kaiba_telecom_conversation_id"

    private val activeConnections = CopyOnWriteArraySet<KaibaConnection>()

    @Volatile
    private var activeServiceRef: WeakReference<KaibaConnectionService>? = null

    fun registerActiveConnection(connection: KaibaConnection) {
      activeConnections.add(connection)
    }

    fun unregisterActiveConnection(connection: KaibaConnection, context: Context? = null) {
      activeConnections.remove(connection)
      if (activeConnections.isEmpty()) {
        stopServiceIfIdle(context)
      }
    }

    fun forceDisconnectAll(
      context: Context,
      causeCode: Int = DisconnectCause.LOCAL,
    ) {
      val snapshot = activeConnections.toList()
      activeConnections.clear()
      snapshot.forEach { conn ->
        runCatching { conn.forceDisconnect(causeCode) }
      }
      stopServiceIfIdle(context)
    }

    fun hasAnyActiveConnection(): Boolean = activeConnections.isNotEmpty()

    fun stopServiceIfIdle(context: Context? = null) {
      if (activeConnections.isNotEmpty()) return
      activeServiceRef?.get()?.let { service ->
        runCatching { service.stopSelf() }
      }
      context?.applicationContext?.let { appCtx ->
        runCatching {
          appCtx.stopService(Intent(appCtx, KaibaConnectionService::class.java))
        }
      }
    }

    fun createFailedConnection(): Connection =
      Connection.createFailedConnection(DisconnectCause(DisconnectCause.ERROR))
  }
}
