package com.example

import android.app.Application
import android.content.Context
import android.media.AudioManager
import android.os.Build
import com.example.service.KaibaCellEngine
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch

class KaibaCellApplication : Application() {

  @Volatile
  var isAppInForeground: Boolean = false

  private val applicationScope = CoroutineScope(SupervisorJob() + Dispatchers.Default)

  override fun onCreate() {
    super.onCreate()
    // Initialize the process-scoped Kaiba Cell engine so signaling, notifications,
    // and keep-alive work seamlessly even when MainActivity is closed.
    val engine = KaibaCellEngine.getInstance(this)
    startBackgroundAudioWatchdog(engine)
  }

  private fun startBackgroundAudioWatchdog(engine: KaibaCellEngine) {
    applicationScope.launch {
      while (isActive) {
        delay(5_000L)
        runCatching {
          val inForeground = isAppInForeground || engine.isAppCurrentlyInForeground()
          val hasActiveCall = engine.isCallInProgress() ||
            engine.webRtcEngine.isCallActive ||
            engine.hasActiveTelecomConnection()

          if (!hasActiveCall) {
            val audioManager = getSystemService(Context.AUDIO_SERVICE) as? AudioManager ?: return@runCatching
            if (audioManager.mode != AudioManager.MODE_NORMAL || !inForeground) {
              if (audioManager.mode != AudioManager.MODE_NORMAL) {
                engine.webRtcEngine.enforceSpeakerMode()
              }
            }
          }
        }
      }
    }
  }
}
