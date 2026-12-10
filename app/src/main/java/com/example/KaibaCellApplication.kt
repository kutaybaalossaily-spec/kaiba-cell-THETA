package com.example

import android.app.Activity
import android.app.Application
import android.content.Context
import android.media.AudioManager
import android.os.Bundle
import com.example.service.KaibaCellEngine
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch

class KaibaCellApplication : Application() {

  @Volatile
  var isAppInForeground: Boolean = false

  private val applicationScope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
  private var startedActivityCount = 0
  private var audioCheckJob: Job? = null

  override fun onCreate() {
    super.onCreate()
    // Initialize the process-scoped Kaiba Cell engine so signaling, notifications,
    // and keep-alive work seamlessly even when MainActivity is closed.
    val engine = KaibaCellEngine.getInstance(this)
    registerActivityLifecycleCallbacks(object : ActivityLifecycleCallbacks {
      override fun onActivityCreated(activity: Activity, savedInstanceState: Bundle?) = Unit
      override fun onActivityResumed(activity: Activity) = Unit
      override fun onActivityPaused(activity: Activity) = Unit
      override fun onActivitySaveInstanceState(activity: Activity, outState: Bundle) = Unit
      override fun onActivityDestroyed(activity: Activity) = Unit

      override fun onActivityStarted(activity: Activity) {
        val wasInBackground = startedActivityCount == 0
        startedActivityCount++
        isAppInForeground = true
        if (wasInBackground) {
          engine.setAppForeground(true)
        }
      }

      override fun onActivityStopped(activity: Activity) {
        if (startedActivityCount > 0) startedActivityCount--
        if (startedActivityCount == 0 && !activity.isChangingConfigurations) {
          isAppInForeground = false
          engine.setAppForeground(false)
          scheduleBoundedAudioResetCheck(engine)
        }
      }
    })
  }

  /**
   * Runs only a short bounded check when transitioning to background or ending a call so we never
   * poll AudioManager every 5 seconds while the app sits idle in the background.
   */
  fun scheduleBoundedAudioResetCheck(engine: KaibaCellEngine = KaibaCellEngine.getInstance(this)) {
    audioCheckJob?.cancel()
    audioCheckJob = applicationScope.launch {
      repeat(2) { attempt ->
        if (attempt > 0) delay(3_000L)
        if (!isActive) return@launch
        runCatching {
          val hasActiveCall = engine.isCallInProgress() ||
            engine.webRtcEngine.isCallActive ||
            engine.hasActiveTelecomConnection()
          if (hasActiveCall) return@launch

          val audioManager = getSystemService(Context.AUDIO_SERVICE) as? AudioManager ?: return@launch
          if (audioManager.mode != AudioManager.MODE_NORMAL) {
            engine.webRtcEngine.enforceSpeakerMode()
          } else {
            return@launch
          }
        }
      }
    }
  }
}
