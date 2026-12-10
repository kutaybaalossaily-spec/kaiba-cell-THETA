package com.example.service

import android.app.AlarmManager
import android.app.ForegroundServiceStartNotAllowedException
import android.app.PendingIntent
import android.app.Service
import android.content.BroadcastReceiver
import android.content.Context
import android.content.Intent
import android.content.IntentFilter
import android.content.pm.ServiceInfo
import android.net.ConnectivityManager
import android.net.NetworkCapabilities
import android.net.wifi.WifiManager
import android.os.Build
import android.os.IBinder
import android.os.PowerManager
import android.os.SystemClock
import android.util.Log
import androidx.core.app.ServiceCompat
import androidx.core.content.ContextCompat
import com.example.notifications.DeviceNotificationAdapter
import kotlinx.coroutines.CoroutineExceptionHandler
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch

/**
 * Clean Android native bridge (`nativeBridge`) hook coordinating background keep-alive execution,
 * background reception state tracking, active-task power lock exceptions, and diagnostic visibility.
 */
object NativeBackgroundBridge {
  private val _isKeepAliveActive = MutableStateFlow(false)
  val isKeepAliveActive: StateFlow<Boolean> = _isKeepAliveActive.asStateFlow()

  private val _lastSignalTimestampMillis = MutableStateFlow(0L)
  val lastSignalTimestampMillis: StateFlow<Long> = _lastSignalTimestampMillis.asStateFlow()

  private val _isAppInForeground = MutableStateFlow(false)
  val isAppInForeground: StateFlow<Boolean> = _isAppInForeground.asStateFlow()

  private val _hasActiveCall = MutableStateFlow(false)
  val hasActiveCall: StateFlow<Boolean> = _hasActiveCall.asStateFlow()

  private val _hasActiveTransfer = MutableStateFlow(false)
  val hasActiveTransfer: StateFlow<Boolean> = _hasActiveTransfer.asStateFlow()

  fun hasActiveBackgroundWork(): Boolean = _hasActiveCall.value || _hasActiveTransfer.value

  fun shouldThrottleBackground(): Boolean = !_isAppInForeground.value && !hasActiveBackgroundWork()

  fun updateTaskState(
    context: Context,
    inForeground: Boolean,
    hasActiveCall: Boolean,
    hasActiveTransfer: Boolean,
    displayName: String = "",
  ) {
    val prevActive = hasActiveBackgroundWork()
    _isAppInForeground.value = inForeground
    _hasActiveCall.value = hasActiveCall
    _hasActiveTransfer.value = hasActiveTransfer
    val nowActive = hasActiveCall || hasActiveTransfer

    CommunicationKeepAliveService.syncPowerStateFromBridge(
      context = context,
      hasActiveWork = nowActive,
      inForeground = inForeground,
      justCompletedWork = prevActive && !nowActive,
      displayName = displayName,
    )
  }

  fun startKeepAlive(context: Context, displayName: String) {
    CommunicationKeepAliveService.start(context, displayName)
  }

  fun stopKeepAlive(context: Context) {
    _isKeepAliveActive.value = false
    _hasActiveCall.value = false
    _hasActiveTransfer.value = false
    CommunicationKeepAliveService.stop(context)
  }

  fun recordSignalActivity() {
    _lastSignalTimestampMillis.value = System.currentTimeMillis()
  }

  internal fun markServiceRunning(running: Boolean) {
    _isKeepAliveActive.value = running
    if (running) {
      _lastSignalTimestampMillis.value = System.currentTimeMillis()
    }
  }
}

/**
 * Foreground keep-alive service + JobScheduler fallback that keeps Mesh WebSocket relays and
 * local signaling available in the background without holding WakeLocks or WifiLocks while idle.
 * Full high-performance locks are held ONLY while an active call or file transfer is in progress
 * and are released immediately upon completion or screen-off when idle.
 */
class CommunicationKeepAliveService : Service() {

  private var wifiLock: WifiManager.WifiLock? = null
  private var cpuWakeLock: PowerManager.WakeLock? = null
  private val lockSync = Any()
  private val serviceExceptionHandler = CoroutineExceptionHandler { _, throwable ->
    Log.w("KeepAliveService", "Background watchdog error: ${throwable.message}", throwable)
  }
  private val serviceScope = CoroutineScope(SupervisorJob() + Dispatchers.Default + serviceExceptionHandler)
  private var watchdogJob: Job? = null
  private var screenReceiverRegistered = false

  @Volatile
  private var isExplicitlyStopped = false

  private val screenStateReceiver = object : BroadcastReceiver() {
    override fun onReceive(context: Context?, intent: Intent?) {
      when (intent?.action) {
        Intent.ACTION_SCREEN_OFF -> {
          // Immediately drop locks when screen turns off unless a call or file transfer is active
          if (!NativeBackgroundBridge.hasActiveBackgroundWork()) {
            releaseWifiLockSafely()
            releaseCpuWakeLockSafely()
            runCatching {
              KaibaCellEngine.getInstance(applicationContext).onScreenOffIdleCheck()
            }
          }
        }
        Intent.ACTION_SCREEN_ON -> {
          if (NativeBackgroundBridge.hasActiveBackgroundWork()) {
            syncPowerLocks(hasActiveWork = true)
          }
        }
      }
    }
  }

  override fun onCreate() {
    super.onCreate()
    activeInstance = this
    if (stopRequestedFromApp) {
      stopSelf()
      return
    }
    if (!promoteToForeground("")) {
      stopSelf()
      return
    }
    registerScreenReceiverSafely()
    // Only acquire WakeLock / WifiLock if a call or file transfer is actually running
    syncPowerLocks(hasActiveWork = NativeBackgroundBridge.hasActiveBackgroundWork())
    NativeBackgroundBridge.markServiceRunning(true)
    startBackgroundWatchdog()
  }

  private fun registerScreenReceiverSafely() {
    if (screenReceiverRegistered) return
    runCatching {
      val filter = IntentFilter().apply {
        addAction(Intent.ACTION_SCREEN_OFF)
        addAction(Intent.ACTION_SCREEN_ON)
      }
      if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
        registerReceiver(screenStateReceiver, filter, Context.RECEIVER_NOT_EXPORTED)
      } else {
        @Suppress("DEPRECATION")
        registerReceiver(screenStateReceiver, filter)
      }
      screenReceiverRegistered = true
    }
  }

  private fun unregisterScreenReceiverSafely() {
    if (!screenReceiverRegistered) return
    runCatching { unregisterReceiver(screenStateReceiver) }
    screenReceiverRegistered = false
  }

  private fun stopAndReleaseResources() {
    isExplicitlyStopped = true
    NativeBackgroundBridge.markServiceRunning(false)
    watchdogJob?.cancel()
    watchdogJob = null
    BackgroundKeepAliveJobService.cancel(applicationContext)
    releaseWifiLockSafely()
    releaseCpuWakeLockSafely()
    runCatching {
      ServiceCompat.stopForeground(this, ServiceCompat.STOP_FOREGROUND_REMOVE)
    }
    stopSelf()
  }

  override fun onStartCommand(intent: Intent?, flags: Int, startId: Int): Int {
    if (intent?.action == ACTION_STOP || stopRequestedFromApp) {
      stopAndReleaseResources()
      return START_NOT_STICKY
    }
    if (intent?.action == ACTION_SYNC_LOCKS) {
      syncPowerLocks(hasActiveWork = NativeBackgroundBridge.hasActiveBackgroundWork())
      return START_STICKY
    }

    isExplicitlyStopped = false
    val displayName = intent?.getStringExtra(EXTRA_DISPLAY_NAME).orEmpty()
    if (!promoteToForeground(displayName)) {
      NativeBackgroundBridge.markServiceRunning(false)
      stopSelf()
      return START_NOT_STICKY
    }

    syncPowerLocks(hasActiveWork = NativeBackgroundBridge.hasActiveBackgroundWork())

    serviceScope.launch {
      val engine = runCatching { KaibaCellEngine.getInstance(applicationContext) }.getOrNull()
      if (intent == null && engine != null) {
        // After OS process kill (START_STICKY null intent), wait briefly for initial datastore hydration.
        delay(250L)
        if (!engine.uiState.value.isUnlocked) {
          stopAndReleaseResources()
          return@launch
        }
      }
      runCatching { engine?.ensureStartedInBackground() }
    }

    BackgroundKeepAliveJobService.schedule(applicationContext)
    NativeBackgroundBridge.markServiceRunning(true)
    startBackgroundWatchdog()
    return START_STICKY
  }

  private fun promoteToForeground(displayName: String): Boolean {
    val engineState = runCatching { KaibaCellEngine.getInstance(applicationContext).uiState.value }.getOrNull()
    val resolvedName = displayName.ifBlank { engineState?.displayName.orEmpty() }
    val language = engineState?.appLanguage ?: com.example.model.AppLanguage.ARABIC
    val notification = DeviceNotificationAdapter(applicationContext)
      .buildBackgroundServiceNotification(resolvedName, language)

    return try {
      if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q) {
        ServiceCompat.startForeground(
          this,
          DeviceNotificationAdapter.FOREGROUND_SERVICE_NOTIFICATION_ID,
          notification,
          ServiceInfo.FOREGROUND_SERVICE_TYPE_DATA_SYNC,
        )
      } else {
        startForeground(
          DeviceNotificationAdapter.FOREGROUND_SERVICE_NOTIFICATION_ID,
          notification,
        )
      }
      true
    } catch (e: Exception) {
      if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.S && e is ForegroundServiceStartNotAllowedException) {
        Log.w("KeepAliveService", "Foreground service start not allowed from background: ${e.message}")
      } else {
        Log.w("KeepAliveService", "Failed to promote service to foreground: ${e.message}")
      }
      if (!isExplicitlyStopped && !stopRequestedFromApp) {
        BackgroundKeepAliveJobService.scheduleImmediateWake(applicationContext)
      }
      false
    }
  }

  private fun hasActiveNetwork(): Boolean {
    return runCatching {
      val cm = applicationContext.getSystemService(Context.CONNECTIVITY_SERVICE) as? ConnectivityManager
        ?: return true
      val active = cm.activeNetwork ?: return false
      val caps = cm.getNetworkCapabilities(active) ?: return false
      caps.hasCapability(NetworkCapabilities.NET_CAPABILITY_INTERNET)
    }.getOrDefault(true)
  }

  private fun isDeviceInteractive(): Boolean {
    return runCatching {
      val pm = applicationContext.getSystemService(Context.POWER_SERVICE) as? PowerManager
      pm?.isInteractive != false
    }.getOrDefault(true)
  }

  private fun startBackgroundWatchdog() {
    if (watchdogJob?.isActive == true) return
    watchdogJob = serviceScope.launch {
      while (isActive) {
        // When idle in background with no active call or file transfer, back off heavily (5 min)
        // so the CPU can enter deep sleep cleanly.
        val intervalMs = if (NativeBackgroundBridge.shouldThrottleBackground()) {
          IDLE_WATCHDOG_INTERVAL_MS
        } else {
          ACTIVE_WATCHDOG_INTERVAL_MS
        }
        delay(intervalMs)
        val hasActiveWork = NativeBackgroundBridge.hasActiveBackgroundWork()
        syncPowerLocks(hasActiveWork = hasActiveWork)
        if (!hasActiveNetwork()) continue
        if (!hasActiveWork && NativeBackgroundBridge.shouldThrottleBackground() && !isDeviceInteractive()) {
          // Do not spin up sockets/discovery while screen is off and idle; relays maintain own backoff
          continue
        }
        runCatching {
          KaibaCellEngine.getInstance(applicationContext).ensureStartedInBackground()
        }
      }
    }
  }

  internal fun syncPowerLocks(hasActiveWork: Boolean) {
    if (hasActiveWork) {
      acquireWifiLockSafely()
      acquireBoundedCpuWakeLock(ACTIVE_TASK_WAKELOCK_TIMEOUT_MS)
    } else {
      releaseWifiLockSafely()
      releaseCpuWakeLockSafely()
    }
  }

  override fun onTaskRemoved(rootIntent: Intent?) {
    super.onTaskRemoved(rootIntent)
    if (isExplicitlyStopped || stopRequestedFromApp) return
    val state = runCatching { KaibaCellEngine.getInstance(applicationContext).uiState.value }.getOrNull()
    if (state?.isUnlocked == true) {
      BackgroundKeepAliveJobService.schedule(applicationContext)
      BackgroundKeepAliveJobService.scheduleImmediateWake(applicationContext)
      runCatching {
        val restartIntent = Intent(applicationContext, CommunicationKeepAliveService::class.java).apply {
          action = ACTION_START
          putExtra(EXTRA_DISPLAY_NAME, state.displayName)
        }
        val piFlags = PendingIntent.FLAG_ONE_SHOT or PendingIntent.FLAG_IMMUTABLE
        val pendingIntent = if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
          PendingIntent.getForegroundService(applicationContext, 7001, restartIntent, piFlags)
        } else {
          PendingIntent.getService(applicationContext, 7001, restartIntent, piFlags)
        }
        val alarmManager = getSystemService(Context.ALARM_SERVICE) as? AlarmManager
        alarmManager?.set(
          AlarmManager.ELAPSED_REALTIME_WAKEUP,
          SystemClock.elapsedRealtime() + 1200L,
          pendingIntent,
        )
      }
    }
  }

  override fun onDestroy() {
    if (activeInstance === this) {
      activeInstance = null
    }
    unregisterScreenReceiverSafely()
    watchdogJob?.cancel()
    watchdogJob = null
    serviceScope.cancel()
    runCatching { KaibaCellEngine.getInstance(applicationContext).closeUpnpMapping() }
    val state = runCatching { KaibaCellEngine.getInstance(applicationContext).uiState.value }.getOrNull()
    val shouldReschedule = !isExplicitlyStopped && !stopRequestedFromApp && state?.isUnlocked == true
    val stillScheduled = if (shouldReschedule) {
      BackgroundKeepAliveJobService.schedule(applicationContext)
    } else {
      BackgroundKeepAliveJobService.cancel(applicationContext)
      false
    }
    NativeBackgroundBridge.markServiceRunning(stillScheduled)
    releaseWifiLockSafely()
    releaseCpuWakeLockSafely()
    super.onDestroy()
  }

  override fun onBind(intent: Intent?): IBinder? = null

  @Suppress("DEPRECATION")
  private fun acquireWifiLockSafely() {
    synchronized(lockSync) {
      runCatching {
        val wifiManager = applicationContext.getSystemService(Context.WIFI_SERVICE) as? WifiManager
          ?: return
        if (wifiLock == null) {
          val mode = if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q) {
            WifiManager.WIFI_MODE_FULL_LOW_LATENCY
          } else {
            WifiManager.WIFI_MODE_FULL_HIGH_PERF
          }
          wifiLock = wifiManager.createWifiLock(
            mode,
            "KaibaCell:KeepAliveWifiLock",
          ).apply {
            setReferenceCounted(false)
          }
        }
        if (wifiLock?.isHeld == false) {
          wifiLock?.acquire()
        }
      }
    }
  }

  private fun releaseWifiLockSafely() {
    synchronized(lockSync) {
      runCatching {
        if (wifiLock?.isHeld == true) {
          wifiLock?.release()
        }
      }
      wifiLock = null
    }
  }

  private fun acquireBoundedCpuWakeLock(durationMs: Long = ACTIVE_TASK_WAKELOCK_TIMEOUT_MS) {
    synchronized(lockSync) {
      runCatching {
        val pm = applicationContext.getSystemService(Context.POWER_SERVICE) as? PowerManager ?: return
        if (cpuWakeLock == null) {
          cpuWakeLock = pm.newWakeLock(PowerManager.PARTIAL_WAKE_LOCK, "KaibaCell:KeepAliveCpuLock").apply {
            setReferenceCounted(false)
          }
        }
        cpuWakeLock?.acquire(durationMs)
      }
    }
  }

  private fun releaseCpuWakeLockSafely() {
    synchronized(lockSync) {
      runCatching {
        if (cpuWakeLock?.isHeld == true) {
          cpuWakeLock?.release()
        }
      }
      cpuWakeLock = null
    }
  }

  companion object {
    const val ACTION_START = "com.example.action.START_KEEP_ALIVE"
    const val ACTION_STOP = "com.example.action.STOP_KEEP_ALIVE"
    const val ACTION_SYNC_LOCKS = "com.example.action.SYNC_KEEP_ALIVE_LOCKS"
    const val EXTRA_DISPLAY_NAME = "extra_display_name"
    private const val ACTIVE_WATCHDOG_INTERVAL_MS = 60_000L
    private const val IDLE_WATCHDOG_INTERVAL_MS = 300_000L
    private const val ACTIVE_TASK_WAKELOCK_TIMEOUT_MS = 120_000L

    @Volatile
    private var stopRequestedFromApp = false

    @Volatile
    private var activeInstance: CommunicationKeepAliveService? = null

    fun syncPowerStateFromBridge(
      context: Context,
      hasActiveWork: Boolean,
      inForeground: Boolean,
      justCompletedWork: Boolean,
      displayName: String,
    ) {
      val service = activeInstance
      if (service != null) {
        service.syncPowerLocks(hasActiveWork)
      } else if (hasActiveWork && !inForeground && !stopRequestedFromApp) {
        // Active call or file transfer continuing in background needs foreground service protection
        start(context, displayName)
      }
      if (justCompletedWork && service != null) {
        service.syncPowerLocks(false)
      }
    }

    fun start(context: Context, displayName: String) {
      stopRequestedFromApp = false
      val scheduled = BackgroundKeepAliveJobService.schedule(context)
      val intent = Intent(context, CommunicationKeepAliveService::class.java).apply {
        action = ACTION_START
        putExtra(EXTRA_DISPLAY_NAME, displayName)
      }
      val started = runCatching {
        ContextCompat.startForegroundService(context, intent)
        true
      }.getOrDefault(false)
      if (!started) {
        BackgroundKeepAliveJobService.scheduleImmediateWake(context)
      }
      if (started || scheduled) {
        NativeBackgroundBridge.markServiceRunning(true)
      }
    }

    fun stop(context: Context) {
      stopRequestedFromApp = true
      activeInstance?.syncPowerLocks(false)
      BackgroundKeepAliveJobService.cancel(context)
      val intent = Intent(context, CommunicationKeepAliveService::class.java)
      runCatching {
        context.stopService(intent)
      }
    }
  }
}
