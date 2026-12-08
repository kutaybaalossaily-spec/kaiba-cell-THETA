package com.example.telecom

import android.content.Context
import android.os.Build
import android.os.OutcomeReceiver
import android.telecom.CallAudioState
import android.telecom.CallEndpoint
import android.telecom.CallEndpointException
import android.telecom.Connection
import android.telecom.DisconnectCause
import android.telecom.VideoProfile
import android.util.Log
import com.example.service.KaibaCellEngine

/**
 * Self-Managed Telecom Connection representing a Kaiba Cell voice or video call.
 * Delegates system audio mode, focus, and route management (earpiece / speaker / Bluetooth)
 * to the Android Telecom framework.
 */
class KaibaConnection(
  context: Context,
  val callId: String,
  val isOutgoing: Boolean,
  val isVideoCall: Boolean,
) : Connection() {

  private val appContext = context.applicationContext

  @Volatile
  private var isTerminal = false

  @Volatile
  private var suppressEngineCallbacks = false

  @Volatile
  private var audioCleanedUp = false

  @Volatile
  private var pendingSpeakerRoute: Boolean? = if (isVideoCall) true else null

  @Volatile
  private var availableEndpoints: List<CallEndpoint> = emptyList()

  init {
    if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
      setConnectionProperties(PROPERTY_SELF_MANAGED)
    }
    setAudioModeIsVoip(true)
    setVideoState(
      if (isVideoCall) VideoProfile.STATE_BIDIRECTIONAL else VideoProfile.STATE_AUDIO_ONLY
    )
    KaibaConnectionService.registerActiveConnection(this)
  }

  fun markDialingFromEngine(preferSpeaker: Boolean = isVideoCall) {
    if (isTerminal) return
    pendingSpeakerRoute = if (preferSpeaker) true else null
    runCatching { setDialing() }
    if (preferSpeaker) {
      updateAudioRoute(true)
    }
  }

  fun markActiveFromEngine(preferSpeaker: Boolean) {
    if (isTerminal) return
    pendingSpeakerRoute = preferSpeaker
    runCatching { setActive() }
    updateAudioRoute(preferSpeaker)
  }

  fun updateAudioRoute(speakerOn: Boolean) {
    if (isTerminal) return
    pendingSpeakerRoute = speakerOn

    if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.UPSIDE_DOWN_CAKE) {
      val endpoints = availableEndpoints
      if (endpoints.isNotEmpty()) {
        val targetEndpoint = if (speakerOn) {
          endpoints.firstOrNull { it.endpointType == CallEndpoint.TYPE_SPEAKER }
        } else {
          endpoints.firstOrNull { it.endpointType == CallEndpoint.TYPE_BLUETOOTH }
            ?: endpoints.firstOrNull { it.endpointType == CallEndpoint.TYPE_WIRED_HEADSET }
            ?: endpoints.firstOrNull { it.endpointType == CallEndpoint.TYPE_EARPIECE }
        }
        if (targetEndpoint != null) {
          runCatching {
            requestCallEndpointChange(
              targetEndpoint,
              appContext.mainExecutor,
              object : OutcomeReceiver<Void, CallEndpointException> {
                override fun onResult(result: Void?) {}
                override fun onError(error: CallEndpointException) {
                  Log.w(TAG, "requestCallEndpointChange($speakerOn) failed: ${error.message}")
                }
              },
            )
          }
          return
        }
      }
    }

    if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
      runCatching {
        @Suppress("DEPRECATION")
        val supported = callAudioState?.supportedRouteMask ?: 0
        @Suppress("DEPRECATION")
        val route = if (speakerOn) {
          CallAudioState.ROUTE_SPEAKER
        } else {
          when {
            (supported and CallAudioState.ROUTE_BLUETOOTH) != 0 -> CallAudioState.ROUTE_BLUETOOTH
            (supported and CallAudioState.ROUTE_WIRED_HEADSET) != 0 -> CallAudioState.ROUTE_WIRED_HEADSET
            else -> CallAudioState.ROUTE_EARPIECE
          }
        }
        @Suppress("DEPRECATION")
        setAudioRoute(route)
      }.onFailure { err ->
        Log.w(TAG, "setAudioRoute($speakerOn) failed: ${err.message}")
      }
    }
  }

  fun forceDisconnect(causeCode: Int = DisconnectCause.LOCAL) {
    if (isTerminal) {
      cleanupAudioResources()
      KaibaConnectionService.unregisterActiveConnection(this, appContext)
      return
    }
    isTerminal = true
    suppressEngineCallbacks = true
    pendingSpeakerRoute = null
    runCatching {
      setDisconnected(DisconnectCause(causeCode))
    }
    runCatching {
      destroy()
    }
    cleanupAudioResources()
    KaibaConnectionService.unregisterActiveConnection(this, appContext)
  }

  fun disconnectFromEngine(causeCode: Int = DisconnectCause.LOCAL) {
    forceDisconnect(causeCode)
  }

  override fun onShowIncomingCallUi() {
    if (isTerminal) return
    runCatching {
      KaibaCellEngine.getInstance(appContext).onTelecomShowIncomingCallUi(callId)
    }
  }

  override fun onAnswer() {
    if (isTerminal) return
    runCatching { setActive() }
    if (isVideoCall) {
      updateAudioRoute(true)
    }
    if (!suppressEngineCallbacks) {
      runCatching {
        KaibaCellEngine.getInstance(appContext).onTelecomAnswerCall(callId)
      }
    }
  }

  override fun onReject() {
    if (isTerminal) return
    isTerminal = true
    pendingSpeakerRoute = null
    runCatching {
      setDisconnected(DisconnectCause(DisconnectCause.REJECTED))
    }
    runCatching { destroy() }
    cleanupAudioResources()
    KaibaConnectionService.unregisterActiveConnection(this, appContext)
    if (!suppressEngineCallbacks) {
      runCatching {
        KaibaCellEngine.getInstance(appContext).onTelecomRejectCall(callId)
      }
    }
  }

  override fun onDisconnect() {
    if (isTerminal) return
    isTerminal = true
    pendingSpeakerRoute = null
    runCatching {
      setDisconnected(DisconnectCause(DisconnectCause.LOCAL))
    }
    runCatching { destroy() }
    cleanupAudioResources()
    KaibaConnectionService.unregisterActiveConnection(this, appContext)
    if (!suppressEngineCallbacks) {
      runCatching {
        KaibaCellEngine.getInstance(appContext).onTelecomDisconnectCall(callId)
      }
    }
  }

  override fun onAbort() {
    if (isTerminal) return
    isTerminal = true
    pendingSpeakerRoute = null
    runCatching {
      setDisconnected(DisconnectCause(DisconnectCause.CANCELED))
    }
    runCatching { destroy() }
    cleanupAudioResources()
    KaibaConnectionService.unregisterActiveConnection(this, appContext)
    if (!suppressEngineCallbacks) {
      runCatching {
        KaibaCellEngine.getInstance(appContext).onTelecomAbortCall(callId)
      }
    }
  }

  override fun onStateChanged(state: Int) {
    super.onStateChanged(state)
    if (state == STATE_DISCONNECTED) {
      isTerminal = true
      pendingSpeakerRoute = null
      cleanupAudioResources()
      KaibaConnectionService.unregisterActiveConnection(this, appContext)
      resetSystemAudioToNormal()
    }
  }

  override fun onAvailableCallEndpointsChanged(availableEndpoints: List<CallEndpoint>) {
    super.onAvailableCallEndpointsChanged(availableEndpoints)
    if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.UPSIDE_DOWN_CAKE) {
      this.availableEndpoints = availableEndpoints
      val desired = pendingSpeakerRoute
      if (desired != null && !isTerminal) {
        updateAudioRoute(desired)
      }
    }
  }

  override fun onCallEndpointChanged(callEndpoint: CallEndpoint) {
    super.onCallEndpointChanged(callEndpoint)
    if (isTerminal || Build.VERSION.SDK_INT < Build.VERSION_CODES.UPSIDE_DOWN_CAKE) return
    val isSpeakerEndpoint = callEndpoint.endpointType == CallEndpoint.TYPE_SPEAKER
    val desired = pendingSpeakerRoute
    if (desired != null) {
      if (desired == isSpeakerEndpoint) {
        pendingSpeakerRoute = null
      } else if (callEndpoint.endpointType != CallEndpoint.TYPE_BLUETOOTH &&
        callEndpoint.endpointType != CallEndpoint.TYPE_WIRED_HEADSET
      ) {
        pendingSpeakerRoute = null
        updateAudioRoute(desired)
        return
      } else {
        pendingSpeakerRoute = null
      }
    }
    runCatching {
      KaibaCellEngine.getInstance(appContext).onTelecomAudioStateChanged(callId, isSpeakerEndpoint)
    }
  }

  @Suppress("DEPRECATION", "OVERRIDE_DEPRECATION")
  override fun onCallAudioStateChanged(state: CallAudioState?) {
    super.onCallAudioStateChanged(state)
    if (isTerminal || state == null) return
    if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.UPSIDE_DOWN_CAKE && availableEndpoints.isNotEmpty()) {
      return
    }
    val isSpeakerRoute = state.route == CallAudioState.ROUTE_SPEAKER
    val desired = pendingSpeakerRoute
    if (desired != null) {
      if (desired == isSpeakerRoute) {
        pendingSpeakerRoute = null
      } else if (state.route != CallAudioState.ROUTE_BLUETOOTH &&
        state.route != CallAudioState.ROUTE_WIRED_HEADSET
      ) {
        pendingSpeakerRoute = null
        updateAudioRoute(desired)
        return
      } else {
        pendingSpeakerRoute = null
      }
    }
    runCatching {
      KaibaCellEngine.getInstance(appContext).onTelecomAudioStateChanged(callId, isSpeakerRoute)
    }
  }

  private fun cleanupAudioResources() {
    if (audioCleanedUp) return
    audioCleanedUp = true
    val hasAnotherActiveCall = runCatching {
      val engine = KaibaCellEngine.getInstance(appContext)
      engine.onTelecomConnectionDestroyed(callId, this)
      engine.hasActiveTelecomConnection()
    }.getOrDefault(false)

    if (!hasAnotherActiveCall) {
      resetSystemAudioToNormal()
    }
  }

  private fun resetSystemAudioToNormal() {
    val engine = runCatching { KaibaCellEngine.getInstance(appContext) }.getOrNull() ?: return
    val hasAnotherActiveCall = runCatching { engine.hasActiveTelecomConnection() }.getOrDefault(false)
    if (hasAnotherActiveCall) return

    runCatching {
      engine.webRtcEngine.enforceSpeakerMode(force = true)
    }
  }

  companion object {
    private const val TAG = "KaibaConnection"
  }
}
