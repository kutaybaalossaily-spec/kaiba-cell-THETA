package com.example.webrtc

import android.Manifest
import android.content.Context
import android.content.pm.PackageManager
import android.graphics.Bitmap
import android.graphics.BitmapFactory
import android.media.AudioAttributes
import android.media.AudioDeviceInfo
import android.media.AudioFocusRequest
import android.media.AudioFormat
import android.media.AudioManager
import android.media.MediaRecorder
import android.net.Uri
import android.os.Build
import android.util.Base64
import android.util.Log
import androidx.core.content.ContextCompat
import kotlin.math.PI
import kotlin.math.cos
import kotlin.math.sin
import com.example.data.DecentralizedRepository
import com.example.model.CallRosterMember
import com.example.model.IceServerSettings
import com.example.model.NetworkPathType
import com.example.model.NetworkQualityLevel
import com.example.model.PresenceStatus
import com.example.model.VideoQuality
import com.example.model.VideoQualityMode
import com.example.signaling.encodeCallRosterArray
import com.example.signaling.parseCallRosterArray
import com.example.signaling.safeBoolean
import com.example.signaling.safeInt
import com.example.signaling.safeLong
import com.example.signaling.safeString
import kotlinx.coroutines.CoroutineExceptionHandler
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.cancel
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.SharedFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asSharedFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.update
import kotlinx.coroutines.launch
import kotlinx.coroutines.suspendCancellableCoroutine
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import kotlin.coroutines.resume
import kotlin.math.roundToInt
import org.json.JSONObject
import org.webrtc.AudioSource
import org.webrtc.AudioTrack
import org.webrtc.Camera2Enumerator
import org.webrtc.CameraVideoCapturer
import org.webrtc.DataChannel
import org.webrtc.DefaultVideoDecoderFactory
import org.webrtc.DefaultVideoEncoderFactory
import org.webrtc.EglBase
import org.webrtc.IceCandidate
import org.webrtc.MediaConstraints
import org.webrtc.MediaStream
import org.webrtc.MediaStreamTrack
import org.webrtc.PeerConnection
import org.webrtc.PeerConnectionFactory
import org.webrtc.RtpParameters
import org.webrtc.RtpReceiver
import org.webrtc.RtpSender
import org.webrtc.RtpTransceiver
import org.webrtc.SdpObserver
import org.webrtc.SessionDescription
import org.webrtc.SurfaceTextureHelper
import org.webrtc.SurfaceViewRenderer
import org.webrtc.VideoSource
import org.webrtc.VideoTrack
import org.webrtc.audio.JavaAudioDeviceModule
import java.io.ByteArrayInputStream
import java.io.ByteArrayOutputStream
import java.io.File
import java.io.InputStream
import java.net.DatagramPacket
import java.util.concurrent.atomic.AtomicInteger
import java.net.DatagramSocket
import java.net.InetAddress
import java.net.InetSocketAddress
import java.net.Socket
import java.nio.ByteBuffer
import java.security.SecureRandom
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CopyOnWriteArraySet

data class RemotePeerMediaState(
  val peerKey: String,
  val hasVideo: Boolean = false,
  val hasAudio: Boolean = false,
  val isDataChannelOpen: Boolean = false,
)

enum class FileTransferOutcome {
  SENT,
  CHANNEL_NOT_OPEN,
  FAILED_INTERNAL_OR_SIZE,
}

internal object DataChannelHeartbeatPolicy {
  const val HEARTBEAT_INTERVAL_MS = 10_000L
  const val HEARTBEAT_TIMEOUT_MS = 22_000L

  fun isTimedOut(
    nowMs: Long,
    lastActivityAtMs: Long,
    timeoutMs: Long = HEARTBEAT_TIMEOUT_MS,
  ): Boolean = lastActivityAtMs > 0L && (nowMs - lastActivityAtMs) > timeoutMs
}

internal object FileTransferProgressThrottle {
  const val MIN_EMIT_INTERVAL_MS = 100L
  const val MIN_PROGRESS_DELTA = 0.02f

  fun shouldEmit(
    progress: Float,
    lastEmittedProgress: Float,
    nowMs: Long,
    lastEmittedAtMs: Long,
  ): Boolean {
    if (progress >= 1f && lastEmittedProgress < 1f) return true
    if (lastEmittedAtMs <= 0L) return true
    val timeElapsed = nowMs - lastEmittedAtMs
    val delta = kotlin.math.abs(progress - lastEmittedProgress)
    return timeElapsed >= MIN_EMIT_INTERVAL_MS && delta >= MIN_PROGRESS_DELTA
  }
}

sealed interface WebRtcEvent {
  data class LocalDescriptionReady(
    val peerKey: String,
    val description: SessionDescription,
    val candidates: List<IceCandidate>,
    val isRenegotiation: Boolean,
  ) : WebRtcEvent

  data class LocalIceCandidate(val peerKey: String, val candidate: IceCandidate) : WebRtcEvent
  data class IceGatheringChanged(val peerKey: String, val isGathering: Boolean) : WebRtcEvent
  data class IceConnectionStateChanged(val peerKey: String, val state: PeerConnection.IceConnectionState) : WebRtcEvent
  data class DataChannelStateChanged(val peerKey: String, val isOpen: Boolean) : WebRtcEvent
  data class PeerHeartbeatTimedOut(val peerKey: String) : WebRtcEvent
  data class ChatMessageReceived(
    val id: String,
    val conversationId: String,
    val senderId: String,
    val senderName: String,
    val subscriberId: String,
    val text: String,
    val timestampMillis: Long,
    val replyToId: String?,
    val replyToSender: String?,
    val replyToPreview: String?,
  ) : WebRtcEvent

  data class FileMetadataReceived(
    val messageId: String,
    val conversationId: String,
    val senderId: String,
    val senderName: String,
    val fileId: String,
    val fileName: String,
    val mimeType: String,
    val sizeBytes: Long,
    val isVoiceNote: Boolean,
    val durationSeconds: Long,
    val timestampMillis: Long,
    val isViewOnce: Boolean = false,
  ) : WebRtcEvent

  data class FileDownloadRequested(
    val fileId: String,
    val requesterPeerKey: String,
  ) : WebRtcEvent

  data class FileAttachmentReceived(
    val messageId: String,
    val conversationId: String,
    val senderId: String,
    val senderName: String,
    val fileId: String,
    val fileName: String,
    val mimeType: String,
    val bytes: ByteArray,
    val isVoiceNote: Boolean,
    val durationSeconds: Long,
    val timestampMillis: Long,
    val isViewOnce: Boolean = false,
  ) : WebRtcEvent

  data class MessageAckReceived(val conversationId: String, val messageId: String, val isRead: Boolean) : WebRtcEvent
  data class ReactionReceived(
    val conversationId: String,
    val messageId: String,
    val emoji: String,
    val reactorId: String,
    val action: String = "",
    val eventId: String = "",
  ) : WebRtcEvent
  data class TypingStatusReceived(
    val peerKey: String,
    val conversationId: String,
    val senderId: String,
    val isTyping: Boolean,
  ) : WebRtcEvent
  data class PinMessageReceived(
    val conversationId: String,
    val messageId: String,
    val isPinned: Boolean,
    val senderId: String,
  ) : WebRtcEvent
  data class MessageEdited(
    val conversationId: String,
    val messageId: String,
    val newText: String,
    val senderId: String,
  ) : WebRtcEvent
  data class MessageDeleted(
    val conversationId: String,
    val messageId: String,
    val senderId: String,
  ) : WebRtcEvent
  data class DisappearingTimerChanged(
    val conversationId: String,
    val durationMillis: Long,
    val senderId: String,
  ) : WebRtcEvent
  data class ViewOnceOpenedReceived(
    val conversationId: String,
    val messageId: String,
    val fileId: String,
    val senderId: String,
  ) : WebRtcEvent
  data class RemotePeerInfo(
    val peerKey: String,
    val peerName: String,
    val peerId: String = "",
    val presence: PresenceStatus = PresenceStatus.ONLINE,
    val avatarBase64: String? = null,
  ) : WebRtcEvent
  data class RemoteCallState(val peerKey: String, val audioActive: Boolean, val videoActive: Boolean) : WebRtcEvent
  data class CallInviteReceived(
    val peerKey: String,
    val callId: String,
    val conversationId: String,
    val callerId: String,
    val callerName: String,
    val groupTitle: String,
    val isVideoCall: Boolean,
    val targetPeerId: String = "",
    val participants: List<CallRosterMember> = emptyList(),
  ) : WebRtcEvent
  data class CallRosterReceived(
    val peerKey: String,
    val callId: String,
    val conversationId: String,
    val fromPeerId: String,
    val peerName: String,
    val groupTitle: String,
    val isVideoCall: Boolean,
    val targetPeerId: String = "",
    val participants: List<CallRosterMember> = emptyList(),
  ) : WebRtcEvent
  data class CallAcceptReceived(
    val peerKey: String,
    val callId: String,
    val conversationId: String,
    val isVideoCall: Boolean,
  ) : WebRtcEvent
  data class CallDeclineReceived(
    val peerKey: String,
    val callId: String,
    val conversationId: String,
    val reason: String,
  ) : WebRtcEvent
  data class CallCancelReceived(
    val peerKey: String,
    val callId: String,
    val conversationId: String,
    val reason: String,
  ) : WebRtcEvent
  data class RemotePeerLeftGroupCall(val peerKey: String) : WebRtcEvent
  data class NetworkPathDetected(val peerKey: String, val pathType: NetworkPathType) : WebRtcEvent
  data class NetworkQualityUpdated(
    val peerKey: String,
    val level: NetworkQualityLevel,
    val rttMs: Int,
    val packetLossPercent: Double,
    val width: Int,
    val height: Int,
    val fps: Int,
    val audioPrioritized: Boolean,
    val autoDowngraded: Boolean,
  ) : WebRtcEvent
  data class RemoteNetworkQualityReceived(
    val peerKey: String,
    val level: NetworkQualityLevel,
    val rttMs: Int,
    val packetLossPercent: Double,
  ) : WebRtcEvent
  data class MediaWarning(val arabicMessage: String) : WebRtcEvent
  data class Error(val arabicMessage: String) : WebRtcEvent
}

internal class ChunkAssemblyBuffer(
  val messageId: String,
  val conversationId: String,
  val senderId: String,
  val senderName: String,
  val fileId: String,
  val fileName: String,
  val mimeType: String,
  val isVoiceNote: Boolean,
  val durationSeconds: Long,
  val timestampMillis: Long,
  val totalChunks: Int,
  val isViewOnce: Boolean = false,
  private val maxTotalBytes: Long = 20L * 1024L * 1024L,
) {
  private val chunks = HashMap<Int, ByteArray>()
  private var accumulatedBytes: Long = 0L
  @Volatile
  var lastUpdatedMillis: Long = System.currentTimeMillis()
    private set

  @Synchronized
  fun currentBufferedBytes(): Long = accumulatedBytes

  @Synchronized
  fun clear() {
    chunks.clear()
    accumulatedBytes = 0L
  }

  @Synchronized
  fun putChunk(index: Int, data: ByteArray): ByteArray? {
    if (index !in 0 until totalChunks) return null
    val previousSize = chunks[index]?.size?.toLong() ?: 0L
    val nextTotal = accumulatedBytes - previousSize + data.size.toLong()
    if (nextTotal > maxTotalBytes) {
      chunks.clear()
      accumulatedBytes = 0L
      throw IllegalStateException("File size exceeds limit")
    }
    chunks[index] = data
    accumulatedBytes = nextTotal
    lastUpdatedMillis = System.currentTimeMillis()
    if (chunks.size < totalChunks) return null
    val out = ByteArrayOutputStream(accumulatedBytes.toInt().coerceAtLeast(0))
    for (i in 0 until totalChunks) {
      val part = chunks[i] ?: return null
      out.write(part)
    }
    chunks.clear()
    accumulatedBytes = 0L
    return out.toByteArray()
  }
}

internal object InboundPayloadSanitizer {
  const val MAX_FILE_BYTES: Long = 20L * 1024L * 1024L

  fun sanitizeFileName(raw: String, fallback: String = "ملف"): String {
    val cleaned = raw
      .replace('\\', '/')
      .substringAfterLast('/')
      .replace("..", "_")
      .replace(Regex("[\\u0000-\\u001F\\u007F]"), "")
      .trim()
      .take(120)
    return cleaned.ifBlank { fallback }
  }
}

internal object AdaptiveCallQualityPolicy {
  const val DEFAULT_CAPTURE_WIDTH = 426
  const val DEFAULT_CAPTURE_HEIGHT = 240
  const val DEFAULT_CAPTURE_FPS = 18
  const val WEAK_NETWORK_FPS = 15

  data class TargetCaptureProfile(
    val width: Int,
    val height: Int,
    val fps: Int,
    val minBitrateBps: Int,
    val maxBitrateBps: Int,
    val scaleResolutionDownBy: Double,
    val level: NetworkQualityLevel,
    val audioPrioritized: Boolean,
    val autoDowngraded: Boolean,
  )

  fun evaluateNetworkLevel(
    rttMs: Int,
    packetLossPercent: Double,
    bandwidthLimited: Boolean,
    hasSample: Boolean = true,
  ): NetworkQualityLevel {
    if (!hasSample && !bandwidthLimited && rttMs <= 0 && packetLossPercent <= 0.0) {
      return NetworkQualityLevel.UNKNOWN
    }
    return when {
      rttMs >= 350 || packetLossPercent >= 5.0 || bandwidthLimited -> NetworkQualityLevel.POOR
      rttMs >= 160 || packetLossPercent >= 1.5 -> NetworkQualityLevel.FAIR
      else -> NetworkQualityLevel.EXCELLENT
    }
  }

  fun computeIntervalPacketLossPercent(deltaLost: Long, deltaReceived: Long): Double {
    val safeLost = deltaLost.coerceAtLeast(0L)
    val total = safeLost + deltaReceived.coerceAtLeast(0L)
    if (total <= 0L) return 0.0
    return (safeLost.toDouble() * 100.0) / total.toDouble()
  }

  fun selectProfile(
    manualQuality: VideoQuality,
    level: NetworkQualityLevel,
  ): TargetCaptureProfile {
    return when (manualQuality) {
      VideoQuality.AUTO -> when (level) {
        NetworkQualityLevel.POOR -> TargetCaptureProfile(
          width = 426,
          height = 240,
          fps = WEAK_NETWORK_FPS,
          minBitrateBps = 70_000,
          maxBitrateBps = 160_000,
          scaleResolutionDownBy = 1.0,
          level = NetworkQualityLevel.POOR,
          audioPrioritized = true,
          autoDowngraded = true,
        )
        NetworkQualityLevel.FAIR -> TargetCaptureProfile(
          width = 426,
          height = 240,
          fps = 16,
          minBitrateBps = 85_000,
          maxBitrateBps = 210_000,
          scaleResolutionDownBy = 1.0,
          level = NetworkQualityLevel.FAIR,
          audioPrioritized = false,
          autoDowngraded = true,
        )
        NetworkQualityLevel.EXCELLENT,
        NetworkQualityLevel.UNKNOWN,
        -> TargetCaptureProfile(
          width = DEFAULT_CAPTURE_WIDTH,
          height = DEFAULT_CAPTURE_HEIGHT,
          fps = DEFAULT_CAPTURE_FPS,
          minBitrateBps = 95_000,
          maxBitrateBps = manualQuality.maxBitrate,
          scaleResolutionDownBy = 1.0,
          level = level,
          audioPrioritized = false,
          autoDowngraded = false,
        )
      }
      VideoQuality.HIGH_360P -> when (level) {
        NetworkQualityLevel.POOR -> TargetCaptureProfile(
          width = 426,
          height = 240,
          fps = WEAK_NETWORK_FPS,
          minBitrateBps = 80_000,
          maxBitrateBps = 200_000,
          scaleResolutionDownBy = 1.0,
          level = NetworkQualityLevel.POOR,
          audioPrioritized = true,
          autoDowngraded = true,
        )
        NetworkQualityLevel.FAIR -> TargetCaptureProfile(
          width = 640,
          height = 360,
          fps = 20,
          minBitrateBps = 130_000,
          maxBitrateBps = 380_000,
          scaleResolutionDownBy = 1.0,
          level = NetworkQualityLevel.FAIR,
          audioPrioritized = false,
          autoDowngraded = true,
        )
        NetworkQualityLevel.EXCELLENT,
        NetworkQualityLevel.UNKNOWN,
        -> TargetCaptureProfile(
          width = 640,
          height = 360,
          fps = 22,
          minBitrateBps = 150_000,
          maxBitrateBps = manualQuality.maxBitrate,
          scaleResolutionDownBy = 1.0,
          level = level,
          audioPrioritized = false,
          autoDowngraded = false,
        )
      }
      VideoQuality.HIGH_480P -> when (level) {
        NetworkQualityLevel.POOR -> TargetCaptureProfile(
          width = 426,
          height = 240,
          fps = WEAK_NETWORK_FPS,
          minBitrateBps = 85_000,
          maxBitrateBps = 200_000,
          scaleResolutionDownBy = 1.0,
          level = NetworkQualityLevel.POOR,
          audioPrioritized = true,
          autoDowngraded = true,
        )
        NetworkQualityLevel.FAIR -> TargetCaptureProfile(
          width = 640,
          height = 360,
          fps = 20,
          minBitrateBps = 150_000,
          maxBitrateBps = 450_000,
          scaleResolutionDownBy = 1.0,
          level = NetworkQualityLevel.FAIR,
          audioPrioritized = false,
          autoDowngraded = true,
        )
        NetworkQualityLevel.EXCELLENT,
        NetworkQualityLevel.UNKNOWN,
        -> TargetCaptureProfile(
          width = 640,
          height = 480,
          fps = 24,
          minBitrateBps = 220_000,
          maxBitrateBps = manualQuality.maxBitrate,
          scaleResolutionDownBy = 1.0,
          level = level,
          audioPrioritized = false,
          autoDowngraded = false,
        )
      }
    }
  }
}

internal object OpusSdpOptimizer {
  fun tuneSdpForVoicePriority(sdp: String, maxAverageBitrateBps: Int = 40_000): String {
    if (sdp.isBlank()) return sdp
    val hadTrailingNewline = sdp.endsWith("\n")
    val lines = sdp.replace("\r\n", "\n").split("\n").toMutableList()
    if (hadTrailingNewline && lines.lastOrNull()?.isEmpty() == true) {
      lines.removeAt(lines.lastIndex)
    }
    val audioStart = lines.indexOfFirst { it.startsWith("m=audio ") }
    if (audioStart < 0) return sdp
    val audioEnd = ((audioStart + 1) until lines.size).firstOrNull { lines[it].startsWith("m=") } ?: lines.size

    val opusPts = mutableListOf<String>()
    val rtpmapRegex = Regex("^a=rtpmap:(\\d+)\\s+opus/", RegexOption.IGNORE_CASE)
    for (idx in audioStart until audioEnd) {
      val match = rtpmapRegex.find(lines[idx]) ?: continue
      val pt = match.groupValues[1]
      if (pt.isNotBlank() && pt !in opusPts) opusPts += pt
    }
    if (opusPts.isEmpty()) return sdp

    val mLineParts = lines[audioStart].split(Regex("\\s+")).filter { it.isNotBlank() }
    if (mLineParts.size > 3) {
      val header = mLineParts.take(3)
      val payloadTypes = mLineParts.drop(3)
      val reordered = opusPts.filter { it in payloadTypes } + payloadTypes.filterNot { it in opusPts }
      lines[audioStart] = (header + reordered).joinToString(" ")
    }

    val desiredParams = linkedMapOf(
      "minptime" to "10",
      "useinbandfec" to "1",
      "usedtx" to "0",
      "stereo" to "0",
      "sprop-stereo" to "0",
      "maxaveragebitrate" to maxAverageBitrateBps.coerceIn(16_000, 64_000).toString(),
      "cbr" to "0",
    )

    for (pt in opusPts) {
      val fmtpPrefix = "a=fmtp:$pt "
      val fmtpIdx = (audioStart until audioEnd).firstOrNull { lines[it].startsWith(fmtpPrefix) }
      if (fmtpIdx != null) {
        val rawParams = lines[fmtpIdx].removePrefix(fmtpPrefix).trim()
        val parsed = linkedMapOf<String, String>()
        if (rawParams.isNotEmpty()) {
          rawParams.split(";").forEach { token ->
            val clean = token.trim()
            if (clean.isNotEmpty()) {
              val eq = clean.indexOf('=')
              if (eq > 0) {
                parsed[clean.substring(0, eq).trim().lowercase()] = clean.substring(eq + 1).trim()
              } else {
                parsed[clean] = ""
              }
            }
          }
        }
        desiredParams.forEach { (k, v) -> parsed[k] = v }
        val formatted = parsed.entries.joinToString(";") { (k, v) ->
          if (v.isEmpty()) k else "$k=$v"
        }
        lines[fmtpIdx] = "$fmtpPrefix$formatted"
      } else {
        val rtpIdx = (audioStart until audioEnd).firstOrNull {
          lines[it].startsWith("a=rtpmap:$pt ", ignoreCase = true)
        }
        if (rtpIdx != null) {
          val formatted = desiredParams.entries.joinToString(";") { (k, v) -> "$k=$v" }
          lines.add(rtpIdx + 1, "$fmtpPrefix$formatted")
        }
      }
    }

    val joined = lines.joinToString("\r\n")
    return if (hadTrailingNewline) "$joined\r\n" else joined
  }
}

internal suspend fun awaitDataChannelBufferBelowThreshold(
  isChannelOpen: () -> Boolean,
  bufferedAmountProvider: () -> Long,
  thresholdBytes: Long = 1L * 1024L * 1024L,
  pollDelayMs: Long = 25L,
): Boolean {
  while (currentCoroutineContext().isActive) {
    if (!isChannelOpen()) return false
    val buffered = bufferedAmountProvider()
    if (buffered <= thresholdBytes) return true
    delay(pollDelayMs)
  }
  return false
}

private class PeerSessionSlot(val peerKey: String) {
  var peerConnection: PeerConnection? = null
  var dataChannel: DataChannel? = null
  var audioSender: RtpSender? = null
  var videoSender: RtpSender? = null
  var remoteAudioTrack: AudioTrack? = null
  var remoteVideoTrack: VideoTrack? = null
  var remoteRenderer: SurfaceViewRenderer? = null
  var boundVideoTrack: VideoTrack? = null
  var boundRenderer: SurfaceViewRenderer? = null
  var hasRemoteVideo: Boolean = false
  var remoteDeclaredVideoActive: Boolean? = null
  var hasRemoteAudio: Boolean = false
  var hasRemoteDescription: Boolean = false
  var isLocalOfferer: Boolean = false
  var pendingRenegotiation: Boolean = false
  var renegotiatedOnIceConnect: Boolean = false
  var detectedPathType: NetworkPathType = NetworkPathType.UNKNOWN
  var lastInboundPacketsLost: Long = 0L
  var lastInboundPacketsReceived: Long = 0L
  var lastReportedLocalLevel: NetworkQualityLevel = NetworkQualityLevel.UNKNOWN
  var lastReportedQualitySentAtMs: Long = 0L
  var lastNetworkUiEmitMs: Long = 0L
  var iceRestartJob: Job? = null
  var lastIceRestartAtMs: Long = 0L
  @Volatile var lastHeartbeatSentAtMs: Long = 0L
  @Volatile var lastPeerActivityAtMs: Long = 0L
  @Volatile var heartbeatTimedOut: Boolean = false
  val gatheredCandidates: MutableList<IceCandidate> = java.util.Collections.synchronizedList(mutableListOf())
  val pendingRemoteCandidates: MutableList<IceCandidate> = java.util.Collections.synchronizedList(mutableListOf())
}

internal data class TurnServerCandidate(
  val url: String,
  val host: String,
  val port: Int,
  val username: String,
  val password: String,
) {
  fun toIceServer(): PeerConnection.IceServer {
    val builder = PeerConnection.IceServer.builder(url)
    if (username.isNotBlank()) builder.setUsername(username)
    if (password.isNotBlank()) builder.setPassword(password)
    return builder.createIceServer()
  }
}

internal data class TurnProbeResult(
  val candidate: TurnServerCandidate,
  val latencyMs: Long,
)

internal object SmartTurnSelector {
  private val secureRandom = SecureRandom()

  val DEFAULT_FALLBACK_TURN = TurnServerCandidate(
    url = "turn:turn.jami.net:3478",
    host = "turn.jami.net",
    port = 3478,
    username = "ring",
    password = "ring",
  )

  val FREE_TURN_SERVERS: List<TurnServerCandidate> = listOf(
    TurnServerCandidate(
      url = "turn:openrelay.metered.ca:80",
      host = "openrelay.metered.ca",
      port = 80,
      username = "openrelayproject",
      password = "openrelayproject",
    ),
    TurnServerCandidate(
      url = "turn:openrelay.metered.ca:443",
      host = "openrelay.metered.ca",
      port = 443,
      username = "openrelayproject",
      password = "openrelayproject",
    ),
    TurnServerCandidate(
      url = "turn:relay1.expressturn.com:3478",
      host = "relay1.expressturn.com",
      port = 3478,
      username = "expressturn",
      password = "expressturn",
    ),
    DEFAULT_FALLBACK_TURN,
  )

  fun buildStunBindingRequest(): ByteArray {
    val packet = ByteArray(20)
    // RFC 5389 STUN Binding Request (0x0001), length 0x0000
    packet[0] = 0x00
    packet[1] = 0x01
    packet[2] = 0x00
    packet[3] = 0x00
    // Magic Cookie: 0x2112A442
    packet[4] = 0x21
    packet[5] = 0x12
    packet[6] = 0xA4.toByte()
    packet[7] = 0x42
    val tx = ByteArray(12)
    secureRandom.nextBytes(tx)
    System.arraycopy(tx, 0, packet, 8, 12)
    return packet
  }

  suspend fun probeCandidateLatencyMs(
    candidate: TurnServerCandidate,
    timeoutMs: Int = 1100,
  ): Long? = withContext(Dispatchers.IO) {
    val address = runCatching { InetAddress.getByName(candidate.host) }.getOrNull()
      ?: return@withContext null

    // Primary: UDP STUN Binding Request via DatagramPacket
    val udpLatency = runCatching {
      DatagramSocket().use { socket ->
        socket.soTimeout = timeoutMs
        val reqBytes = buildStunBindingRequest()
        val startNs = System.nanoTime()
        socket.send(DatagramPacket(reqBytes, reqBytes.size, address, candidate.port))
        val respBuf = ByteArray(512)
        val respPacket = DatagramPacket(respBuf, respBuf.size)
        socket.receive(respPacket)
        if (respPacket.length >= 20) {
          ((System.nanoTime() - startNs) / 1_000_000L).coerceAtLeast(1L)
        } else {
          null
        }
      }
    }.getOrNull()

    if (udpLatency != null) return@withContext udpLatency

    // Fallback: TCP connect RTT (for port 443 / TCP-only relays or UDP-restricted networks)
    runCatching {
      Socket().use { tcpSocket ->
        val startNs = System.nanoTime()
        tcpSocket.connect(InetSocketAddress(address, candidate.port), timeoutMs)
        ((System.nanoTime() - startNs) / 1_000_000L).coerceAtLeast(1L)
      }
    }.getOrNull()
  }

  suspend fun rankTurnServers(
    candidates: List<TurnServerCandidate> = FREE_TURN_SERVERS,
    timeoutMs: Int = 1100,
    probeFn: suspend (TurnServerCandidate) -> Long? = { probeCandidateLatencyMs(it, timeoutMs) },
  ): List<TurnProbeResult> = coroutineScope {
    candidates.map { candidate ->
      async(Dispatchers.IO) {
        val latency = withTimeoutOrNull(timeoutMs.toLong() + 400L) {
          probeFn(candidate)
        }
        latency?.let { TurnProbeResult(candidate = candidate, latencyMs = it) }
      }
    }.awaitAll()
      .filterNotNull()
      .sortedBy { it.latencyMs }
  }
}

/**
 * Multi-peer WebRTC engine supporting both 1:1 sessions (default [DEFAULT_PEER_KEY])
 * and multi-participant Swarm group sessions (`RTCPeerConnection` + `RTCDataChannel` per peer),
 * sharing local audio/video tracks cleanly across all connected peers.
 */
class WebRtcEngine(context: Context) {
  companion object {
    const val DEFAULT_PEER_KEY = "primary"
    private const val TAG_TURN_TEST = "TurnTest"
    private const val TURN_CACHE_TTL_MS = 90_000L
    private const val MAX_FILE_CHUNKS = 4096
    private const val MAX_INCOMING_FILE_BUFFERS = 32
    private const val MAX_TRACKED_FILE_IDS = 512
    private const val MAX_DATA_CHANNEL_MESSAGE_BYTES = 4 * 1024 * 1024
    private const val MAX_TOTAL_INCOMING_BUFFER_BYTES = 24L * 1024L * 1024L
    private const val STALE_FILE_BUFFER_TTL_MS = 90_000L
    private const val STATS_POLL_INTERVAL_MS = 2_500L
    private const val UI_UPDATE_THROTTLE_MS = 300L
    private const val ICE_RESTART_COOLDOWN_MS = 5_000L
    private const val ICE_DISCONNECT_RESTART_DELAY_MS = 2_200L
    internal const val FILE_CHUNK_SIZE_BYTES = 16 * 1024
    internal const val MAX_BUFFERED_AMOUNT_BYTES = 1L * 1024L * 1024L
    internal const val BUFFER_POLL_DELAY_MS = 25L
    internal const val FILE_SEND_TIMEOUT_MS = 60_000L
    internal const val DC_HEARTBEAT_INTERVAL_MS = DataChannelHeartbeatPolicy.HEARTBEAT_INTERVAL_MS
    internal const val DC_HEARTBEAT_TIMEOUT_MS = DataChannelHeartbeatPolicy.HEARTBEAT_TIMEOUT_MS

    internal val FAST_PUBLIC_STUN_SERVERS: List<String> = listOf(
      "stun:stun.l.google.com:19302",
      "stun:stun1.l.google.com:19302",
      "stun:stun2.l.google.com:19302",
      "stun:stun3.l.google.com:19302",
      "stun:stun.cloudflare.com:3478",
      "stun:stun.stunprotocol.org:3478",
    )

    internal val FREE_TURN_SERVERS: List<TurnServerCandidate> = SmartTurnSelector.FREE_TURN_SERVERS

    private val factoryInitLock = Any()

    @Volatile
    private var isPeerConnectionFactoryInitialized: Boolean = false
  }

  private val appContext = context.applicationContext
  private val decentralizedRepo by lazy { DecentralizedRepository(appContext) }
  @Volatile private var cachedAvatarUri: String? = null
  @Volatile private var cachedAvatarBase64: String? = null
  private val exceptionHandler = CoroutineExceptionHandler { _, throwable ->
    Log.e("WebRtcEngine", "Uncaught WebRTC coroutine error: ${throwable.message}", throwable)
  }
  private val scope = CoroutineScope(SupervisorJob() + Dispatchers.Main.immediate + exceptionHandler)
  private val processingScope = CoroutineScope(SupervisorJob() + Dispatchers.Default + exceptionHandler)
  @OptIn(ExperimentalCoroutinesApi::class)
  private val inboundMessageDispatcher = Dispatchers.Default.limitedParallelism(1)

  @Volatile
  private var _eglBase: EglBase? = null
  private val eglLock = Any()
  val eglBase: EglBase?
    get() {
      _eglBase?.let { return it }
      return synchronized(eglLock) {
        _eglBase ?: runCatching { EglBase.create() }.getOrNull().also { _eglBase = it }
      }
    }

  val eglContext: EglBase.Context? get() = eglBase?.eglBaseContext

  private val sessionLock = Any()
  private val mediaLock = Any()

  private val peerSessions = ConcurrentHashMap<String, PeerSessionSlot>()
  private val remoteRenderersByPeer = ConcurrentHashMap<String, SurfaceViewRenderer>()

  private var audioSource: AudioSource? = null
  @Volatile
  private var localAudioTrack: AudioTrack? = null
  private var lastSpeakerOn: Boolean = false

  private var videoCapturer: CameraVideoCapturer? = null
  private var surfaceTextureHelper: SurfaceTextureHelper? = null
  private var videoSource: VideoSource? = null
  private var localVideoTrack: VideoTrack? = null
  private var localRenderer: SurfaceViewRenderer? = null
  private var boundLocalRendererTrack: VideoTrack? = null
  private val localTileRenderers = CopyOnWriteArraySet<SurfaceViewRenderer>()

  @Volatile
  private var isCapturerRunning: Boolean = false
  @Volatile
  private var lastCaptureWidth: Int = AdaptiveCallQualityPolicy.DEFAULT_CAPTURE_WIDTH
  @Volatile
  private var lastCaptureHeight: Int = AdaptiveCallQualityPolicy.DEFAULT_CAPTURE_HEIGHT
  @Volatile
  private var lastCaptureFps: Int = AdaptiveCallQualityPolicy.DEFAULT_CAPTURE_FPS
  @Volatile
  private var currentAdaptiveProfile: AdaptiveCallQualityPolicy.TargetCaptureProfile =
    AdaptiveCallQualityPolicy.selectProfile(VideoQuality.AUTO, NetworkQualityLevel.UNKNOWN)
  private val statsMonitorLock = Any()
  private var statsMonitorJob: Job? = null
  private val heartbeatLock = Any()
  private var dcHeartbeatJob: Job? = null
  private var consecutiveWorseSamples: Int = 0
  private var consecutiveBetterSamples: Int = 0

  @Volatile
  private var localPeerId: String = ""

  @Volatile
  private var currentVideoQualityMode: VideoQualityMode = VideoQualityMode.AUTO

  @Volatile
  private var currentVideoQuality: VideoQuality = VideoQuality.AUTO

  private var isFrontCameraSelected = true
  private var preferredCameraDeviceName: String? = null
  private val incomingFileBuffers = ConcurrentHashMap<String, ChunkAssemblyBuffer>()
  private val approvedDownloadFileIds = ConcurrentHashMap.newKeySet<String>()
  private val deferredMetadataEmitted = ConcurrentHashMap.newKeySet<String>()
  private val deferredFileChunks = ConcurrentHashMap<String, MutableList<JSONObject>>()
  private val deferredBufferCreatedAtMs = ConcurrentHashMap<String, Long>()
  private var savedAudioStatesBeforeVoiceNote: Pair<Boolean, Map<String, Boolean>>? = null
  private val outgoingRingbackLock = Any()
  private var outgoingRingbackJob: Job? = null
  private var outgoingRingbackTrack: android.media.AudioTrack? = null

  private val _events = MutableSharedFlow<WebRtcEvent>(extraBufferCapacity = 128)
  val events: SharedFlow<WebRtcEvent> = _events.asSharedFlow()

  private val _hasRemoteVideo = MutableStateFlow(false)
  val hasRemoteVideo: StateFlow<Boolean> = _hasRemoteVideo.asStateFlow()

  private val _hasRemoteAudio = MutableStateFlow(false)
  val hasRemoteAudio: StateFlow<Boolean> = _hasRemoteAudio.asStateFlow()

  private val _remotePeerMedia = MutableStateFlow<Map<String, RemotePeerMediaState>>(emptyMap())
  val remotePeerMedia: StateFlow<Map<String, RemotePeerMediaState>> = _remotePeerMedia.asStateFlow()

  private val _fileTransferProgress = MutableStateFlow<Map<String, Float>>(emptyMap())
  val fileTransferProgress: StateFlow<Map<String, Float>> = _fileTransferProgress.asStateFlow()

  private val activeOutboundTransfers = AtomicInteger(0)

  fun hasActiveFileTransfers(): Boolean =
    activeOutboundTransfers.get() > 0 ||
      _fileTransferProgress.value.isNotEmpty() ||
      incomingFileBuffers.isNotEmpty()

  @Volatile
  var isCallActive: Boolean = false

  @Volatile
  private var isCallMediaAllowed: Boolean = false
  @Volatile
  private var iceSettings: IceServerSettings = IceServerSettings()
  @Volatile
  private var hasIceSettingsLoadedFromRepo: Boolean = false
  val upnpPortMapper = UpnpPortMapper(appContext)

  private val turnProbeMutex = Mutex()

  @Volatile
  private var cachedFastestTurnCandidate: TurnServerCandidate? = null

  @Volatile
  private var cachedRankedTurnCandidates: List<TurnServerCandidate> = emptyList()

  @Volatile
  private var cachedFastestTurnTimestampMillis: Long = 0L

  private val factoryLock = Any()

  @Volatile
  private var peerConnectionFactory: PeerConnectionFactory? = null

  @Volatile
  private var audioDeviceModule: JavaAudioDeviceModule? = null

  @Volatile
  private var callAudioSessionConsumed: Boolean = false

  private val audioFocusLock = Any()
  private var activeAudioFocusRequest: AudioFocusRequest? = null

  private fun isPeerConnectionAlive(pc: PeerConnection?): Boolean {
    if (pc == null) return false
    return runCatching { pc.signalingState() != PeerConnection.SignalingState.CLOSED }.getOrDefault(false)
  }

  private fun safeGetTransceivers(pc: PeerConnection?): List<RtpTransceiver> {
    if (!isPeerConnectionAlive(pc)) return emptyList()
    return runCatching { pc?.transceivers.orEmpty() }.getOrDefault(emptyList())
  }

  fun isCallMediaActive(): Boolean = isCallMediaAllowed || localAudioTrack != null

  private fun createFreshJavaAudioDeviceModule(): JavaAudioDeviceModule? = runCatching {
    JavaAudioDeviceModule.builder(appContext)
      .setUseHardwareAcousticEchoCanceler(JavaAudioDeviceModule.isBuiltInAcousticEchoCancelerSupported())
      .setUseHardwareNoiseSuppressor(JavaAudioDeviceModule.isBuiltInNoiseSuppressorSupported())
      .setAudioSource(MediaRecorder.AudioSource.VOICE_COMMUNICATION)
      .setAudioAttributes(
        AudioAttributes.Builder()
          .setUsage(AudioAttributes.USAGE_VOICE_COMMUNICATION)
          .setContentType(AudioAttributes.CONTENT_TYPE_SPEECH)
          .build()
      )
      .createAudioDeviceModule()
  }.getOrElse {
    runCatching {
      JavaAudioDeviceModule.builder(appContext).createAudioDeviceModule()
    }.getOrNull()
  }

  private fun disposePeerConnectionFactoryAndAudioModule() {
    synchronized(factoryLock) {
      val factory = peerConnectionFactory
      peerConnectionFactory = null
      val adm = audioDeviceModule
      audioDeviceModule = null
      callAudioSessionConsumed = false
      runCatching { factory?.dispose() }
      runCatching { adm?.release() }
    }
  }

  private fun ensurePeerConnectionFactory(forceFreshForCall: Boolean = false): PeerConnectionFactory? {
    if (!forceFreshForCall) {
      peerConnectionFactory?.let { return it }
    }
    return synchronized(factoryLock) {
      if (forceFreshForCall && (peerConnectionFactory != null || audioDeviceModule != null)) {
        val oldFactory = peerConnectionFactory
        peerConnectionFactory = null
        val oldAdm = audioDeviceModule
        audioDeviceModule = null
        runCatching { oldFactory?.dispose() }
        runCatching { oldAdm?.release() }
      }
      peerConnectionFactory ?: try {
        val ctx = eglBase?.eglBaseContext
        synchronized(factoryInitLock) {
          if (!isPeerConnectionFactoryInitialized) {
            PeerConnectionFactory.initialize(
              PeerConnectionFactory.InitializationOptions.builder(appContext)
                .setEnableInternalTracer(false)
                .createInitializationOptions()
            )
            isPeerConnectionFactoryInitialized = true
          }
        }
        val adm = createFreshJavaAudioDeviceModule().also { audioDeviceModule = it }
        val builder = PeerConnectionFactory.builder()
        if (adm != null) {
          builder.setAudioDeviceModule(adm)
        }
        builder
          .setVideoEncoderFactory(DefaultVideoEncoderFactory(ctx, true, true))
          .setVideoDecoderFactory(DefaultVideoDecoderFactory(ctx))
          .createPeerConnectionFactory()
          .also {
            peerConnectionFactory = it
            callAudioSessionConsumed = false
          }
      } catch (_: Throwable) {
        null
      }
    }
  }

  fun requestStrictCallAudioFocus() {
    val am = appContext.getSystemService(Context.AUDIO_SERVICE) as? AudioManager ?: return
    synchronized(audioFocusLock) {
      if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
        activeAudioFocusRequest?.let { prev ->
          runCatching { am.abandonAudioFocusRequest(prev) }
        }
        val attrs = AudioAttributes.Builder()
          .setUsage(AudioAttributes.USAGE_VOICE_COMMUNICATION)
          .setContentType(AudioAttributes.CONTENT_TYPE_SPEECH)
          .build()
        val request = AudioFocusRequest.Builder(AudioManager.AUDIOFOCUS_GAIN_TRANSIENT)
          .setAudioAttributes(attrs)
          .setAcceptsDelayedFocusGain(false)
          .setWillPauseWhenDucked(false)
          .setOnAudioFocusChangeListener { }
          .build()
        activeAudioFocusRequest = request
        runCatching { am.requestAudioFocus(request) }
      } else {
        @Suppress("DEPRECATION")
        runCatching {
          am.requestAudioFocus(
            null,
            AudioManager.STREAM_VOICE_CALL,
            AudioManager.AUDIOFOCUS_GAIN_TRANSIENT,
          )
        }
      }
    }
  }

  fun abandonStrictCallAudioFocus() {
    val am = appContext.getSystemService(Context.AUDIO_SERVICE) as? AudioManager ?: return
    synchronized(audioFocusLock) {
      if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
        activeAudioFocusRequest?.let { req ->
          runCatching { am.abandonAudioFocusRequest(req) }
        }
      }
      activeAudioFocusRequest = null
      @Suppress("DEPRECATION")
      runCatching { am.abandonAudioFocus(null) }
    }
  }

  private fun totalBufferedIncomingBytes(): Long {
    val activeBytes = incomingFileBuffers.values.sumOf { it.currentBufferedBytes() }
    val deferredBytes = deferredFileChunks.values.sumOf { list ->
      synchronized(list) {
        list.sumOf { it.safeString("data").length.toLong() * 3L / 4L }
      }
    }
    return activeBytes + deferredBytes
  }

  private fun pruneStaleFileBuffers(nowMs: Long = System.currentTimeMillis()) {
    incomingFileBuffers.entries.toList().forEach { (id, buffer) ->
      if (nowMs - buffer.lastUpdatedMillis > STALE_FILE_BUFFER_TTL_MS) {
        incomingFileBuffers.remove(id)?.clear()
        deferredMetadataEmitted.remove(id)
      }
    }
    deferredBufferCreatedAtMs.entries.toList().forEach { (id, createdAt) ->
      if (nowMs - createdAt > STALE_FILE_BUFFER_TTL_MS) {
        deferredBufferCreatedAtMs.remove(id)
        deferredFileChunks.remove(id)?.let { list -> synchronized(list) { list.clear() } }
        deferredMetadataEmitted.remove(id)
      }
    }
    while (totalBufferedIncomingBytes() > MAX_TOTAL_INCOMING_BUFFER_BYTES) {
      val oldestIncomingKey = incomingFileBuffers.entries
        .minByOrNull { it.value.lastUpdatedMillis }
        ?.key
      if (oldestIncomingKey != null) {
        incomingFileBuffers.remove(oldestIncomingKey)?.clear()
        deferredMetadataEmitted.remove(oldestIncomingKey)
        continue
      }
      val oldestDeferredKey = deferredBufferCreatedAtMs.entries
        .minByOrNull { it.value }
        ?.key
        ?: deferredFileChunks.keys.firstOrNull()
      if (oldestDeferredKey != null) {
        deferredBufferCreatedAtMs.remove(oldestDeferredKey)
        deferredFileChunks.remove(oldestDeferredKey)?.let { list -> synchronized(list) { list.clear() } }
        deferredMetadataEmitted.remove(oldestDeferredKey)
      } else {
        break
      }
    }
  }

  private fun processApprovedFileChunk(parsed: JSONObject) {
    val fileId = parsed.safeString("fileId").trim()
    if (fileId.isBlank()) return
    val chunkIndex = parsed.safeInt("chunkIndex", -1)
    val totalChunks = parsed.safeInt("totalChunks", 1)
    if (totalChunks !in 1..MAX_FILE_CHUNKS || chunkIndex !in 0 until totalChunks) return
    val rawData = parsed.safeString("data")
    if (rawData.length > MAX_DATA_CHANNEL_MESSAGE_BYTES) return
    val chunkData = runCatching { Base64.decode(rawData, Base64.NO_WRAP) }.getOrNull() ?: return
    if (chunkData.size.toLong() > InboundPayloadSanitizer.MAX_FILE_BYTES) return
    pruneStaleFileBuffers()
    if (incomingFileBuffers.size >= MAX_INCOMING_FILE_BUFFERS && !incomingFileBuffers.containsKey(fileId)) {
      val oldestKey = incomingFileBuffers.entries.minByOrNull { it.value.lastUpdatedMillis }?.key
      if (oldestKey != null) {
        incomingFileBuffers.remove(oldestKey)?.clear()
        deferredMetadataEmitted.remove(oldestKey)
      }
    }
    val buf = incomingFileBuffers.getOrPut(fileId) {
      ChunkAssemblyBuffer(
        messageId = parsed.safeString("messageId").ifEmpty { UUID.randomUUID().toString() },
        conversationId = parsed.safeString("conversationId"),
        senderId = parsed.safeString("senderId"),
        senderName = parsed.safeString("senderName", "الطرف الآخر").take(80),
        fileId = fileId,
        fileName = InboundPayloadSanitizer.sanitizeFileName(parsed.safeString("fileName", "ملف")),
        mimeType = parsed.safeString("mimeType", "application/octet-stream").take(120),
        isVoiceNote = parsed.safeBoolean("isVoiceNote", false),
        durationSeconds = parsed.safeLong("durationSeconds", 0L).coerceAtLeast(0L),
        timestampMillis = parsed.safeLong("ts", System.currentTimeMillis()),
        totalChunks = totalChunks,
        isViewOnce = parsed.safeBoolean("isViewOnce", false),
      )
    }
    if (buf.totalChunks != totalChunks) {
      incomingFileBuffers.remove(fileId)?.clear()
      deferredBufferCreatedAtMs.remove(fileId)
      return
    }
    val completeBytes = runCatching { buf.putChunk(chunkIndex, chunkData) }.getOrElse {
      incomingFileBuffers.remove(fileId)?.clear()
      deferredMetadataEmitted.remove(fileId)
      deferredBufferCreatedAtMs.remove(fileId)
      return
    }
    if (completeBytes != null) {
      incomingFileBuffers.remove(fileId)?.clear()
      deferredMetadataEmitted.remove(fileId)
      deferredBufferCreatedAtMs.remove(fileId)
      emitEvent(
        WebRtcEvent.FileAttachmentReceived(
          messageId = buf.messageId,
          conversationId = buf.conversationId,
          senderId = buf.senderId,
          senderName = buf.senderName,
          fileId = buf.fileId,
          fileName = buf.fileName,
          mimeType = buf.mimeType,
          bytes = completeBytes,
          isVoiceNote = buf.isVoiceNote,
          durationSeconds = buf.durationSeconds,
          timestampMillis = buf.timestampMillis,
          isViewOnce = buf.isViewOnce,
        )
      )
    }
  }

  fun updateIceSettings(settings: IceServerSettings) {
    iceSettings = settings
    hasIceSettingsLoadedFromRepo = true
  }

  fun setLocalPeerId(peerId: String) {
    localPeerId = peerId.trim()
  }

  fun setVideoQualityMode(mode: VideoQualityMode) {
    val mapped = when (mode) {
      VideoQualityMode.AUTO -> VideoQuality.AUTO
      VideoQualityMode.P360 -> VideoQuality.HIGH_360P
      VideoQualityMode.P480 -> VideoQuality.HIGH_480P
    }
    synchronized(mediaLock) {
      currentVideoQualityMode = mode
      currentVideoQuality = mapped
      val profile = AdaptiveCallQualityPolicy.selectProfile(mapped, currentAdaptiveProfile.level)
      currentAdaptiveProfile = profile
      applyCaptureFormatIfRunning(profile)
      val slots = synchronized(sessionLock) { peerSessions.values.toList() }
      slots.forEach { slot ->
        applyVideoQualityToSender(slot.videoSender, mapped, profile)
        prioritizeAudioSender(slot.audioSender, profile.audioPrioritized)
      }
    }
  }

  fun updateVideoQuality(quality: VideoQuality) {
    val mappedMode = when (quality) {
      VideoQuality.AUTO -> VideoQualityMode.AUTO
      VideoQuality.HIGH_360P -> VideoQualityMode.P360
      VideoQuality.HIGH_480P -> VideoQualityMode.P480
    }
    val profile = synchronized(mediaLock) {
      currentVideoQuality = quality
      currentVideoQualityMode = mappedMode
      AdaptiveCallQualityPolicy.selectProfile(quality, currentAdaptiveProfile.level).also {
        currentAdaptiveProfile = it
      }
    }
    processingScope.launch {
      synchronized(mediaLock) {
        applyCaptureFormatIfRunning(profile)
        val slots = synchronized(sessionLock) { peerSessions.values.toList() }
        slots.forEach { slot ->
          applyVideoQualityToSender(slot.videoSender, quality, profile)
          prioritizeAudioSender(slot.audioSender, profile.audioPrioritized)
          slot.lastNetworkUiEmitMs = System.currentTimeMillis()
          emitEvent(
            WebRtcEvent.NetworkQualityUpdated(
              peerKey = slot.peerKey,
              level = profile.level,
              rttMs = 0,
              packetLossPercent = 0.0,
              width = profile.width,
              height = profile.height,
              fps = profile.fps,
              audioPrioritized = profile.audioPrioritized,
              autoDowngraded = profile.autoDowngraded,
            )
          )
        }
      }
    }
  }

  fun isAnyPeerIceConnected(): Boolean = synchronized(sessionLock) {
    peerSessions.values.any { slot ->
      val state = slot.peerConnection?.iceConnectionState()
      state == PeerConnection.IceConnectionState.CONNECTED ||
        state == PeerConnection.IceConnectionState.COMPLETED
    }
  }

  fun hasSessionForPeer(peerKey: String): Boolean = synchronized(sessionLock) {
    val norm = normalizePeerKey(peerKey)
    val slot = peerSessions[norm] ?: return@synchronized false
    val state = slot.peerConnection?.iceConnectionState()
    slot.peerConnection != null &&
      state != PeerConnection.IceConnectionState.FAILED &&
      state != PeerConnection.IceConnectionState.CLOSED
  }

  fun setPreferredCameraDevice(deviceName: String?) {
    preferredCameraDeviceName = deviceName?.ifBlank { null }
  }

  fun hasCameraHardware(): Boolean = runCatching {
    Camera2Enumerator(appContext).deviceNames.isNotEmpty()
  }.getOrDefault(false)

  fun hasBothCameras(): Boolean = runCatching {
    val enumerator = Camera2Enumerator(appContext)
    val hasFront = enumerator.deviceNames.any { enumerator.isFrontFacing(it) }
    val hasBack = enumerator.deviceNames.any { enumerator.isBackFacing(it) }
    hasFront && hasBack
  }.getOrDefault(false)

  fun attachLocalRenderer(renderer: SurfaceViewRenderer?) {
    if (localRenderer === renderer) {
      if (renderer != null) {
        localVideoTrack?.let { track ->
          if (boundLocalRendererTrack !== track) {
            runCatching { track.removeSink(renderer) }
            runCatching { track.addSink(renderer) }
            boundLocalRendererTrack = track
          }
          runCatching { renderer.setMirror(isFrontCameraSelected) }
        }
      }
      return
    }
    localRenderer?.let { old -> runCatching { localVideoTrack?.removeSink(old) } }
    boundLocalRendererTrack = null
    localRenderer = renderer
    if (renderer != null) {
      localVideoTrack?.let { track ->
        runCatching { track.removeSink(renderer) }
        runCatching { track.addSink(renderer) }
        boundLocalRendererTrack = track
      }
      runCatching { renderer.setMirror(isFrontCameraSelected) }
    }
  }

  fun attachLocalTileRenderer(renderer: SurfaceViewRenderer) {
    localTileRenderers.add(renderer)
    localVideoTrack?.let { track ->
      runCatching { track.removeSink(renderer) }
      runCatching { track.addSink(renderer) }
    }
    runCatching { renderer.setMirror(isFrontCameraSelected) }
  }

  fun detachLocalTileRenderer(renderer: SurfaceViewRenderer) {
    localTileRenderers.remove(renderer)
    runCatching { localVideoTrack?.removeSink(renderer) }
  }

  fun attachRemoteRenderer(renderer: SurfaceViewRenderer?, peerKey: String = DEFAULT_PEER_KEY) {
    val norm = normalizePeerKey(peerKey)
    if (renderer != null) {
      remoteRenderersByPeer[norm] = renderer
    } else {
      remoteRenderersByPeer.remove(norm)
    }
    synchronized(sessionLock) {
      val slot = findBestSlot(peerKey) ?: if (renderer != null && peerSessions.isNotEmpty()) {
        peerSessions.values.firstOrNull { it.peerConnection != null } ?: peerSessions.values.firstOrNull()
      } else {
        null
      }
      if (slot != null) {
        if (slot.remoteRenderer !== renderer) {
          slot.remoteRenderer?.let { old -> runCatching { slot.remoteVideoTrack?.removeSink(old) } }
          slot.remoteRenderer = renderer
          slot.boundRenderer = null
          slot.boundVideoTrack = null
        }
        if (renderer != null) {
          runCatching { renderer.setMirror(false) }
          slot.remoteVideoTrack?.let { track ->
            runCatching { track.setEnabled(true) }
            if (slot.boundVideoTrack !== track || slot.boundRenderer !== renderer) {
              runCatching { track.removeSink(renderer) }
              runCatching { track.addSink(renderer) }
              slot.boundVideoTrack = track
              slot.boundRenderer = renderer
            }
            if (isCallMediaAllowed) {
              slot.hasRemoteVideo = true
            }
            publishAggregateMediaState()
          }
        }
      } else if (renderer != null) {
        val created = getOrCreateSlot(peerKey)
        runCatching { renderer.setMirror(false) }
        created.remoteRenderer = renderer
      }
    }
  }

  fun detachRemoteRenderer(renderer: SurfaceViewRenderer) {
    val iter = remoteRenderersByPeer.entries.iterator()
    while (iter.hasNext()) {
      if (iter.next().value === renderer) {
        iter.remove()
      }
    }
    synchronized(sessionLock) {
      peerSessions.values.forEach { slot ->
        if (slot.remoteRenderer === renderer) {
          runCatching { slot.remoteVideoTrack?.removeSink(renderer) }
          slot.remoteRenderer = null
          slot.boundRenderer = null
          slot.boundVideoTrack = null
        }
      }
    }
  }

  fun setCallMediaAllowed(allowed: Boolean) {
    isCallMediaAllowed = allowed
    val slots = synchronized(sessionLock) { peerSessions.values.toList() }
    slots.forEach { slot ->
      runCatching { slot.remoteAudioTrack?.setEnabled(allowed) }
      runCatching { slot.remoteVideoTrack?.setEnabled(allowed) }
      slot.hasRemoteAudio = allowed && slot.remoteAudioTrack != null
      val pc = slot.peerConnection
      val hasReceivingVideo = safeGetTransceivers(pc).any { t ->
        runCatching {
          val dir = t.currentDirection ?: t.direction
          t.mediaType == MediaStreamTrack.MediaType.MEDIA_TYPE_VIDEO &&
            (dir == RtpTransceiver.RtpTransceiverDirection.RECV_ONLY ||
              dir == RtpTransceiver.RtpTransceiverDirection.SEND_RECV)
        }.getOrDefault(false)
      }
      slot.hasRemoteVideo = allowed && slot.remoteVideoTrack != null && hasReceivingVideo &&
        (slot.remoteDeclaredVideoActive != false)
      if (allowed) {
        slot.remoteVideoTrack?.let { track ->
          slot.remoteRenderer?.let { renderer ->
            if (slot.boundVideoTrack !== track || slot.boundRenderer !== renderer) {
              runCatching { track.removeSink(renderer) }
              runCatching { track.addSink(renderer) }
              slot.boundVideoTrack = track
              slot.boundRenderer = renderer
            }
          }
        }
      }
    }
    publishAggregateMediaState()
  }

  fun isCallMediaEnabled(): Boolean = isCallMediaAllowed

  fun isPeerDataChannelOpen(peerKey: String): Boolean {
    val slot = findBestSlot(peerKey) ?: return false
    if (slot.heartbeatTimedOut) return false
    return runCatching { slot.dataChannel?.state() == DataChannel.State.OPEN }.getOrDefault(false)
  }

  fun activePeerCount(): Int = synchronized(sessionLock) {
    peerSessions.values.count { it.peerConnection != null }
  }

  fun openPeerKeys(): List<String> = synchronized(sessionLock) {
    peerSessions.entries
      .filter { (key, slot) ->
        key != DEFAULT_PEER_KEY &&
          !slot.heartbeatTimedOut &&
          runCatching { slot.dataChannel?.state() == DataChannel.State.OPEN }.getOrDefault(false)
      }
      .map { it.key }
  }

  private fun normalizePeerKey(peerKey: String): String =
    peerKey.trim().lowercase().ifBlank { DEFAULT_PEER_KEY }

  private fun findBestSlot(peerKey: String): PeerSessionSlot? = synchronized(sessionLock) {
    val norm = normalizePeerKey(peerKey)
    peerSessions[norm]?.let { return it }
    if (norm == DEFAULT_PEER_KEY) {
      return peerSessions.values.firstOrNull()
    }
    if (peerSessions.size == 1 && peerSessions.containsKey(DEFAULT_PEER_KEY)) {
      return peerSessions[DEFAULT_PEER_KEY]
    }
    return null
  }

  private fun getOrCreateSlot(peerKey: String): PeerSessionSlot = synchronized(sessionLock) {
    val norm = normalizePeerKey(peerKey)
    val cachedRenderer = remoteRenderersByPeer[norm]
      ?: if (peerSessions.isEmpty() || norm == DEFAULT_PEER_KEY) remoteRenderersByPeer[DEFAULT_PEER_KEY] else null
    peerSessions[norm]?.let { existing ->
      if (existing.remoteRenderer == null && cachedRenderer != null) {
        existing.remoteRenderer = cachedRenderer
      }
      return existing
    }
    if (norm == DEFAULT_PEER_KEY && peerSessions.size == 1) {
      val soleEntry = peerSessions.entries.firstOrNull()
      if (soleEntry != null && soleEntry.value.peerConnection == null && soleEntry.value.remoteRenderer != null) {
        return soleEntry.value
      }
    }
    if (norm != DEFAULT_PEER_KEY && peerSessions.size == 1 && peerSessions.containsKey(DEFAULT_PEER_KEY)) {
      val existingPrimary = peerSessions.remove(DEFAULT_PEER_KEY)
      if (existingPrimary != null) {
        val migrated = PeerSessionSlot(norm).apply {
          peerConnection = existingPrimary.peerConnection
          dataChannel = existingPrimary.dataChannel
          audioSender = existingPrimary.audioSender
          videoSender = existingPrimary.videoSender
          remoteAudioTrack = existingPrimary.remoteAudioTrack
          remoteVideoTrack = existingPrimary.remoteVideoTrack
          remoteRenderer = existingPrimary.remoteRenderer ?: cachedRenderer
          hasRemoteVideo = existingPrimary.hasRemoteVideo
          remoteDeclaredVideoActive = existingPrimary.remoteDeclaredVideoActive
          hasRemoteAudio = existingPrimary.hasRemoteAudio
          hasRemoteDescription = existingPrimary.hasRemoteDescription
          isLocalOfferer = existingPrimary.isLocalOfferer
          pendingRenegotiation = existingPrimary.pendingRenegotiation
          renegotiatedOnIceConnect = existingPrimary.renegotiatedOnIceConnect
          detectedPathType = existingPrimary.detectedPathType
          lastIceRestartAtMs = existingPrimary.lastIceRestartAtMs
          lastNetworkUiEmitMs = existingPrimary.lastNetworkUiEmitMs
          lastHeartbeatSentAtMs = existingPrimary.lastHeartbeatSentAtMs
          lastPeerActivityAtMs = existingPrimary.lastPeerActivityAtMs
          heartbeatTimedOut = existingPrimary.heartbeatTimedOut
          existingPrimary.iceRestartJob?.cancel()
          existingPrimary.iceRestartJob = null
          synchronized(existingPrimary.gatheredCandidates) {
            gatheredCandidates.addAll(existingPrimary.gatheredCandidates)
          }
          synchronized(existingPrimary.pendingRemoteCandidates) {
            pendingRemoteCandidates.addAll(existingPrimary.pendingRemoteCandidates)
          }
        }
        peerSessions[norm] = migrated
        return migrated
      }
    }
    return peerSessions.getOrPut(norm) {
      PeerSessionSlot(norm).apply {
        remoteRenderer = cachedRenderer
      }
    }
  }

  private fun publishAggregateMediaState() {
    val map = synchronized(sessionLock) {
      peerSessions.mapValues { (key, slot) ->
        RemotePeerMediaState(
          peerKey = key,
          hasVideo = slot.hasRemoteVideo,
          hasAudio = slot.hasRemoteAudio,
          isDataChannelOpen = !slot.heartbeatTimedOut &&
            runCatching { slot.dataChannel?.state() == DataChannel.State.OPEN }.getOrDefault(false),
        )
      }
    }
    _remotePeerMedia.value = map
    _hasRemoteVideo.value = map.values.any { it.hasVideo }
    _hasRemoteAudio.value = map.values.any { it.hasAudio }
  }

  suspend fun findFastestTurnServer(): PeerConnection.IceServer = withContext(Dispatchers.IO) {
    if (!hasIceSettingsLoadedFromRepo) {
      runCatching { decentralizedRepo.iceSettingsFlow.first() }.getOrNull()?.let { loaded ->
        if (!hasIceSettingsLoadedFromRepo) {
          iceSettings = loaded
          hasIceSettingsLoadedFromRepo = true
        }
      }
    }
    turnProbeMutex.withLock {
      val ranked = SmartTurnSelector.rankTurnServers(FREE_TURN_SERVERS)
      val winner = ranked.firstOrNull()
      val selectedCandidate = winner?.candidate ?: SmartTurnSelector.DEFAULT_FALLBACK_TURN
      val latencyMs = winner?.latencyMs ?: -1L
      cachedFastestTurnCandidate = selectedCandidate
      cachedRankedTurnCandidates = ranked.map { it.candidate }
      cachedFastestTurnTimestampMillis = System.currentTimeMillis()
      Log.d(TAG_TURN_TEST, "Fastest server is: ${selectedCandidate.url} with latency: $latencyMs ms")
      selectedCandidate.toIceServer()
    }
  }

  suspend fun ensureFastestTurnServer(maxCacheAgeMs: Long = TURN_CACHE_TTL_MS): PeerConnection.IceServer {
    if (!hasIceSettingsLoadedFromRepo) {
      withContext(Dispatchers.IO) {
        runCatching { decentralizedRepo.iceSettingsFlow.first() }.getOrNull()?.let { loaded ->
          if (!hasIceSettingsLoadedFromRepo) {
            iceSettings = loaded
            hasIceSettingsLoadedFromRepo = true
          }
        }
      }
    }
    val cached = cachedFastestTurnCandidate
    val ageMs = System.currentTimeMillis() - cachedFastestTurnTimestampMillis
    if (cached != null && ageMs in 0L..maxCacheAgeMs) {
      return cached.toIceServer()
    }
    return findFastestTurnServer()
  }

  private fun buildIceServers(): List<PeerConnection.IceServer> {
    val servers = mutableListOf<PeerConnection.IceServer>()
    val addedUrls = HashSet<String>()

    // 1. خادم TURN المخصص أولاً في حال إعداده لضمان العبور عبر الشبكات المقيدة
    val rawCustomTurn = iceSettings.customTurnUrl.trim()
    val customTurnUsername = iceSettings.customTurnUsername.trim()
    val customTurnPassword = iceSettings.customTurnCredential.trim()
    if (rawCustomTurn.isNotBlank()) {
      val customTurnUrl = if (
        rawCustomTurn.startsWith("turn:", ignoreCase = true) ||
        rawCustomTurn.startsWith("turns:", ignoreCase = true)
      ) {
        rawCustomTurn
      } else {
        "turn:$rawCustomTurn"
      }
      runCatching {
        PeerConnection.IceServer.builder(customTurnUrl)
          .setUsername(customTurnUsername)
          .setPassword(customTurnPassword)
          .createIceServer()
      }.getOrNull()?.let { customIceServer ->
        if (addedUrls.add(customTurnUrl)) {
          servers += customIceServer
        }
      }
    }

    // 2. قائمة متعددة من خوادم STUN الموثوقة والسريعة لتسريع اكتشاف المسارات بين الشبكات المختلفة
    if (iceSettings.enablePublicStun) {
      FAST_PUBLIC_STUN_SERVERS.forEach { stunUrl ->
        if (addedUrls.add(stunUrl)) {
          runCatching { PeerConnection.IceServer.builder(stunUrl).createIceServer() }.getOrNull()?.let {
            servers += it
          }
        }
      }
    }

    val customStun = iceSettings.customStunUrl.trim()
    if ((customStun.startsWith("stun:", ignoreCase = true) || customStun.startsWith("stuns:", ignoreCase = true)) &&
      addedUrls.add(customStun)
    ) {
      runCatching { PeerConnection.IceServer.builder(customStun).createIceServer() }.getOrNull()?.let {
        servers += it
      }
    }

    // 3. خوادم TURN الافتراضية الأسرع كخيار احتياطي للشبكات الصارمة (Strict NAT / 4G / 5G)
    val primaryTurn = cachedFastestTurnCandidate ?: SmartTurnSelector.DEFAULT_FALLBACK_TURN
    if (addedUrls.add(primaryTurn.url)) {
      servers += primaryTurn.toIceServer()
    }
    cachedRankedTurnCandidates.forEach { candidate ->
      if (addedUrls.add(candidate.url)) {
        servers += candidate.toIceServer()
      }
    }

    // 4. TURN احتياطي ثابت (Jami UDP + TCP)
    if (addedUrls.add("turn:turn.jami.net:3478?transport=udp") &&
      !addedUrls.contains("turn:turn.jami.net:3478")
    ) {
      servers += PeerConnection.IceServer.builder("turn:turn.jami.net:3478?transport=udp")
        .setUsername("ring")
        .setPassword("ring")
        .createIceServer()
    }
    if (addedUrls.add("turn:turn.jami.net:3478?transport=tcp")) {
      servers += PeerConnection.IceServer.builder("turn:turn.jami.net:3478?transport=tcp")
        .setUsername("ring")
        .setPassword("ring")
        .createIceServer()
    }

    return servers
  }

  private fun ensurePeerConnection(peerKey: String = DEFAULT_PEER_KEY): PeerConnection? {
    val slot = getOrCreateSlot(peerKey)
    slot.peerConnection?.let { return it }
    upnpPortMapper.ensurePortMappedAsync()
    if (cachedFastestTurnCandidate == null ||
      (System.currentTimeMillis() - cachedFastestTurnTimestampMillis) > TURN_CACHE_TTL_MS
    ) {
      scope.launch(Dispatchers.IO) {
        runCatching { ensureFastestTurnServer() }
      }
    }

    val rtcConfig = PeerConnection.RTCConfiguration(buildIceServers()).apply {
      sdpSemantics = PeerConnection.SdpSemantics.UNIFIED_PLAN
      iceTransportsType = PeerConnection.IceTransportsType.ALL
      bundlePolicy = PeerConnection.BundlePolicy.MAXBUNDLE
      rtcpMuxPolicy = PeerConnection.RtcpMuxPolicy.REQUIRE
      tcpCandidatePolicy = PeerConnection.TcpCandidatePolicy.ENABLED
      continualGatheringPolicy = PeerConnection.ContinualGatheringPolicy.GATHER_CONTINUALLY
    }

    val factory = ensurePeerConnectionFactory() ?: return null
    val created = factory.createPeerConnection(
      rtcConfig,
      object : PeerConnection.Observer {
        override fun onSignalingChange(state: PeerConnection.SignalingState) {
          if (state == PeerConnection.SignalingState.STABLE && slot.pendingRenegotiation) {
            slot.pendingRenegotiation = false
            scope.launch {
              createOffer(
                isRenegotiation = slot.dataChannel?.state() == DataChannel.State.OPEN,
                peerKey = slot.peerKey,
              )
            }
          }
        }

        override fun onIceConnectionChange(state: PeerConnection.IceConnectionState) {
          emitEvent(WebRtcEvent.IceConnectionStateChanged(slot.peerKey, state))
          if (state == PeerConnection.IceConnectionState.CONNECTED) {
            slot.iceRestartJob?.cancel()
            slot.iceRestartJob = null
            enableTracksAndRenegotiateOnConnected(slot)
          } else if (state == PeerConnection.IceConnectionState.COMPLETED) {
            slot.iceRestartJob?.cancel()
            slot.iceRestartJob = null
          } else if (state == PeerConnection.IceConnectionState.DISCONNECTED) {
            slot.renegotiatedOnIceConnect = false
            if (isCallActive) {
              scheduleSilentIceRestart(slot, immediate = false)
            }
          } else if (state == PeerConnection.IceConnectionState.FAILED) {
            slot.renegotiatedOnIceConnect = false
            if (isCallActive) {
              scheduleSilentIceRestart(slot, immediate = true)
            }
          } else if (state == PeerConnection.IceConnectionState.CLOSED) {
            slot.renegotiatedOnIceConnect = false
            slot.iceRestartJob?.cancel()
            slot.iceRestartJob = null
          }
          if (state == PeerConnection.IceConnectionState.CONNECTED ||
            state == PeerConnection.IceConnectionState.COMPLETED
          ) {
            inspectActiveCandidatePath(slot)
          }
        }

        override fun onIceConnectionReceivingChange(receiving: Boolean) = Unit

        override fun onIceGatheringChange(state: PeerConnection.IceGatheringState) {
          val gathering = state == PeerConnection.IceGatheringState.GATHERING
          emitEvent(WebRtcEvent.IceGatheringChanged(slot.peerKey, gathering))
        }

        override fun onIceCandidate(candidate: IceCandidate) {
          slot.gatheredCandidates.add(candidate)
          updatePathHintFromCandidate(slot, candidate.sdp)
          emitEvent(WebRtcEvent.LocalIceCandidate(slot.peerKey, candidate))
          if (slot.dataChannel?.state() == DataChannel.State.OPEN) {
            sendControlMessageToSlot(
              slot,
              JSONObject().apply {
                put("kind", "ctrl")
                put("action", "ice")
                put("candidate", candidate.sdp)
                put("sdpMid", candidate.sdpMid ?: "0")
                put("sdpMLineIndex", candidate.sdpMLineIndex)
              },
            )
          }
        }

        override fun onIceCandidatesRemoved(candidates: Array<out IceCandidate>) = Unit
        override fun onAddStream(stream: MediaStream) = Unit
        override fun onRemoveStream(stream: MediaStream) = Unit
        override fun onDataChannel(channel: DataChannel) = attachDataChannel(slot, channel)
        override fun onRenegotiationNeeded() = Unit
        override fun onAddTrack(receiver: RtpReceiver, streams: Array<out MediaStream>) = Unit

        override fun onTrack(transceiver: RtpTransceiver) {
          if (!isPeerConnectionAlive(slot.peerConnection)) return
          val track = runCatching { transceiver.receiver.track() }.getOrNull() ?: return
          when (track) {
            is VideoTrack -> {
              val prevTrack = slot.remoteVideoTrack
              if (prevTrack != null && prevTrack !== track) {
                slot.remoteRenderer?.let { r -> runCatching { prevTrack.removeSink(r) } }
                slot.boundRenderer?.let { r -> runCatching { prevTrack.removeSink(r) } }
                runCatching { prevTrack.setEnabled(false) }
                slot.boundVideoTrack = null
                slot.boundRenderer = null
              }
              slot.remoteVideoTrack = track
              runCatching { track.setEnabled(true) }
              val receiving = isCallMediaAllowed && runCatching {
                val curDir = transceiver.currentDirection
                val dir = transceiver.direction
                curDir == RtpTransceiver.RtpTransceiverDirection.RECV_ONLY ||
                  curDir == RtpTransceiver.RtpTransceiverDirection.SEND_RECV ||
                  dir == RtpTransceiver.RtpTransceiverDirection.RECV_ONLY ||
                  dir == RtpTransceiver.RtpTransceiverDirection.SEND_RECV
              }.getOrDefault(false)
              slot.hasRemoteVideo = receiving && (slot.remoteDeclaredVideoActive != false)
              scope.launch {
                if (!isPeerConnectionAlive(slot.peerConnection)) return@launch
                val normKey = normalizePeerKey(slot.peerKey)
                val renderer = slot.remoteRenderer
                  ?: remoteRenderersByPeer[normKey]
                  ?: remoteRenderersByPeer[DEFAULT_PEER_KEY]
                if (renderer != null) {
                  slot.boundVideoTrack?.let { oldTrack ->
                    if (oldTrack !== track) {
                      runCatching { oldTrack.removeSink(renderer) }
                    }
                  }
                  slot.boundRenderer?.let { oldRenderer ->
                    if (oldRenderer !== renderer) {
                      runCatching { track.removeSink(oldRenderer) }
                    }
                  }
                  runCatching { renderer.setMirror(false) }
                  if (slot.boundVideoTrack !== track || slot.boundRenderer !== renderer) {
                    runCatching { track.removeSink(renderer) }
                    runCatching { track.addSink(renderer) }
                    slot.boundVideoTrack = track
                    slot.boundRenderer = renderer
                  }
                  slot.remoteRenderer = renderer
                }
                publishAggregateMediaState()
              }
            }
            is AudioTrack -> {
              val prevAudio = slot.remoteAudioTrack
              if (prevAudio != null && prevAudio !== track) {
                runCatching { prevAudio.setEnabled(false) }
              }
              slot.remoteAudioTrack = track
              runCatching { track.setEnabled(isCallMediaAllowed) }
              slot.hasRemoteAudio = isCallMediaAllowed
              publishAggregateMediaState()
            }
          }
        }
      },
    )

    if (created == null) {
      emitEvent(WebRtcEvent.Error("تعذر تهيئة اتصال WebRTC للنظير"))
      return null
    }

    slot.peerConnection = created
    val includeCallMedia = isCallActive || isCallMediaAllowed || localAudioTrack != null || localVideoTrack != null
    if (includeCallMedia) {
      val audioTransceiverInit = RtpTransceiver.RtpTransceiverInit(
        RtpTransceiver.RtpTransceiverDirection.SEND_RECV,
        listOf("ARDAMS"),
      )
      val videoTransceiverInit = RtpTransceiver.RtpTransceiverInit(
        RtpTransceiver.RtpTransceiverDirection.SEND_RECV,
        listOf("ARDAMS"),
      )

      val currentAudioTrack = localAudioTrack
      if (currentAudioTrack != null) {
        slot.audioSender = runCatching {
          created.addTrack(currentAudioTrack, listOf("ARDAMS")).also { sender ->
            safeGetTransceivers(created).firstOrNull { runCatching { it.sender == sender }.getOrDefault(false) }?.let { t ->
              runCatching { t.direction = RtpTransceiver.RtpTransceiverDirection.SEND_RECV }
            }
            prioritizeAudioSender(sender, currentAdaptiveProfile.audioPrioritized)
          }
        }.getOrNull()
      } else if (safeGetTransceivers(created).none { runCatching { it.mediaType == MediaStreamTrack.MediaType.MEDIA_TYPE_AUDIO }.getOrDefault(false) }) {
        runCatching {
          slot.audioSender = created.addTransceiver(
            MediaStreamTrack.MediaType.MEDIA_TYPE_AUDIO,
            audioTransceiverInit,
          )?.sender?.also { sender ->
            prioritizeAudioSender(sender, currentAdaptiveProfile.audioPrioritized)
          }
        }
      }

      val currentVideoTrack = localVideoTrack
      if (currentVideoTrack != null) {
        slot.videoSender = runCatching {
          created.addTrack(currentVideoTrack, listOf("ARDAMS")).also { sender ->
            safeGetTransceivers(created).firstOrNull { runCatching { it.sender == sender }.getOrDefault(false) }?.let { t ->
              runCatching { t.direction = RtpTransceiver.RtpTransceiverDirection.SEND_RECV }
            }
            applyVideoQualityToSender(sender, currentVideoQuality, currentAdaptiveProfile)
          }
        }.getOrNull()
      } else if (safeGetTransceivers(created).none { runCatching { it.mediaType == MediaStreamTrack.MediaType.MEDIA_TYPE_VIDEO }.getOrDefault(false) }) {
        runCatching {
          slot.videoSender = created.addTransceiver(
            MediaStreamTrack.MediaType.MEDIA_TYPE_VIDEO,
            videoTransceiverInit,
          )?.sender
        }
      }
    }
    return created
  }

  private fun enableTracksAndRenegotiateOnConnected(slot: PeerSessionSlot) {
    runCatching { localAudioTrack?.setEnabled(true) }
    runCatching { localVideoTrack?.setEnabled(true) }
    if (slot.isLocalOfferer &&
      !slot.renegotiatedOnIceConnect &&
      isCallMediaAllowed &&
      (localAudioTrack != null || localVideoTrack != null)
    ) {
      slot.renegotiatedOnIceConnect = true
      scope.launch {
        triggerAutoRenegotiationForSlot(slot)
      }
    }
  }

  private fun attachOrUpdateTrack(
    pc: PeerConnection,
    mediaType: MediaStreamTrack.MediaType,
    track: MediaStreamTrack,
    existingSender: RtpSender?,
  ): RtpSender? {
    if (!isPeerConnectionAlive(pc)) return null
    val transceivers = safeGetTransceivers(pc)
    if (existingSender != null) {
      runCatching { existingSender.setTrack(track, false) }
      transceivers.firstOrNull { runCatching { it.sender == existingSender }.getOrDefault(false) }?.let { t ->
        runCatching { t.direction = RtpTransceiver.RtpTransceiverDirection.SEND_RECV }
      }
      return existingSender
    }
    val reusableTransceiver = transceivers.firstOrNull { t ->
      runCatching {
        t.mediaType == mediaType && t.sender.track() == null && !t.mid.isNullOrEmpty()
      }.getOrDefault(false)
    } ?: transceivers.firstOrNull { t ->
      runCatching {
        t.mediaType == mediaType && t.sender.track() == null
      }.getOrDefault(false)
    }
    if (reusableTransceiver != null) {
      val updated = runCatching {
        reusableTransceiver.sender.setTrack(track, false)
        reusableTransceiver.direction = RtpTransceiver.RtpTransceiverDirection.SEND_RECV
        reusableTransceiver.sender
      }.getOrNull()
      if (updated != null) return updated
    }
    val addedSender = runCatching { pc.addTrack(track, listOf("ARDAMS")) }.getOrNull()
    if (addedSender != null) {
      safeGetTransceivers(pc).firstOrNull { runCatching { it.sender == addedSender }.getOrDefault(false) }?.let { t ->
        runCatching { t.direction = RtpTransceiver.RtpTransceiverDirection.SEND_RECV }
      }
    }
    return addedSender
  }

  private fun syncSlotRemoteTracks(slot: PeerSessionSlot) {
    val pc = slot.peerConnection ?: return
    if (!isPeerConnectionAlive(pc)) return
    var videoTrackFound: VideoTrack? = null
    var videoReceiving = false
    var audioTrackFound: AudioTrack? = null
    var audioReceiving = false
    safeGetTransceivers(pc).forEach { t ->
      runCatching {
        val dir = t.currentDirection ?: t.direction
        val isReceiving = dir == RtpTransceiver.RtpTransceiverDirection.RECV_ONLY ||
          dir == RtpTransceiver.RtpTransceiverDirection.SEND_RECV
        when (val tr = t.receiver.track()) {
          is VideoTrack -> {
            if (videoTrackFound == null || isReceiving) {
              videoTrackFound = tr
              if (isReceiving) videoReceiving = true
            }
          }
          is AudioTrack -> {
            if (audioTrackFound == null || isReceiving) {
              audioTrackFound = tr
              if (isReceiving) audioReceiving = true
            }
          }
        }
      }
    }
    audioTrackFound?.let { audio ->
      val prevAudio = slot.remoteAudioTrack
      if (prevAudio != null && prevAudio !== audio) {
        runCatching { prevAudio.setEnabled(false) }
      }
      slot.remoteAudioTrack = audio
      runCatching { audio.setEnabled(isCallMediaAllowed) }
      slot.hasRemoteAudio = isCallMediaAllowed && audioReceiving
    }
    videoTrackFound?.let { video ->
      val prevVideo = slot.remoteVideoTrack
      if (prevVideo != null && prevVideo !== video) {
        slot.remoteRenderer?.let { r -> runCatching { prevVideo.removeSink(r) } }
        runCatching { prevVideo.setEnabled(false) }
        slot.boundVideoTrack = null
        slot.boundRenderer = null
      }
      slot.remoteVideoTrack = video
      runCatching { video.setEnabled(true) }
      slot.hasRemoteVideo = isCallMediaAllowed && videoReceiving && (slot.remoteDeclaredVideoActive != false)
      scope.launch {
        if (!isPeerConnectionAlive(slot.peerConnection)) return@launch
        val renderer = slot.remoteRenderer
          ?: remoteRenderersByPeer[slot.peerKey]
          ?: remoteRenderersByPeer[DEFAULT_PEER_KEY]
        if (renderer != null) {
          slot.remoteRenderer = renderer
          runCatching { renderer.setMirror(false) }
          if (slot.boundVideoTrack !== video || slot.boundRenderer !== renderer) {
            runCatching { video.removeSink(renderer) }
            runCatching { video.addSink(renderer) }
            slot.boundVideoTrack = video
            slot.boundRenderer = renderer
          }
        }
        publishAggregateMediaState()
      }
    } ?: publishAggregateMediaState()
  }

  fun createOffer(
    isRenegotiation: Boolean = false,
    peerKey: String = DEFAULT_PEER_KEY,
    iceRestart: Boolean = false,
  ) {
    upnpPortMapper.ensurePortMappedAsync()
    val slot = getOrCreateSlot(peerKey)
    val pc = ensurePeerConnection(slot.peerKey) ?: return
    if (!isPeerConnectionAlive(pc)) return
    if (!isRenegotiation) {
      slot.isLocalOfferer = true
      slot.renegotiatedOnIceConnect = false
      slot.gatheredCandidates.clear()
      if (slot.dataChannel == null) {
        val init = DataChannel.Init().apply { ordered = true }
        val dc = runCatching { pc.createDataChannel("kaibacell-swarm", init) }.getOrNull()
        if (dc != null) attachDataChannel(slot, dc)
      }
    } else if (iceRestart) {
      slot.renegotiatedOnIceConnect = false
      slot.gatheredCandidates.clear()
      runCatching { pc.restartIce() }
    }

    val includeCallMedia = isCallActive || isCallMediaAllowed || localAudioTrack != null || localVideoTrack != null
    if (includeCallMedia) {
      if (safeGetTransceivers(pc).none { runCatching { it.mediaType == MediaStreamTrack.MediaType.MEDIA_TYPE_AUDIO }.getOrDefault(false) }) {
        runCatching {
          val init = RtpTransceiver.RtpTransceiverInit(
            RtpTransceiver.RtpTransceiverDirection.SEND_RECV,
            listOf("ARDAMS"),
          )
          slot.audioSender = pc.addTransceiver(MediaStreamTrack.MediaType.MEDIA_TYPE_AUDIO, init)?.sender
        }
      }
      if (safeGetTransceivers(pc).none { runCatching { it.mediaType == MediaStreamTrack.MediaType.MEDIA_TYPE_VIDEO }.getOrDefault(false) }) {
        runCatching {
          val init = RtpTransceiver.RtpTransceiverInit(
            RtpTransceiver.RtpTransceiverDirection.SEND_RECV,
            listOf("ARDAMS"),
          )
          slot.videoSender = pc.addTransceiver(MediaStreamTrack.MediaType.MEDIA_TYPE_VIDEO, init)?.sender
        }
      }
      localAudioTrack?.let { audioTrack ->
        slot.audioSender = attachOrUpdateTrack(
          pc = pc,
          mediaType = MediaStreamTrack.MediaType.MEDIA_TYPE_AUDIO,
          track = audioTrack,
          existingSender = slot.audioSender,
        )
        prioritizeAudioSender(slot.audioSender, currentAdaptiveProfile.audioPrioritized)
      }
      localVideoTrack?.let { videoTrack ->
        slot.videoSender = attachOrUpdateTrack(
          pc = pc,
          mediaType = MediaStreamTrack.MediaType.MEDIA_TYPE_VIDEO,
          track = videoTrack,
          existingSender = slot.videoSender,
        )
        applyVideoQualityToSender(slot.videoSender, currentVideoQuality, currentAdaptiveProfile)
      }
    }

    val constraints = MediaConstraints().apply {
      mandatory.add(MediaConstraints.KeyValuePair("OfferToReceiveAudio", if (includeCallMedia) "true" else "false"))
      mandatory.add(MediaConstraints.KeyValuePair("OfferToReceiveVideo", if (includeCallMedia) "true" else "false"))
      if (iceRestart) {
        mandatory.add(MediaConstraints.KeyValuePair("IceRestart", "true"))
      }
    }

    runCatching {
      pc.createOffer(
        object : SimpleSdpObserver() {
          override fun onCreateSuccess(sdp: SessionDescription) {
            if (runCatching { pc.signalingState() == PeerConnection.SignalingState.CLOSED }.getOrDefault(true)) return
            val tunedSdp = SessionDescription(
              sdp.type,
              OpusSdpOptimizer.tuneSdpForVoicePriority(sdp.description),
            )
            runCatching {
              pc.setLocalDescription(
                object : SimpleSdpObserver() {
                  override fun onSetSuccess() {
                    val cands = synchronized(slot.gatheredCandidates) { slot.gatheredCandidates.toList() }
                    emitEvent(
                      WebRtcEvent.LocalDescriptionReady(
                        peerKey = slot.peerKey,
                        description = tunedSdp,
                        candidates = cands,
                        isRenegotiation = isRenegotiation,
                      )
                    )
                  }

                  override fun onSetFailure(error: String?) {
                    emitEvent(WebRtcEvent.Error("فشل ضبط الوصف المحلي: $error"))
                  }
                },
                tunedSdp,
              )
            }
          }

          override fun onCreateFailure(error: String?) {
            emitEvent(WebRtcEvent.Error("فشل إنشاء عرض الاتصال: $error"))
          }
        },
        constraints,
      )
    }
  }

  fun handleRemoteOfferAndCreateAnswer(
    sdpString: String,
    candidates: List<IceCandidate> = emptyList(),
    isRenegotiation: Boolean = false,
    peerKey: String = DEFAULT_PEER_KEY,
  ) {
    if (sdpString.isBlank()) return
    val slot = getOrCreateSlot(peerKey)
    val pc = ensurePeerConnection(slot.peerKey) ?: return
    if (runCatching { pc.signalingState() == PeerConnection.SignalingState.CLOSED }.getOrDefault(true)) return
    if (!isRenegotiation) {
      slot.isLocalOfferer = false
      slot.renegotiatedOnIceConnect = false
      slot.gatheredCandidates.clear()
    }

    val applyOfferBlock = {
      if (runCatching { pc.signalingState() != PeerConnection.SignalingState.CLOSED }.getOrDefault(false)) {
        val remoteDesc = SessionDescription(SessionDescription.Type.OFFER, sdpString)
        runCatching {
          pc.setRemoteDescription(
            object : SimpleSdpObserver() {
              override fun onSetSuccess() {
                if (runCatching { pc.signalingState() == PeerConnection.SignalingState.CLOSED }.getOrDefault(true)) return
                slot.hasRemoteDescription = true
                flushPendingCandidates(slot, pc)
                candidates.forEach { cand -> runCatching { pc.addIceCandidate(cand) } }

                val negotiatedAudio = safeGetTransceivers(pc).firstOrNull { t ->
                  runCatching {
                    t.mediaType == MediaStreamTrack.MediaType.MEDIA_TYPE_AUDIO && !t.mid.isNullOrEmpty()
                  }.getOrDefault(false)
                }
                if (negotiatedAudio != null) {
                  runCatching {
                    localAudioTrack?.let { audioTrack ->
                      negotiatedAudio.sender.setTrack(audioTrack, false)
                    }
                    negotiatedAudio.direction = RtpTransceiver.RtpTransceiverDirection.SEND_RECV
                    slot.audioSender = negotiatedAudio.sender
                    prioritizeAudioSender(slot.audioSender, currentAdaptiveProfile.audioPrioritized)
                  }
                }
                val negotiatedVideo = safeGetTransceivers(pc).firstOrNull { t ->
                  runCatching {
                    t.mediaType == MediaStreamTrack.MediaType.MEDIA_TYPE_VIDEO && !t.mid.isNullOrEmpty()
                  }.getOrDefault(false)
                }
                if (negotiatedVideo != null) {
                  runCatching {
                    localVideoTrack?.let { videoTrack ->
                      negotiatedVideo.sender.setTrack(videoTrack, false)
                    }
                    negotiatedVideo.direction = RtpTransceiver.RtpTransceiverDirection.SEND_RECV
                    slot.videoSender = negotiatedVideo.sender
                    applyVideoQualityToSender(slot.videoSender, currentVideoQuality, currentAdaptiveProfile)
                  }
                }

                val constraints = MediaConstraints().apply {
                  mandatory.add(MediaConstraints.KeyValuePair("OfferToReceiveAudio", "true"))
                  mandatory.add(MediaConstraints.KeyValuePair("OfferToReceiveVideo", "true"))
                }
                runCatching {
                  pc.createAnswer(
                    object : SimpleSdpObserver() {
                      override fun onCreateSuccess(answerSdp: SessionDescription) {
                        if (runCatching { pc.signalingState() == PeerConnection.SignalingState.CLOSED }.getOrDefault(true)) return
                        val tunedAnswer = SessionDescription(
                          answerSdp.type,
                          OpusSdpOptimizer.tuneSdpForVoicePriority(answerSdp.description),
                        )
                        runCatching {
                          pc.setLocalDescription(
                            object : SimpleSdpObserver() {
                              override fun onSetSuccess() {
                                syncSlotRemoteTracks(slot)
                                val cands = synchronized(slot.gatheredCandidates) { slot.gatheredCandidates.toList() }
                                emitEvent(
                                  WebRtcEvent.LocalDescriptionReady(
                                    peerKey = slot.peerKey,
                                    description = tunedAnswer,
                                    candidates = cands,
                                    isRenegotiation = isRenegotiation,
                                  )
                                )
                              }

                              override fun onSetFailure(error: String?) {
                                emitEvent(WebRtcEvent.Error("فشل ضبط إجابة الاتصال: $error"))
                              }
                            },
                            tunedAnswer,
                          )
                        }
                      }

                      override fun onCreateFailure(error: String?) {
                        emitEvent(WebRtcEvent.Error("فشل إنشاء إجابة الاتصال: $error"))
                      }
                    },
                    constraints,
                  )
                }
              }

              override fun onSetFailure(error: String?) {
                emitEvent(WebRtcEvent.Error("تعذر قبول عرض الاتصال: $error"))
              }
            },
            remoteDesc,
          )
        }
      }
    }

    if (runCatching { pc.signalingState() == PeerConnection.SignalingState.HAVE_LOCAL_OFFER }.getOrDefault(false)) {
      runCatching {
        pc.setLocalDescription(
          object : SimpleSdpObserver() {
            override fun onSetSuccess() {
              applyOfferBlock()
            }

            override fun onSetFailure(error: String?) {
              applyOfferBlock()
            }
          },
          SessionDescription(SessionDescription.Type.ROLLBACK, ""),
        )
      }.onFailure {
        applyOfferBlock()
      }
    } else {
      applyOfferBlock()
    }
  }

  fun applyRemoteAnswer(
    sdpString: String,
    candidates: List<IceCandidate> = emptyList(),
    peerKey: String = DEFAULT_PEER_KEY,
  ) {
    if (sdpString.isBlank()) return
    val slot = findBestSlot(peerKey) ?: run {
      emitEvent(WebRtcEvent.Error("يرجى إنشاء عرض الاتصال أولاً قبل تطبيق الإجابة"))
      return
    }
    val pc = slot.peerConnection ?: run {
      emitEvent(WebRtcEvent.Error("يرجى إنشاء عرض الاتصال أولاً قبل تطبيق الإجابة"))
      return
    }
    val sigState = runCatching { pc.signalingState() }.getOrNull()
    if (sigState == null || sigState == PeerConnection.SignalingState.CLOSED) return
    if (sigState != PeerConnection.SignalingState.HAVE_LOCAL_OFFER) return
    val remoteDesc = SessionDescription(SessionDescription.Type.ANSWER, sdpString)
    runCatching {
      pc.setRemoteDescription(
        object : SimpleSdpObserver() {
          override fun onSetSuccess() {
            if (runCatching { pc.signalingState() == PeerConnection.SignalingState.CLOSED }.getOrDefault(true)) return
            slot.hasRemoteDescription = true
            flushPendingCandidates(slot, pc)
            candidates.forEach { cand -> runCatching { pc.addIceCandidate(cand) } }
            syncSlotRemoteTracks(slot)
          }

          override fun onSetFailure(error: String?) {
            emitEvent(WebRtcEvent.Error("تعذر تطبيق إجابة الاتصال: $error"))
          }
        },
        remoteDesc,
      )
    }
  }

  fun addRemoteIceCandidate(candidate: IceCandidate, peerKey: String = DEFAULT_PEER_KEY) {
    val slot = getOrCreateSlot(peerKey)
    val pc = slot.peerConnection
    if (pc != null &&
      slot.hasRemoteDescription &&
      runCatching { pc.signalingState() != PeerConnection.SignalingState.CLOSED }.getOrDefault(false)
    ) {
      runCatching { pc.addIceCandidate(candidate) }
    } else {
      slot.pendingRemoteCandidates.add(candidate)
    }
  }

  private fun flushPendingCandidates(slot: PeerSessionSlot, pc: PeerConnection) {
    val pending = synchronized(slot.pendingRemoteCandidates) {
      if (slot.pendingRemoteCandidates.isEmpty()) emptyList()
      else slot.pendingRemoteCandidates.toList().also { slot.pendingRemoteCandidates.clear() }
    }
    pending.forEach { cand -> runCatching { pc.addIceCandidate(cand) } }
  }

  private fun openDataChannels(): List<DataChannel> = synchronized(sessionLock) {
    peerSessions.values
      .filter { !it.heartbeatTimedOut }
      .mapNotNull { it.dataChannel }
      .filter { runCatching { it.state() == DataChannel.State.OPEN }.getOrDefault(false) }
  }

  private fun resolveTargetDataChannels(targetPeerKey: String?): List<DataChannel> = synchronized(sessionLock) {
    if (!targetPeerKey.isNullOrBlank()) {
      val slot = findBestSlot(targetPeerKey)
      val dc = slot?.dataChannel
      if (slot != null &&
        !slot.heartbeatTimedOut &&
        dc != null &&
        runCatching { dc.state() == DataChannel.State.OPEN }.getOrDefault(false)
      ) {
        listOf(dc)
      } else {
        emptyList()
      }
    } else {
      peerSessions.values
        .filter { !it.heartbeatTimedOut }
        .mapNotNull { it.dataChannel }
        .filter { runCatching { it.state() == DataChannel.State.OPEN }.getOrDefault(false) }
    }
  }

  fun isDataChannelOpenForTarget(targetPeerKey: String? = null): Boolean =
    resolveTargetDataChannels(targetPeerKey).isNotEmpty()

  private fun openAttachmentInputStream(pathOrUri: String): InputStream? {
    val clean = pathOrUri.trim()
    if (clean.isBlank()) return null
    return runCatching {
      if (clean.startsWith("content://") || clean.startsWith("file://")) {
        appContext.contentResolver.openInputStream(Uri.parse(clean))
      } else {
        val file = File(clean)
        if (file.exists() && file.isFile && file.length() > 0L) file.inputStream() else null
      }
    }.getOrNull()
  }

  private fun resolveAttachmentSizeBytes(pathOrUri: String, declaredSizeBytes: Long): Long {
    val clean = pathOrUri.trim()
    if (clean.isBlank()) return declaredSizeBytes
    if (!clean.startsWith("content://") && !clean.startsWith("file://")) {
      val file = File(clean)
      if (file.exists() && file.isFile && file.length() > 0L) {
        return file.length()
      }
    } else if (declaredSizeBytes <= 0L) {
      runCatching {
        appContext.contentResolver.openAssetFileDescriptor(Uri.parse(clean), "r")?.use { afd ->
          if (afd.length > 0L) return afd.length
        }
      }
    }
    return declaredSizeBytes
  }

  private suspend fun sendPayloadWithBackpressureRetry(
    dc: DataChannel,
    payloadBytes: ByteArray,
  ): Boolean {
    var attempts = 0
    while (currentCoroutineContext().isActive && attempts < 200) {
      val ready = awaitDataChannelBufferBelowThreshold(
        isChannelOpen = { runCatching { dc.state() == DataChannel.State.OPEN }.getOrDefault(false) },
        bufferedAmountProvider = { runCatching { dc.bufferedAmount() }.getOrDefault(Long.MAX_VALUE) },
        thresholdBytes = MAX_BUFFERED_AMOUNT_BYTES,
        pollDelayMs = BUFFER_POLL_DELAY_MS,
      )
      if (!ready) return false
      val sent = runCatching {
        dc.send(DataChannel.Buffer(ByteBuffer.wrap(payloadBytes), false))
      }.getOrDefault(false)
      if (sent) return true
      delay(BUFFER_POLL_DELAY_MS)
      attempts++
    }
    return false
  }

  private suspend fun streamChunksOverDataChannels(
    inputStream: InputStream,
    targetChannels: List<DataChannel>,
    messageId: String,
    conversationId: String,
    senderId: String,
    senderName: String,
    fileId: String,
    fileName: String,
    mimeType: String,
    totalSizeBytes: Long,
    isVoiceNote: Boolean,
    durationSeconds: Long,
    timestampMillis: Long,
    isViewOnce: Boolean,
  ): Boolean {
    if (totalSizeBytes <= 0L || totalSizeBytes > InboundPayloadSanitizer.MAX_FILE_BYTES) {
      return false
    }
    var chunkBuf: ByteArray? = ByteArray(FILE_CHUNK_SIZE_BYTES)
    var lastEmittedProgress = 0f
    var lastProgressEmitAtMs = System.currentTimeMillis()
    _fileTransferProgress.update { it + (fileId to 0f) }
    try {
      val readBuffer = chunkBuf!!
      val totalChunks = ((totalSizeBytes + FILE_CHUNK_SIZE_BYTES - 1L) / FILE_CHUNK_SIZE_BYTES)
        .toInt()
        .coerceIn(1, MAX_FILE_CHUNKS)
      for (index in 0 until totalChunks) {
        if (!currentCoroutineContext().isActive) return false
        var offset = 0
        while (offset < FILE_CHUNK_SIZE_BYTES) {
          val read = inputStream.read(readBuffer, offset, FILE_CHUNK_SIZE_BYTES - offset)
          if (read <= 0) break
          offset += read
        }
        if (offset <= 0 && index > 0) break
        val slice = if (offset == FILE_CHUNK_SIZE_BYTES) readBuffer else readBuffer.copyOf(offset)
        val b64 = Base64.encodeToString(slice, Base64.NO_WRAP)
        val chunkJson = JSONObject().apply {
          put("kind", "file_chunk")
          put("messageId", messageId)
          put("conversationId", conversationId)
          put("senderId", senderId)
          put("senderName", senderName)
          put("fileId", fileId)
          put("fileName", fileName)
          put("mimeType", mimeType)
          put("sizeBytes", totalSizeBytes)
          put("isVoiceNote", isVoiceNote)
          put("durationSeconds", durationSeconds)
          put("ts", timestampMillis)
          put("chunkIndex", index)
          put("totalChunks", totalChunks)
          put("data", b64)
          if (isViewOnce) put("isViewOnce", true)
        }
        val payloadBytes = chunkJson.toString().toByteArray(Charsets.UTF_8)
        var sentAny = false
        for (dc in targetChannels) {
          if (sendPayloadWithBackpressureRetry(dc, payloadBytes)) {
            sentAny = true
          }
        }
        if (!sentAny) return false
        val progress = ((index + 1).toFloat() / totalChunks.toFloat()).coerceIn(0f, 1f)
        val nowMs = System.currentTimeMillis()
        if (FileTransferProgressThrottle.shouldEmit(progress, lastEmittedProgress, nowMs, lastProgressEmitAtMs)) {
          lastEmittedProgress = progress
          lastProgressEmitAtMs = nowMs
          _fileTransferProgress.update { it + (fileId to progress) }
        }
      }
      return true
    } finally {
      _fileTransferProgress.update { it - fileId }
      chunkBuf?.fill(0)
      chunkBuf = null
      runCatching { inputStream.close() }
    }
  }

  fun sendChatMessage(
    id: String,
    conversationId: String,
    senderId: String,
    senderName: String,
    subscriberId: String,
    text: String,
    timestampMillis: Long,
    replyToId: String? = null,
    replyToSender: String? = null,
    replyToPreview: String? = null,
    targetPeerKey: String? = null,
  ): Boolean {
    val payload = JSONObject().apply {
      put("kind", "chat")
      put("id", id)
      put("conversationId", conversationId)
      put("senderId", senderId)
      put("sender", senderName)
      put("subscriberId", subscriberId)
      put("text", text)
      put("ts", timestampMillis)
      if (!replyToId.isNullOrBlank()) put("replyToId", replyToId)
      if (!replyToSender.isNullOrBlank()) put("replyToSender", replyToSender)
      if (!replyToPreview.isNullOrBlank()) put("replyToPreview", replyToPreview)
    }
    return if (!targetPeerKey.isNullOrBlank()) {
      val slot = findBestSlot(targetPeerKey)
      sendControlMessageToSlotBoolean(slot, payload)
    } else {
      broadcastControlMessageBoolean(payload)
    }
  }

  suspend fun sendFileOverDataChannelWithOutcome(
    messageId: String,
    conversationId: String,
    senderId: String,
    senderName: String,
    fileId: String,
    fileName: String,
    mimeType: String,
    sizeBytes: Long,
    localPathOrUri: String,
    isVoiceNote: Boolean,
    durationSeconds: Long,
    timestampMillis: Long,
    targetPeerKey: String? = null,
    isViewOnce: Boolean = false,
    timeoutMs: Long = FILE_SEND_TIMEOUT_MS,
  ): FileTransferOutcome = withContext(Dispatchers.IO) {
    val targetChannels = resolveTargetDataChannels(targetPeerKey)
    if (targetChannels.isEmpty()) {
      Log.w("WebRtcEngine", "sendFileOverDataChannel aborted: DataChannel is not OPEN for target=$targetPeerKey")
      return@withContext FileTransferOutcome.CHANNEL_NOT_OPEN
    }
    val resolvedSize = resolveAttachmentSizeBytes(localPathOrUri, sizeBytes)
    if (resolvedSize <= 0L || resolvedSize > InboundPayloadSanitizer.MAX_FILE_BYTES) {
      return@withContext FileTransferOutcome.FAILED_INTERNAL_OR_SIZE
    }
    activeOutboundTransfers.incrementAndGet()
    try {
      val stream = openAttachmentInputStream(localPathOrUri)
        ?: return@withContext FileTransferOutcome.FAILED_INTERNAL_OR_SIZE
      val completed = withTimeoutOrNull(timeoutMs) {
        stream.use { input ->
          streamChunksOverDataChannels(
            inputStream = input,
            targetChannels = targetChannels,
            messageId = messageId,
            conversationId = conversationId,
            senderId = senderId,
            senderName = senderName,
            fileId = fileId,
            fileName = fileName,
            mimeType = mimeType,
            totalSizeBytes = resolvedSize,
            isVoiceNote = isVoiceNote,
            durationSeconds = durationSeconds,
            timestampMillis = timestampMillis,
            isViewOnce = isViewOnce,
          )
        }
      }
      when {
        completed == true -> FileTransferOutcome.SENT
        resolveTargetDataChannels(targetPeerKey).isEmpty() -> FileTransferOutcome.CHANNEL_NOT_OPEN
        else -> FileTransferOutcome.FAILED_INTERNAL_OR_SIZE
      }
    } finally {
      activeOutboundTransfers.decrementAndGet()
    }
  }

  suspend fun sendFileOverDataChannel(
    messageId: String,
    conversationId: String,
    senderId: String,
    senderName: String,
    fileId: String,
    fileName: String,
    mimeType: String,
    sizeBytes: Long,
    localPathOrUri: String,
    isVoiceNote: Boolean,
    durationSeconds: Long,
    timestampMillis: Long,
    targetPeerKey: String? = null,
    isViewOnce: Boolean = false,
    timeoutMs: Long = FILE_SEND_TIMEOUT_MS,
  ): Boolean = sendFileOverDataChannelWithOutcome(
    messageId = messageId,
    conversationId = conversationId,
    senderId = senderId,
    senderName = senderName,
    fileId = fileId,
    fileName = fileName,
    mimeType = mimeType,
    sizeBytes = sizeBytes,
    localPathOrUri = localPathOrUri,
    isVoiceNote = isVoiceNote,
    durationSeconds = durationSeconds,
    timestampMillis = timestampMillis,
    targetPeerKey = targetPeerKey,
    isViewOnce = isViewOnce,
    timeoutMs = timeoutMs,
  ) == FileTransferOutcome.SENT

  suspend fun sendFileOverDataChannel(
    messageId: String,
    conversationId: String,
    senderId: String,
    senderName: String,
    fileId: String,
    fileName: String,
    mimeType: String,
    bytes: ByteArray,
    isVoiceNote: Boolean,
    durationSeconds: Long,
    timestampMillis: Long,
    targetPeerKey: String? = null,
    isViewOnce: Boolean = false,
    timeoutMs: Long = FILE_SEND_TIMEOUT_MS,
  ): Boolean = withContext(Dispatchers.IO) {
    val targetChannels = resolveTargetDataChannels(targetPeerKey)
    if (targetChannels.isEmpty() || bytes.isEmpty()) {
      return@withContext false
    }
    activeOutboundTransfers.incrementAndGet()
    try {
      val completed = withTimeoutOrNull(timeoutMs) {
        ByteArrayInputStream(bytes).use { input ->
          streamChunksOverDataChannels(
            inputStream = input,
            targetChannels = targetChannels,
            messageId = messageId,
            conversationId = conversationId,
            senderId = senderId,
            senderName = senderName,
            fileId = fileId,
            fileName = fileName,
            mimeType = mimeType,
            totalSizeBytes = bytes.size.toLong(),
            isVoiceNote = isVoiceNote,
            durationSeconds = durationSeconds,
            timestampMillis = timestampMillis,
            isViewOnce = isViewOnce,
          )
        }
      }
      completed == true
    } finally {
      activeOutboundTransfers.decrementAndGet()
    }
  }

  fun sendFileMetadataOffer(
    messageId: String,
    conversationId: String,
    senderId: String,
    senderName: String,
    fileId: String,
    fileName: String,
    mimeType: String,
    sizeBytes: Long,
    isVoiceNote: Boolean,
    durationSeconds: Long,
    timestampMillis: Long,
    targetPeerKey: String? = null,
    isViewOnce: Boolean = false,
  ): Boolean {
    val metaJson = JSONObject().apply {
      put("kind", "file_meta")
      put("messageId", messageId)
      put("conversationId", conversationId)
      put("senderId", senderId)
      put("senderName", senderName)
      put("fileId", fileId)
      put("fileName", fileName)
      put("mimeType", mimeType)
      put("sizeBytes", sizeBytes)
      put("isVoiceNote", isVoiceNote)
      put("durationSeconds", durationSeconds)
      put("ts", timestampMillis)
      if (isViewOnce) put("isViewOnce", true)
    }
    return if (!targetPeerKey.isNullOrBlank()) {
      val slot = findBestSlot(targetPeerKey)
      sendControlMessageToSlotBoolean(slot, metaJson)
    } else {
      broadcastControlMessageBoolean(metaJson)
    }
  }

  fun requestFileDownload(fileId: String, senderPeerId: String = ""): Boolean {
    if (fileId.isBlank()) return false
    if (approvedDownloadFileIds.size >= MAX_TRACKED_FILE_IDS) {
      approvedDownloadFileIds.clear()
    }
    approvedDownloadFileIds.add(fileId)
    val buffered = deferredFileChunks.remove(fileId)
    deferredBufferCreatedAtMs.remove(fileId)
    if (!buffered.isNullOrEmpty()) {
      processingScope.launch(inboundMessageDispatcher) {
        val snapshot = synchronized(buffered) { buffered.toList().also { buffered.clear() } }
        snapshot.forEach { chunkJson ->
          processApprovedFileChunk(chunkJson)
        }
      }
      return true
    }
    val payload = JSONObject().apply {
      put("kind", "ctrl")
      put("action", "file_request")
      put("fileId", fileId)
      if (senderPeerId.isNotBlank()) put("targetPeerId", senderPeerId)
    }
    if (senderPeerId.isNotBlank()) {
      val slot = peerSessions[normalizePeerKey(senderPeerId)] ?: peerSessions[senderPeerId]
      if (sendControlMessageToSlotBoolean(slot, payload)) return true
    }
    broadcastControlMessage(payload)
    return openDataChannels().isNotEmpty()
  }

  fun sendReaction(
    conversationId: String,
    messageId: String,
    emoji: String,
    reactorId: String,
    action: String = "",
    eventId: String = "",
    targetPeerKey: String? = null,
  ): Boolean {
    val payload = JSONObject().apply {
      put("kind", "ctrl")
      put("action", "reaction")
      put("conversationId", conversationId)
      put("messageId", messageId)
      put("emoji", emoji)
      put("reactorId", reactorId)
      if (action.isNotBlank()) put("reactionAction", action)
      if (eventId.isNotBlank()) put("eventId", eventId)
    }
    return if (!targetPeerKey.isNullOrBlank()) {
      val slot = synchronized(sessionLock) {
        peerSessions[normalizePeerKey(targetPeerKey)] ?: peerSessions[targetPeerKey]
      }
      sendControlMessageToSlotBoolean(slot, payload)
    } else {
      broadcastControlMessageBoolean(payload)
    }
  }

  fun sendTypingStatus(
    conversationId: String,
    senderId: String,
    isTyping: Boolean,
    targetPeerKey: String? = null,
  ): Boolean {
    val payload = JSONObject().apply {
      put("kind", "ctrl")
      put("action", "typing")
      put("conversationId", conversationId)
      put("senderId", senderId)
      put("isTyping", isTyping)
    }
    return if (!targetPeerKey.isNullOrBlank()) {
      val slot = synchronized(sessionLock) {
        peerSessions[normalizePeerKey(targetPeerKey)] ?: peerSessions[targetPeerKey]
      }
      sendControlMessageToSlotBoolean(slot, payload)
    } else {
      broadcastControlMessageBoolean(payload)
    }
  }

  fun sendPinMessage(
    conversationId: String,
    messageId: String,
    isPinned: Boolean,
    senderId: String,
    targetPeerKey: String? = null,
  ): Boolean {
    val payload = JSONObject().apply {
      put("kind", "ctrl")
      put("action", "pin_message")
      put("conversationId", conversationId)
      put("messageId", messageId)
      put("isPinned", isPinned)
      put("senderId", senderId)
    }
    return if (!targetPeerKey.isNullOrBlank()) {
      val slot = synchronized(sessionLock) {
        peerSessions[normalizePeerKey(targetPeerKey)] ?: peerSessions[targetPeerKey]
      }
      sendControlMessageToSlotBoolean(slot, payload)
    } else {
      broadcastControlMessageBoolean(payload)
    }
  }

  fun sendEditMessage(
    conversationId: String,
    messageId: String,
    newText: String,
    senderId: String,
    targetPeerKey: String? = null,
  ): Boolean {
    val payload = JSONObject().apply {
      put("kind", "ctrl")
      put("action", "edit_message")
      put("conversationId", conversationId)
      put("messageId", messageId)
      put("newText", newText)
      put("senderId", senderId)
    }
    return if (!targetPeerKey.isNullOrBlank()) {
      val slot = synchronized(sessionLock) {
        peerSessions[normalizePeerKey(targetPeerKey)] ?: peerSessions[targetPeerKey]
      }
      sendControlMessageToSlotBoolean(slot, payload)
    } else {
      broadcastControlMessageBoolean(payload)
    }
  }

  fun sendDeleteMessage(
    conversationId: String,
    messageId: String,
    senderId: String,
    targetPeerKey: String? = null,
  ): Boolean {
    val payload = JSONObject().apply {
      put("kind", "ctrl")
      put("action", "delete_message")
      put("conversationId", conversationId)
      put("messageId", messageId)
      put("senderId", senderId)
    }
    return if (!targetPeerKey.isNullOrBlank()) {
      val slot = synchronized(sessionLock) {
        peerSessions[normalizePeerKey(targetPeerKey)] ?: peerSessions[targetPeerKey]
      }
      sendControlMessageToSlotBoolean(slot, payload)
    } else {
      broadcastControlMessageBoolean(payload)
    }
  }

  fun sendDisappearingTimer(
    conversationId: String,
    durationMillis: Long,
    senderId: String,
    targetPeerKey: String? = null,
  ): Boolean {
    val payload = JSONObject().apply {
      put("kind", "ctrl")
      put("action", "disappearing_timer")
      put("conversationId", conversationId)
      put("durationMillis", durationMillis.coerceAtLeast(0L))
      put("senderId", senderId)
    }
    return if (!targetPeerKey.isNullOrBlank()) {
      val slot = synchronized(sessionLock) {
        peerSessions[normalizePeerKey(targetPeerKey)] ?: peerSessions[targetPeerKey]
      }
      sendControlMessageToSlotBoolean(slot, payload)
    } else {
      broadcastControlMessageBoolean(payload)
    }
  }

  fun sendViewOnceOpened(
    conversationId: String,
    messageId: String,
    fileId: String,
    senderId: String,
    targetPeerKey: String? = null,
  ): Boolean {
    val payload = JSONObject().apply {
      put("kind", "ctrl")
      put("action", "view_once_opened")
      put("conversationId", conversationId)
      put("messageId", messageId)
      put("fileId", fileId)
      put("senderId", senderId)
    }
    return if (!targetPeerKey.isNullOrBlank()) {
      val slot = synchronized(sessionLock) {
        peerSessions[normalizePeerKey(targetPeerKey)] ?: peerSessions[targetPeerKey]
      }
      sendControlMessageToSlotBoolean(slot, payload)
    } else {
      broadcastControlMessageBoolean(payload)
    }
  }

  fun sendMessageAck(
    conversationId: String,
    messageId: String,
    isRead: Boolean,
    targetPeerKey: String? = null,
  ) {
    val payload = JSONObject().apply {
      put("kind", "ctrl")
      put("action", "msg_ack")
      put("conversationId", conversationId)
      put("messageId", messageId)
      put("isRead", isRead)
    }
    if (!targetPeerKey.isNullOrBlank()) {
      sendControlMessageToSlotBoolean(peerSessions[targetPeerKey], payload)
    } else {
      broadcastControlMessage(payload)
    }
  }

  fun sendPeerGreeting(peerName: String, peerId: String = "", presence: PresenceStatus = PresenceStatus.ONLINE) {
    scope.launch(Dispatchers.IO) {
      val avatarUri = runCatching { decentralizedRepo.profileImageUriFlow.first() }.getOrDefault("").trim()
      val avatarBase64 = if (avatarUri.isBlank()) {
        cachedAvatarUri = ""
        cachedAvatarBase64 = null
        null
      } else if (avatarUri == cachedAvatarUri && cachedAvatarBase64 != null) {
        cachedAvatarBase64
      } else {
        encodeAvatarUriToBase64(avatarUri)?.also { encoded ->
          cachedAvatarUri = avatarUri
          cachedAvatarBase64 = encoded
        }
      }
      broadcastControlMessage(
        JSONObject().apply {
          put("kind", "ctrl")
          put("action", "peer_info")
          put("peerName", peerName)
          if (peerId.isNotBlank()) put("peerId", peerId)
          put("presence", presence.name)
          if (!avatarBase64.isNullOrBlank()) put("avatarBase64", avatarBase64)
        }
      )
    }
  }

  private fun openAvatarInputStream(uriString: String) = runCatching {
    val uri = Uri.parse(uriString)
    if (uri.scheme.isNullOrBlank()) {
      File(uriString).takeIf { it.exists() && it.isFile }?.inputStream()
    } else {
      appContext.contentResolver.openInputStream(uri)
    }
  }.getOrNull()

  private fun encodeAvatarUriToBase64(uriString: String): String? {
    if (uriString.isBlank()) return null
    var decoded: Bitmap? = null
    var cropped: Bitmap? = null
    var scaled: Bitmap? = null
    return try {
      val bounds = BitmapFactory.Options().apply { inJustDecodeBounds = true }
      openAvatarInputStream(uriString)?.use { stream ->
        BitmapFactory.decodeStream(stream, null, bounds)
      }
      if (bounds.outWidth <= 0 || bounds.outHeight <= 0) return null

      var sampleSize = 1
      while ((bounds.outWidth / sampleSize) >= 200 && (bounds.outHeight / sampleSize) >= 200) {
        sampleSize *= 2
      }
      val decodeOpts = BitmapFactory.Options().apply {
        inSampleSize = sampleSize
        inPreferredConfig = Bitmap.Config.ARGB_8888
      }
      decoded = openAvatarInputStream(uriString)?.use { stream ->
        BitmapFactory.decodeStream(stream, null, decodeOpts)
      } ?: return null

      val squareSize = minOf(decoded.width, decoded.height).coerceAtLeast(1)
      val xOffset = ((decoded.width - squareSize) / 2).coerceAtLeast(0)
      val yOffset = ((decoded.height - squareSize) / 2).coerceAtLeast(0)
      cropped = if (decoded.width == decoded.height) {
        decoded
      } else {
        Bitmap.createBitmap(decoded, xOffset, yOffset, squareSize, squareSize)
      }
      scaled = if (cropped.width == 100 && cropped.height == 100) {
        cropped
      } else {
        Bitmap.createScaledBitmap(cropped, 100, 100, true)
      }

      val out = ByteArrayOutputStream()
      scaled.compress(Bitmap.CompressFormat.JPEG, 75, out)
      if (out.size() > 24 * 1024) {
        out.reset()
        scaled.compress(Bitmap.CompressFormat.JPEG, 50, out)
      }
      val bytes = out.toByteArray()
      if (bytes.isEmpty() || bytes.size > 64 * 1024) {
        null
      } else {
        Base64.encodeToString(bytes, Base64.NO_WRAP)
      }
    } catch (_: Throwable) {
      null
    } finally {
      if (scaled != null && scaled !== cropped && scaled !== decoded) runCatching { scaled.recycle() }
      if (cropped != null && cropped !== decoded) runCatching { cropped.recycle() }
      if (decoded != null) runCatching { decoded.recycle() }
    }
  }

  fun sendCallStateNotice(audioActive: Boolean, videoActive: Boolean) {
    broadcastControlMessage(
      JSONObject().apply {
        put("kind", "ctrl")
        put("action", "call_state")
        put("audioActive", audioActive)
        put("videoActive", videoActive)
      }
    )
  }

  fun sendCallInvite(
    callId: String,
    conversationId: String,
    callerId: String,
    callerName: String,
    groupTitle: String,
    isVideoCall: Boolean,
    targetPeerKey: String? = null,
    participants: List<CallRosterMember> = emptyList(),
    allowBroadcast: Boolean = false,
  ): Boolean {
    val cleanTarget = targetPeerKey?.trim().orEmpty()
    val payload = JSONObject().apply {
      put("kind", "ctrl")
      put("action", "call_invite")
      put("callId", callId)
      put("conversationId", conversationId)
      put("callerId", callerId)
      put("callerName", callerName)
      put("groupTitle", groupTitle)
      put("isVideoCall", isVideoCall)
      if (cleanTarget.isNotBlank() && cleanTarget != DEFAULT_PEER_KEY) {
        put("targetPeerId", cleanTarget)
      }
      if (participants.isNotEmpty()) {
        put("participants", encodeCallRosterArray(participants))
      }
    }
    return if (cleanTarget.isNotBlank()) {
      val slot = peerSessions[normalizePeerKey(cleanTarget)] ?: peerSessions[cleanTarget]
      sendControlMessageToSlotBoolean(slot, payload)
    } else if (allowBroadcast) {
      broadcastControlMessageBoolean(payload)
    } else {
      false
    }
  }

  fun sendCallRoster(
    callId: String,
    conversationId: String,
    fromPeerId: String,
    peerName: String,
    groupTitle: String,
    isVideoCall: Boolean,
    participants: List<CallRosterMember>,
    targetPeerKey: String? = null,
  ): Boolean {
    if (participants.isEmpty()) return false
    val cleanTarget = targetPeerKey?.trim().orEmpty()
    val payload = JSONObject().apply {
      put("kind", "ctrl")
      put("action", "call_roster")
      put("callId", callId)
      put("conversationId", conversationId)
      put("fromPeerId", fromPeerId)
      put("peerName", peerName)
      put("groupTitle", groupTitle)
      put("isVideoCall", isVideoCall)
      put("participants", encodeCallRosterArray(participants))
      if (cleanTarget.isNotBlank() && cleanTarget != DEFAULT_PEER_KEY) {
        put("targetPeerId", cleanTarget)
      }
    }
    return if (cleanTarget.isNotBlank()) {
      val slot = peerSessions[normalizePeerKey(cleanTarget)] ?: peerSessions[cleanTarget]
      sendControlMessageToSlotBoolean(slot, payload)
    } else {
      broadcastControlMessageBoolean(payload)
    }
  }

  fun sendCallAccept(
    callId: String,
    conversationId: String,
    isVideoCall: Boolean,
    targetPeerKey: String? = null,
  ): Boolean {
    val cleanTarget = targetPeerKey?.trim().orEmpty()
    val payload = JSONObject().apply {
      put("kind", "ctrl")
      put("action", "call_accept")
      put("callId", callId)
      put("conversationId", conversationId)
      put("isVideoCall", isVideoCall)
      if (cleanTarget.isNotBlank() && cleanTarget != DEFAULT_PEER_KEY) {
        put("targetPeerId", cleanTarget)
      }
    }
    return if (cleanTarget.isNotBlank()) {
      val slot = peerSessions[normalizePeerKey(cleanTarget)] ?: peerSessions[cleanTarget]
      sendControlMessageToSlotBoolean(slot, payload)
    } else {
      broadcastControlMessageBoolean(payload)
    }
  }

  fun sendCallDecline(
    callId: String,
    conversationId: String,
    reason: String = "declined",
    targetPeerKey: String? = null,
  ): Boolean {
    val cleanTarget = targetPeerKey?.trim().orEmpty()
    val payload = JSONObject().apply {
      put("kind", "ctrl")
      put("action", "call_decline")
      put("callId", callId)
      put("conversationId", conversationId)
      put("reason", reason)
      if (cleanTarget.isNotBlank() && cleanTarget != DEFAULT_PEER_KEY) {
        put("targetPeerId", cleanTarget)
      }
    }
    return if (cleanTarget.isNotBlank()) {
      val slot = peerSessions[normalizePeerKey(cleanTarget)] ?: peerSessions[cleanTarget]
      sendControlMessageToSlotBoolean(slot, payload)
    } else {
      broadcastControlMessageBoolean(payload)
    }
  }

  fun sendCallCancel(
    callId: String,
    conversationId: String,
    reason: String = "cancelled",
    targetPeerKey: String? = null,
  ): Boolean {
    val cleanTarget = targetPeerKey?.trim().orEmpty()
    val payload = JSONObject().apply {
      put("kind", "ctrl")
      put("action", "call_cancel")
      put("callId", callId)
      put("conversationId", conversationId)
      put("reason", reason)
      if (cleanTarget.isNotBlank() && cleanTarget != DEFAULT_PEER_KEY) {
        put("targetPeerId", cleanTarget)
      }
    }
    return if (cleanTarget.isNotBlank()) {
      val slot = peerSessions[normalizePeerKey(cleanTarget)] ?: peerSessions[cleanTarget]
      sendControlMessageToSlotBoolean(slot, payload)
    } else {
      broadcastControlMessageBoolean(payload)
    }
  }

  fun sendPeerLeftGroupCall(peerKey: String): Boolean {
    val cleanTarget = peerKey.trim()
    if (cleanTarget.isBlank()) return false
    val payload = JSONObject().apply {
      put("kind", "ctrl")
      put("action", "peer_left_group")
      if (localPeerId.isNotBlank()) {
        put("fromPeerId", localPeerId)
      }
      if (cleanTarget != DEFAULT_PEER_KEY) {
        put("targetPeerId", cleanTarget)
      }
    }
    val slot = synchronized(sessionLock) {
      peerSessions[normalizePeerKey(cleanTarget)] ?: peerSessions[cleanTarget]
    }
    return sendControlMessageToSlotBoolean(slot, payload)
  }

  private fun sendControlMessageToSlot(slot: PeerSessionSlot, json: JSONObject) {
    sendControlMessageToSlotBoolean(slot, json)
  }

  private fun sendControlMessageToSlotBoolean(slot: PeerSessionSlot?, json: JSONObject): Boolean {
    val dc = slot?.dataChannel ?: return false
    return runCatching {
      if (dc.state() != DataChannel.State.OPEN) return false
      val bytes = json.toString().toByteArray(Charsets.UTF_8)
      dc.send(DataChannel.Buffer(ByteBuffer.wrap(bytes), false))
    }.getOrDefault(false)
  }

  private fun broadcastControlMessage(json: JSONObject) {
    broadcastControlMessageBoolean(json)
  }

  private fun broadcastControlMessageBoolean(json: JSONObject): Boolean {
    val bytes = json.toString().toByteArray(Charsets.UTF_8)
    var sent = false
    openDataChannels().forEach { dc ->
      runCatching {
        if (dc.state() == DataChannel.State.OPEN && dc.send(DataChannel.Buffer(ByteBuffer.wrap(bytes), false))) {
          sent = true
        }
      }
    }
    return sent
  }

  private fun startDataChannelHeartbeatIfNeeded() {
    synchronized(heartbeatLock) {
      if (dcHeartbeatJob?.isActive == true) return
      dcHeartbeatJob = processingScope.launch {
        while (isActive) {
          delay(DC_HEARTBEAT_INTERVAL_MS)
          val slots = synchronized(sessionLock) { peerSessions.values.toList() }
          val openSlots = slots.filter { slot ->
            runCatching { slot.dataChannel?.state() == DataChannel.State.OPEN }.getOrDefault(false)
          }
          if (openSlots.isEmpty()) {
            break
          }
          val now = System.currentTimeMillis()
          var mediaChanged = false
          openSlots.forEach { slot ->
            val dc = slot.dataChannel ?: return@forEach
            if (slot.lastPeerActivityAtMs == 0L) {
              slot.lastPeerActivityAtMs = now
            }
            if (!slot.heartbeatTimedOut &&
              DataChannelHeartbeatPolicy.isTimedOut(now, slot.lastPeerActivityAtMs, DC_HEARTBEAT_TIMEOUT_MS)
            ) {
              slot.heartbeatTimedOut = true
              mediaChanged = true
              emitEvent(WebRtcEvent.PeerHeartbeatTimedOut(slot.peerKey))
            } else {
              val pingPayload = JSONObject().apply {
                put("kind", "ctrl")
                put("action", "dc_ping")
                put("ts", now)
              }
              val sent = runCatching {
                if (dc.state() != DataChannel.State.OPEN) {
                  false
                } else {
                  val bytes = pingPayload.toString().toByteArray(Charsets.UTF_8)
                  dc.send(DataChannel.Buffer(ByteBuffer.wrap(bytes), false))
                }
              }.getOrDefault(false)
              slot.lastHeartbeatSentAtMs = now
              if (!sent && !slot.heartbeatTimedOut) {
                slot.heartbeatTimedOut = true
                mediaChanged = true
                emitEvent(WebRtcEvent.PeerHeartbeatTimedOut(slot.peerKey))
              }
            }
          }
          if (mediaChanged) {
            publishAggregateMediaState()
          }
        }
        synchronized(heartbeatLock) {
          dcHeartbeatJob = null
        }
      }
    }
  }

  private fun stopDataChannelHeartbeat() {
    synchronized(heartbeatLock) {
      dcHeartbeatJob?.cancel()
      dcHeartbeatJob = null
    }
  }

  private fun attachDataChannel(slot: PeerSessionSlot, channel: DataChannel) {
    val previous = slot.dataChannel
    if (previous != null && previous !== channel) {
      runCatching { previous.unregisterObserver() }
      runCatching { previous.close() }
      runCatching { previous.dispose() }
    }
    slot.dataChannel = channel
    runCatching {
      channel.registerObserver(
        object : DataChannel.Observer {
          override fun onBufferedAmountChange(previousAmount: Long) = Unit

          override fun onStateChange() {
            val isOpen = runCatching { channel.state() == DataChannel.State.OPEN }.getOrDefault(false)
            if (isOpen) {
              slot.lastPeerActivityAtMs = System.currentTimeMillis()
              slot.heartbeatTimedOut = false
              startDataChannelHeartbeatIfNeeded()
            } else {
              val hasAnyOpen = synchronized(sessionLock) {
                peerSessions.values.any {
                  runCatching { it.dataChannel?.state() == DataChannel.State.OPEN }.getOrDefault(false)
                }
              }
              if (!hasAnyOpen) {
                stopDataChannelHeartbeat()
              }
            }
            publishAggregateMediaState()
            emitEvent(WebRtcEvent.DataChannelStateChanged(slot.peerKey, isOpen))
          }

          override fun onMessage(buffer: DataChannel.Buffer) {
            runCatching {
              val remaining = buffer.data.remaining()
              if (remaining <= 0 || remaining > MAX_DATA_CHANNEL_MESSAGE_BYTES) return
              val bytes = ByteArray(remaining)
              buffer.data.get(bytes)
              slot.lastPeerActivityAtMs = System.currentTimeMillis()
              val recoveredFromTimeout = slot.heartbeatTimedOut
              if (recoveredFromTimeout) {
                slot.heartbeatTimedOut = false
                publishAggregateMediaState()
                emitEvent(WebRtcEvent.DataChannelStateChanged(slot.peerKey, true))
              }
              processingScope.launch(inboundMessageDispatcher) {
                runCatching {
                  val raw = bytes.toString(Charsets.UTF_8)
                  handleInboundDataChannelMessage(slot, raw)
                }
              }
            }
          }
        }
      )
    }
    if (runCatching { channel.state() == DataChannel.State.OPEN }.getOrDefault(false)) {
      slot.lastPeerActivityAtMs = System.currentTimeMillis()
      slot.heartbeatTimedOut = false
      startDataChannelHeartbeatIfNeeded()
      publishAggregateMediaState()
      emitEvent(WebRtcEvent.DataChannelStateChanged(slot.peerKey, true))
    }
  }

  private fun handleInboundDataChannelMessage(slot: PeerSessionSlot, raw: String) {
    val parsed = runCatching { JSONObject(raw) }.getOrNull()
    if (parsed == null) {
      emitEvent(
        WebRtcEvent.ChatMessageReceived(
          id = UUID.randomUUID().toString(),
          conversationId = "",
          senderId = slot.peerKey,
          senderName = "الطرف الآخر",
          subscriberId = "P2P",
          text = raw,
          timestampMillis = System.currentTimeMillis(),
          replyToId = null,
          replyToSender = null,
          replyToPreview = null,
        )
      )
      return
    }
    val targetPeerId = parsed.safeString("targetPeerId", "").trim()
    if (localPeerId.isNotBlank() && targetPeerId.isNotBlank() && !targetPeerId.equals(localPeerId, ignoreCase = true)) {
      return
    }

    when (parsed.safeString("kind")) {
      "ctrl" -> {
        when (parsed.safeString("action")) {
          "renegotiate_offer" -> {
            val sdp = parsed.safeString("sdp")
            if (sdp.isNotEmpty()) {
              scope.launch {
                handleRemoteOfferAndCreateAnswer(sdpString = sdp, isRenegotiation = true, peerKey = slot.peerKey)
              }
            }
          }
          "renegotiate_answer" -> {
            val sdp = parsed.safeString("sdp")
            if (sdp.isNotEmpty()) {
              scope.launch { applyRemoteAnswer(sdpString = sdp, peerKey = slot.peerKey) }
            }
          }
          "ice" -> {
            val cand = parsed.safeString("candidate")
            val mLine = parsed.safeInt("sdpMLineIndex", 0)
            if (cand.isNotEmpty() && mLine >= 0) {
              addRemoteIceCandidate(
                IceCandidate(
                  parsed.safeString("sdpMid", "0"),
                  mLine,
                  cand,
                ),
                peerKey = slot.peerKey,
              )
            }
          }
          "peer_info" -> {
            val name = parsed.safeString("peerName").take(80)
            val pid = parsed.safeString("peerId", "")
            val pres = runCatching {
              PresenceStatus.valueOf(parsed.safeString("presence", PresenceStatus.ONLINE.name))
            }.getOrDefault(PresenceStatus.ONLINE)
            val avatarB64 = parsed.safeString("avatarBase64").trim().takeIf {
              it.isNotEmpty() && it.length <= 128 * 1024
            }
            if (name.isNotEmpty()) {
              emitEvent(WebRtcEvent.RemotePeerInfo(slot.peerKey, name, pid, pres, avatarB64))
            }
          }
          "call_state" -> {
            val audio = parsed.safeBoolean("audioActive", false)
            val video = parsed.safeBoolean("videoActive", false)
            slot.remoteDeclaredVideoActive = video
            if (isCallMediaAllowed) {
              slot.hasRemoteAudio = audio
              slot.hasRemoteVideo = video && slot.remoteVideoTrack != null
              publishAggregateMediaState()
            }
            emitEvent(WebRtcEvent.RemoteCallState(slot.peerKey, audio, video))
          }
          "call_invite" -> {
            emitEvent(
              WebRtcEvent.CallInviteReceived(
                peerKey = slot.peerKey,
                callId = parsed.safeString("callId"),
                conversationId = parsed.safeString("conversationId"),
                callerId = parsed.safeString("callerId"),
                callerName = parsed.safeString("callerName", "الطرف الآخر").take(80),
                groupTitle = parsed.safeString("groupTitle").take(120),
                isVideoCall = parsed.safeBoolean("isVideoCall", false),
                targetPeerId = targetPeerId,
                participants = parseCallRosterArray(parsed.optJSONArray("participants")),
              )
            )
          }
          "call_roster" -> {
            emitEvent(
              WebRtcEvent.CallRosterReceived(
                peerKey = slot.peerKey,
                callId = parsed.safeString("callId"),
                conversationId = parsed.safeString("conversationId"),
                fromPeerId = parsed.safeString("fromPeerId").ifBlank { slot.peerKey },
                peerName = parsed.safeString("peerName", "الطرف الآخر").take(80),
                groupTitle = parsed.safeString("groupTitle").take(120),
                isVideoCall = parsed.safeBoolean("isVideoCall", false),
                targetPeerId = targetPeerId,
                participants = parseCallRosterArray(parsed.optJSONArray("participants")),
              )
            )
          }
          "call_accept" -> {
            emitEvent(
              WebRtcEvent.CallAcceptReceived(
                peerKey = slot.peerKey,
                callId = parsed.safeString("callId"),
                conversationId = parsed.safeString("conversationId"),
                isVideoCall = parsed.safeBoolean("isVideoCall", false),
              )
            )
          }
          "call_decline" -> {
            emitEvent(
              WebRtcEvent.CallDeclineReceived(
                peerKey = slot.peerKey,
                callId = parsed.safeString("callId"),
                conversationId = parsed.safeString("conversationId"),
                reason = parsed.safeString("reason", "declined"),
              )
            )
          }
          "call_cancel" -> {
            emitEvent(
              WebRtcEvent.CallCancelReceived(
                peerKey = slot.peerKey,
                callId = parsed.safeString("callId"),
                conversationId = parsed.safeString("conversationId"),
                reason = parsed.safeString("reason", "cancelled"),
              )
            )
          }
          "peer_left_group" -> {
            val senderPeerKey = parsed.safeString("fromPeerId").trim().ifBlank { slot.peerKey }
            val slotKey = slot.peerKey
            scope.launch {
              resetPeerSession(slotKey)
              if (senderPeerKey.isNotBlank() && !senderPeerKey.equals(slotKey, ignoreCase = true)) {
                resetPeerSession(senderPeerKey)
              }
              emitEvent(WebRtcEvent.RemotePeerLeftGroupCall(senderPeerKey))
            }
          }
          "reaction" -> {
            emitEvent(
              WebRtcEvent.ReactionReceived(
                conversationId = parsed.safeString("conversationId"),
                messageId = parsed.safeString("messageId"),
                emoji = parsed.safeString("emoji"),
                reactorId = parsed.safeString("reactorId").ifBlank { slot.peerKey },
                action = parsed.safeString("reactionAction", ""),
                eventId = parsed.safeString("eventId", ""),
              )
            )
          }
          "typing" -> {
            emitEvent(
              WebRtcEvent.TypingStatusReceived(
                peerKey = slot.peerKey,
                conversationId = parsed.safeString("conversationId"),
                senderId = parsed.safeString("senderId").ifBlank { slot.peerKey },
                isTyping = parsed.safeBoolean("isTyping", false),
              )
            )
          }
          "pin_message" -> {
            emitEvent(
              WebRtcEvent.PinMessageReceived(
                conversationId = parsed.safeString("conversationId"),
                messageId = parsed.safeString("messageId"),
                isPinned = parsed.safeBoolean("isPinned", false),
                senderId = parsed.safeString("senderId").ifBlank { slot.peerKey },
              )
            )
          }
          "edit_message" -> {
            val messageId = parsed.safeString("messageId").trim()
            val newText = parsed.safeString("newText").trim().take(4096)
            if (messageId.isNotEmpty() && newText.isNotEmpty()) {
              emitEvent(
                WebRtcEvent.MessageEdited(
                  conversationId = parsed.safeString("conversationId"),
                  messageId = messageId,
                  newText = newText,
                  senderId = parsed.safeString("senderId").ifBlank { slot.peerKey },
                )
              )
            }
          }
          "delete_message" -> {
            val messageId = parsed.safeString("messageId").trim()
            if (messageId.isNotEmpty()) {
              emitEvent(
                WebRtcEvent.MessageDeleted(
                  conversationId = parsed.safeString("conversationId"),
                  messageId = messageId,
                  senderId = parsed.safeString("senderId").ifBlank { slot.peerKey },
                )
              )
            }
          }
          "disappearing_timer" -> {
            val durationMillis = parsed.safeLong("durationMillis", 0L).coerceAtLeast(0L)
            emitEvent(
              WebRtcEvent.DisappearingTimerChanged(
                conversationId = parsed.safeString("conversationId"),
                durationMillis = durationMillis,
                senderId = parsed.safeString("senderId").ifBlank { slot.peerKey },
              )
            )
          }
          "msg_ack" -> {
            emitEvent(
              WebRtcEvent.MessageAckReceived(
                conversationId = parsed.safeString("conversationId"),
                messageId = parsed.safeString("messageId"),
                isRead = parsed.safeBoolean("isRead", false),
              )
            )
          }
          "file_request" -> {
            val requestedFileId = parsed.safeString("fileId")
            if (requestedFileId.isNotBlank()) {
              emitEvent(
                WebRtcEvent.FileDownloadRequested(
                  fileId = requestedFileId,
                  requesterPeerKey = slot.peerKey,
                )
              )
            }
          }
          "view_once_opened" -> {
            val msgId = parsed.safeString("messageId").trim()
            val openedFileId = parsed.safeString("fileId").trim()
            if (msgId.isNotEmpty() || openedFileId.isNotEmpty()) {
              emitEvent(
                WebRtcEvent.ViewOnceOpenedReceived(
                  conversationId = parsed.safeString("conversationId"),
                  messageId = msgId,
                  fileId = openedFileId,
                  senderId = parsed.safeString("senderId").ifBlank { slot.peerKey },
                )
              )
            }
          }
          "net_quality" -> {
            val levelName = parsed.safeString("level", NetworkQualityLevel.UNKNOWN.name)
            val parsedLevel = runCatching {
              NetworkQualityLevel.valueOf(levelName)
            }.getOrDefault(NetworkQualityLevel.UNKNOWN)
            val rttMs = parsed.safeInt("rttMs", 0).coerceAtLeast(0)
            val lossPct = parsed.safeString("lossPct", "0").toDoubleOrNull()?.coerceAtLeast(0.0) ?: 0.0
            emitEvent(
              WebRtcEvent.RemoteNetworkQualityReceived(
                peerKey = slot.peerKey,
                level = parsedLevel,
                rttMs = rttMs,
                packetLossPercent = lossPct,
              )
            )
          }
          "dc_ping" -> {
            sendControlMessageToSlot(
              slot,
              JSONObject().apply {
                put("kind", "ctrl")
                put("action", "dc_pong")
                put("ts", parsed.safeLong("ts", System.currentTimeMillis()))
              },
            )
          }
          "dc_pong" -> {
            // Activity timestamp & timeout recovery are already updated on message receipt
          }
        }
      }
      "file_meta" -> {
        val fileId = parsed.safeString("fileId").trim().ifBlank { UUID.randomUUID().toString() }
        emitEvent(
          WebRtcEvent.FileMetadataReceived(
            messageId = parsed.safeString("messageId").ifEmpty { UUID.randomUUID().toString() },
            conversationId = parsed.safeString("conversationId"),
            senderId = parsed.safeString("senderId"),
            senderName = parsed.safeString("senderName", "الطرف الآخر").take(80),
            fileId = fileId,
            fileName = InboundPayloadSanitizer.sanitizeFileName(parsed.safeString("fileName", "ملف")),
            mimeType = parsed.safeString("mimeType", "application/octet-stream").take(120),
            sizeBytes = parsed.safeLong("sizeBytes", 0L).coerceAtLeast(0L),
            isVoiceNote = parsed.safeBoolean("isVoiceNote", false),
            durationSeconds = parsed.safeLong("durationSeconds", 0L).coerceAtLeast(0L),
            timestampMillis = parsed.safeLong("ts", System.currentTimeMillis()),
            isViewOnce = parsed.safeBoolean("isViewOnce", false),
          )
        )
      }
      "file_chunk" -> {
        val fileId = parsed.safeString("fileId").trim()
        if (fileId.isBlank()) return
        val totalChunks = parsed.safeInt("totalChunks", 1)
        val chunkIndex = parsed.safeInt("chunkIndex", -1)
        if (totalChunks !in 1..MAX_FILE_CHUNKS || chunkIndex !in 0 until totalChunks) return
        val isVoiceNote = parsed.safeBoolean("isVoiceNote", false)
        if (!isVoiceNote && !approvedDownloadFileIds.contains(fileId)) {
          pruneStaleFileBuffers()
          if (deferredFileChunks.size >= MAX_INCOMING_FILE_BUFFERS && !deferredFileChunks.containsKey(fileId)) {
            val oldestKey = deferredBufferCreatedAtMs.entries.minByOrNull { it.value }?.key
              ?: deferredFileChunks.keys.firstOrNull()
            if (oldestKey != null) {
              deferredBufferCreatedAtMs.remove(oldestKey)
              deferredFileChunks.remove(oldestKey)?.let { oldList -> synchronized(oldList) { oldList.clear() } }
              deferredMetadataEmitted.remove(oldestKey)
            }
          }
          deferredBufferCreatedAtMs.putIfAbsent(fileId, System.currentTimeMillis())
          val list = deferredFileChunks.getOrPut(fileId) { java.util.Collections.synchronizedList(mutableListOf()) }
          val incomingApproxBytes = parsed.safeString("data").length.toLong() * 3L / 4L
          if (totalBufferedIncomingBytes() + incomingApproxBytes <= MAX_TOTAL_INCOMING_BUFFER_BYTES) {
            synchronized(list) {
              val currentApproxBytes = list.sumOf { it.safeString("data").length.toLong() * 3L / 4L }
              if (list.size < MAX_FILE_CHUNKS && currentApproxBytes + incomingApproxBytes <= InboundPayloadSanitizer.MAX_FILE_BYTES) {
                list.add(parsed)
              }
            }
          }
          if (deferredMetadataEmitted.size >= MAX_TRACKED_FILE_IDS) {
            deferredMetadataEmitted.clear()
          }
          if (deferredMetadataEmitted.add(fileId)) {
            val estSize = parsed.safeLong("sizeBytes", totalChunks.toLong() * 16L * 1024L).coerceAtLeast(0L)
            emitEvent(
              WebRtcEvent.FileMetadataReceived(
                messageId = parsed.safeString("messageId").ifEmpty { UUID.randomUUID().toString() },
                conversationId = parsed.safeString("conversationId"),
                senderId = parsed.safeString("senderId"),
                senderName = parsed.safeString("senderName", "الطرف الآخر").take(80),
                fileId = fileId,
                fileName = InboundPayloadSanitizer.sanitizeFileName(parsed.safeString("fileName", "ملف")),
                mimeType = parsed.safeString("mimeType", "application/octet-stream").take(120),
                sizeBytes = estSize,
                isVoiceNote = false,
                durationSeconds = parsed.safeLong("durationSeconds", 0L).coerceAtLeast(0L),
                timestampMillis = parsed.safeLong("ts", System.currentTimeMillis()),
                isViewOnce = parsed.safeBoolean("isViewOnce", false),
              )
            )
          }
        } else {
          processApprovedFileChunk(parsed)
        }
      }
      else -> {
        val msgId = parsed.safeString("id").ifEmpty { UUID.randomUUID().toString() }
        val convId = parsed.safeString("conversationId")
        emitEvent(
          WebRtcEvent.ChatMessageReceived(
            id = msgId,
            conversationId = convId,
            senderId = parsed.safeString("senderId"),
            senderName = parsed.safeString("sender", "الطرف الآخر").take(80),
            subscriberId = parsed.safeString("subscriberId", "P2P"),
            text = parsed.safeString("text", raw),
            timestampMillis = parsed.safeLong("ts", System.currentTimeMillis()),
            replyToId = parsed.safeString("replyToId").ifBlank { null },
            replyToSender = parsed.safeString("replyToSender").ifBlank { null },
            replyToPreview = parsed.safeString("replyToPreview").ifBlank { null },
          )
        )
      }
    }
  }

  fun startAudio(speakerOn: Boolean, renegotiate: Boolean = true): Boolean = synchronized(mediaLock) {
    if (ContextCompat.checkSelfPermission(appContext, Manifest.permission.RECORD_AUDIO) != PackageManager.PERMISSION_GRANTED) {
      emitEvent(
        WebRtcEvent.MediaWarning(
          "إذن الميكروفون غير ممنوح حالياً. يمكنك الاستمرار في المحادثة النصية حتى يتم تفعيل الإذن."
        )
      )
      return@synchronized false
    }
    return@synchronized runCatching {
      isCallActive = true
      isCallMediaAllowed = true
      lastSpeakerOn = speakerOn
      requestStrictCallAudioFocus()
      if (callAudioSessionConsumed && localAudioTrack == null) {
        val slotsToDispose = synchronized(sessionLock) {
          peerSessions.values.toList().also { peerSessions.clear() }
        }
        slotsToDispose.forEach { disposeSlotResources(it) }
        ensurePeerConnectionFactory(forceFreshForCall = true)
      }
      val factory = ensurePeerConnectionFactory()
        ?: throw IllegalStateException("محرك WebRTC غير متاح في هذه البيئة")
      runCatching { audioDeviceModule?.setMicrophoneMute(false) }
      runCatching { audioDeviceModule?.setSpeakerMute(false) }
      if (peerSessions.isEmpty()) ensurePeerConnection(DEFAULT_PEER_KEY)
      if (localAudioTrack == null) {
        val audioConstraints = MediaConstraints().apply {
          mandatory.add(MediaConstraints.KeyValuePair("googEchoCancellation", "true"))
          mandatory.add(MediaConstraints.KeyValuePair("googAutoGainControl", "true"))
          mandatory.add(MediaConstraints.KeyValuePair("googNoiseSuppression", "true"))
          mandatory.add(MediaConstraints.KeyValuePair("googHighpassFilter", "true"))
          mandatory.add(MediaConstraints.KeyValuePair("googTypingNoiseDetection", "true"))
        }
        val source = factory.createAudioSource(audioConstraints)
        val track = factory.createAudioTrack("ARDAMSa0", source)
        track.setEnabled(true)
        audioSource = source
        localAudioTrack = track
        peerSessions.values.forEach { slot ->
          slot.peerConnection?.let { pc ->
            slot.audioSender = attachOrUpdateTrack(
              pc = pc,
              mediaType = MediaStreamTrack.MediaType.MEDIA_TYPE_AUDIO,
              track = track,
              existingSender = slot.audioSender,
            )
            prioritizeAudioSender(slot.audioSender, currentAdaptiveProfile.audioPrioritized)
          }
        }
      } else {
        localAudioTrack?.let { track ->
          track.setEnabled(true)
          peerSessions.values.forEach { slot ->
            slot.peerConnection?.let { pc ->
              slot.audioSender = attachOrUpdateTrack(
                pc = pc,
                mediaType = MediaStreamTrack.MediaType.MEDIA_TYPE_AUDIO,
                track = track,
                existingSender = slot.audioSender,
              )
              prioritizeAudioSender(slot.audioSender, currentAdaptiveProfile.audioPrioritized)
            }
          }
        }
      }
      peerSessions.values.forEach { slot ->
        runCatching { slot.remoteAudioTrack?.setEnabled(true) }
      }
      startNetworkStatsMonitor()
      // يتم إدارة مسار الصوت وتركيز الصوت عبر Telecom ConnectionService
      if (renegotiate) triggerAutoRenegotiationIfReady()
      true
    }.getOrElse { err ->
      if (localAudioTrack == null) {
        isCallActive = false
        isCallMediaAllowed = false
      }
      emitEvent(
        WebRtcEvent.MediaWarning(
          "تعذر تشغيل الميكروفون (${err.localizedMessage ?: "مقيد"}). الدردشة النصية وتبادل الإشارات ما زالا يعملان."
        )
      )
      false
    }
  }

  fun setMicMuted(muted: Boolean) {
    runCatching { localAudioTrack?.setEnabled(!muted) }
    runCatching { audioDeviceModule?.setMicrophoneMute(muted) }
  }

  fun pauseCallAudioForVoiceNote(pause: Boolean) {
    runCatching {
      if (pause) {
        if (savedAudioStatesBeforeVoiceNote == null) {
          val localWasEnabled = localAudioTrack?.enabled() ?: false
          val remoteMap = peerSessions.entries.associate { (k, slot) ->
            k to (slot.remoteAudioTrack?.enabled() ?: false)
          }
          savedAudioStatesBeforeVoiceNote = localWasEnabled to remoteMap
        }
        runCatching { localAudioTrack?.setEnabled(false) }
        runCatching { audioDeviceModule?.setMicrophoneMute(true) }
        peerSessions.values.forEach { slot -> runCatching { slot.remoteAudioTrack?.setEnabled(false) } }
      } else {
        val saved = savedAudioStatesBeforeVoiceNote
        savedAudioStatesBeforeVoiceNote = null
        if (saved != null) {
          runCatching { localAudioTrack?.setEnabled(saved.first) }
          runCatching { audioDeviceModule?.setMicrophoneMute(!saved.first) }
          saved.second.forEach { (k, wasEnabled) ->
            runCatching { peerSessions[k]?.remoteAudioTrack?.setEnabled(wasEnabled) }
          }
        }
      }
    }
  }

  fun prepareOutgoingCallSpeakerRouting() {
    isCallActive = true
    lastSpeakerOn = true
    requestStrictCallAudioFocus()
  }

  fun startOutgoingRingbackTone() {
    prepareOutgoingCallSpeakerRouting()
    synchronized(outgoingRingbackLock) {
      outgoingRingbackJob?.cancel()
      outgoingRingbackJob = scope.launch(Dispatchers.Default) {
        val sampleRate = 16000
        val toneDurationSamples = sampleRate
        val pcm = ShortArray(toneDurationSamples)
        val fadeSamples = (sampleRate * 0.03).toInt()
        for (i in 0 until toneDurationSamples) {
          val t = i.toDouble() / sampleRate.toDouble()
          val raw = 0.5 * (sin(2.0 * PI * 440.0 * t) + sin(2.0 * PI * 480.0 * t))
          val envelope = when {
            i < fadeSamples -> 0.5 * (1.0 - cos(PI * i / fadeSamples))
            i > toneDurationSamples - fadeSamples ->
              0.5 * (1.0 - cos(PI * (toneDurationSamples - i) / fadeSamples))
            else -> 1.0
          }
          pcm[i] = (raw * envelope * 9000.0)
            .toInt()
            .coerceIn(Short.MIN_VALUE.toInt(), Short.MAX_VALUE.toInt())
            .toShort()
        }

        val attrs = AudioAttributes.Builder()
          .setUsage(AudioAttributes.USAGE_VOICE_COMMUNICATION_SIGNALLING)
          .setContentType(AudioAttributes.CONTENT_TYPE_SONIFICATION)
          .setLegacyStreamType(AudioManager.STREAM_VOICE_CALL)
          .build()

        val format = AudioFormat.Builder()
          .setSampleRate(sampleRate)
          .setEncoding(AudioFormat.ENCODING_PCM_16BIT)
          .setChannelMask(AudioFormat.CHANNEL_OUT_MONO)
          .build()

        while (isActive && isCallActive) {
          val track = runCatching {
            android.media.AudioTrack.Builder()
              .setAudioAttributes(attrs)
              .setAudioFormat(format)
              .setBufferSizeInBytes(pcm.size * 2)
              .setTransferMode(android.media.AudioTrack.MODE_STATIC)
              .build()
          }.getOrNull() ?: break

          synchronized(outgoingRingbackLock) {
            runCatching {
              outgoingRingbackTrack?.stop()
              outgoingRingbackTrack?.release()
            }
            outgoingRingbackTrack = track
          }

          val played = runCatching {
            val written = track.write(pcm, 0, pcm.size)
            if (written > 0) {
              track.play()
              true
            } else {
              false
            }
          }.getOrDefault(false)

          if (!played) {
            synchronized(outgoingRingbackLock) {
              if (outgoingRingbackTrack === track) outgoingRingbackTrack = null
            }
            runCatching { track.release() }
            break
          }

          delay(1050L)
          runCatching {
            track.stop()
            track.release()
          }
          synchronized(outgoingRingbackLock) {
            if (outgoingRingbackTrack === track) outgoingRingbackTrack = null
          }
          if (!isActive || !isCallActive) break
          delay(2000L)
        }
      }
    }
  }

  fun stopOutgoingRingbackTone() {
    synchronized(outgoingRingbackLock) {
      outgoingRingbackJob?.cancel()
      outgoingRingbackJob = null
      outgoingRingbackTrack?.let { track ->
        runCatching { track.pause() }
        runCatching { track.flush() }
        runCatching { track.stop() }
        runCatching { track.release() }
      }
      outgoingRingbackTrack = null
    }
  }

  fun setSpeakerphoneOn(speakerOn: Boolean) {
    // مسار الصوت يدار بالكامل عبر Android Telecom ConnectionService
    lastSpeakerOn = speakerOn
  }

  fun enforceSpeakerMode(force: Boolean = false) {
    if (!force && (isCallActive || isCallMediaAllowed)) return
    abandonStrictCallAudioFocus()
    val am = appContext.getSystemService(Context.AUDIO_SERVICE) as? AudioManager ?: return
    runCatching { am.mode = AudioManager.MODE_NORMAL }
    runCatching {
      @Suppress("DEPRECATION")
      am.abandonAudioFocus(null)
    }
    if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.S) {
      runCatching { am.clearCommunicationDevice() }
      runCatching {
        val speakerDevice = am.availableCommunicationDevices.firstOrNull { device ->
          device.type == AudioDeviceInfo.TYPE_BUILTIN_SPEAKER
        }
        if (speakerDevice != null) {
          am.setCommunicationDevice(speakerDevice)
        }
      }
    } else {
      runCatching {
        @Suppress("DEPRECATION")
        am.isSpeakerphoneOn = false
      }
    }
  }

  fun forceNormalSpeakerAudioState() {
    enforceSpeakerMode()
  }

  fun forceReleaseAudio() {
    runCatching { audioDeviceModule?.setMicrophoneMute(false) }
    runCatching { audioDeviceModule?.setSpeakerMute(false) }
    if (!isCallActive && !isCallMediaAllowed) {
      enforceSpeakerMode()
    }
  }

  /**
   * Forces native WebRTC peer connections, audio tracks/sources, PeerConnectionFactory,
   * JavaAudioDeviceModule, AudioFocusRequest, and AudioManager state to tear down completely
   * whenever no call is active so WebRTC native never holds the audio path in the background.
   */
  fun forceDestroyAudioSession() {
    if (isCallActive || isCallMediaAllowed) return
    stopOutgoingRingbackTone()
    stopVideo()

    synchronized(mediaLock) {
      if (isCallActive || isCallMediaAllowed) return@synchronized
      val slotsToDispose = synchronized(sessionLock) {
        peerSessions.values.toList().also { peerSessions.clear() }
      }
      slotsToDispose.forEach { slot ->
        disposeSlotResources(slot)
      }

      runCatching { localAudioTrack?.setEnabled(false) }
      runCatching { localAudioTrack?.dispose() }
      localAudioTrack = null

      runCatching { audioSource?.dispose() }
      audioSource = null

      callAudioSessionConsumed = false
    }

    disposePeerConnectionFactoryAndAudioModule()
    forceReleaseAudio()
    publishAggregateMediaState()
  }

  fun prepareAudioForRinging() {
    stopOutgoingRingbackTone()
    isCallActive = false
    isCallMediaAllowed = false
  }

  fun stopPersistentAudioWatchdog() {
    // لم يعد مطلوباً مع Android Telecom ConnectionService
  }

  fun stopAudioWatchdog() = stopPersistentAudioWatchdog()

  fun startPersistentAudioWatchdog() {
    // لم يعد مطلوباً مع Android Telecom ConnectionService
  }

  fun startAudioWatchdog() = startPersistentAudioWatchdog()

  fun resetAudioRouting() {
    synchronized(mediaLock) {
      isCallActive = false
      isCallMediaAllowed = false
      if (localAudioTrack != null || audioSource != null) {
        callAudioSessionConsumed = true
      }
      val slots = synchronized(sessionLock) { peerSessions.values.toList() }
      slots.forEach { slot ->
        runCatching { slot.remoteAudioTrack?.setEnabled(false) }
        val pc = slot.peerConnection
        if (isPeerConnectionAlive(pc)) {
          slot.audioSender?.let { sender ->
            runCatching {
              sender.setTrack(null, false)
              safeGetTransceivers(pc).firstOrNull { runCatching { it.sender == sender }.getOrDefault(false) }?.let { t ->
                runCatching { t.direction = RtpTransceiver.RtpTransceiverDirection.RECV_ONLY }
              }
              pc?.removeTrack(sender)
            }
          }
        }
        slot.audioSender = null
      }
      try {
        localAudioTrack?.setEnabled(false)
        localAudioTrack?.dispose()
      } catch (e: Exception) {
        e.printStackTrace()
      }
      localAudioTrack = null
      try {
        audioSource?.dispose()
      } catch (e: Exception) {
        e.printStackTrace()
      }
      audioSource = null
      forceReleaseAudio()
    }
  }

  fun stopAudio(resetRouting: Boolean = true) = synchronized(mediaLock) {
    isCallActive = false
    if (localAudioTrack != null || audioSource != null) {
      callAudioSessionConsumed = true
    }
    val slots = synchronized(sessionLock) { peerSessions.values.toList() }
    slots.forEach { slot ->
      if (resetRouting) {
        runCatching { slot.remoteAudioTrack?.setEnabled(false) }
      }
      val pc = slot.peerConnection
      if (isPeerConnectionAlive(pc)) {
        slot.audioSender?.let { sender ->
          runCatching {
            sender.setTrack(null, false)
            safeGetTransceivers(pc).firstOrNull { runCatching { it.sender == sender }.getOrDefault(false) }?.let { t ->
              runCatching { t.direction = RtpTransceiver.RtpTransceiverDirection.RECV_ONLY }
            }
            pc?.removeTrack(sender)
          }
        }
      }
      slot.audioSender = null
    }

    // 1. إيقاف وتدمير مسارات الصوت في WebRTC أولاً
    try {
      localAudioTrack?.setEnabled(false)
      localAudioTrack?.dispose()
    } catch (e: Exception) {
      e.printStackTrace()
    }
    localAudioTrack = null
    try {
      audioSource?.dispose()
    } catch (e: Exception) {
      e.printStackTrace()
    }
    audioSource = null

    // 2 & 3. تحرير تركيز الصوت وإعادة تعيين وضع الصوت إلى MODE_NORMAL ومسح جهاز الاتصال
    if (localVideoTrack == null) {
      stopNetworkStatsMonitor()
    }
    if (resetRouting) {
      forceReleaseAudio()
    }
  }

  private fun prioritizeAudioSender(sender: RtpSender?, weakNetwork: Boolean) {
    if (sender == null) return
    runCatching {
      val params = sender.parameters ?: return
      params.encodings?.forEach { enc ->
        // Always prioritize voice packets over video so speech remains crisp across weak networks
        enc.minBitrateBps = 24_000
        enc.maxBitrateBps = if (weakNetwork) 36_000 else 48_000
        runCatching {
          enc.bitratePriority = 4.0
        }
        runCatching {
          enc.networkPriority = 3 // HIGH priority for Opus voice packets
        }
      }
      sender.setParameters(params)
    }
  }

  private fun applyCaptureFormatIfRunning(profile: AdaptiveCallQualityPolicy.TargetCaptureProfile) {
    val capturer = videoCapturer ?: return
    if (!isCapturerRunning) return
    if (lastCaptureWidth == profile.width &&
      lastCaptureHeight == profile.height &&
      lastCaptureFps == profile.fps
    ) {
      return
    }
    runCatching {
      capturer.changeCaptureFormat(profile.width, profile.height, profile.fps)
      lastCaptureWidth = profile.width
      lastCaptureHeight = profile.height
      lastCaptureFps = profile.fps
    }
  }

  private fun applyVideoQualityToSender(
    sender: RtpSender?,
    quality: VideoQuality,
    profile: AdaptiveCallQualityPolicy.TargetCaptureProfile =
      AdaptiveCallQualityPolicy.selectProfile(quality, currentAdaptiveProfile.level),
  ) {
    if (sender == null) return
    runCatching {
      val params = sender.parameters ?: return
      params.degradationPreference = when {
        profile.level == NetworkQualityLevel.POOR || profile.level == NetworkQualityLevel.FAIR ->
          RtpParameters.DegradationPreference.BALANCED
        quality == VideoQuality.AUTO -> RtpParameters.DegradationPreference.MAINTAIN_FRAMERATE
        else -> RtpParameters.DegradationPreference.MAINTAIN_RESOLUTION
      }
      params.encodings?.forEach { enc: RtpParameters.Encoding ->
        enc.minBitrateBps = profile.minBitrateBps
        enc.maxBitrateBps = profile.maxBitrateBps
        enc.maxFramerate = profile.fps
        enc.scaleResolutionDownBy = profile.scaleResolutionDownBy
        runCatching {
          enc.bitratePriority = if (profile.audioPrioritized) 0.5 else 1.0
        }
        runCatching {
          enc.networkPriority = if (profile.audioPrioritized) 1 else 2 // LOW when audio-prioritized, MEDIUM otherwise
        }
      }
      sender.setParameters(params)
    }
  }

  private fun startNetworkStatsMonitor() {
    synchronized(statsMonitorLock) {
      if (statsMonitorJob?.isActive == true) return
      consecutiveWorseSamples = 0
      consecutiveBetterSamples = 0
      statsMonitorJob = processingScope.launch {
        while (isActive && (isCallActive || localAudioTrack != null || localVideoTrack != null)) {
          delay(STATS_POLL_INTERVAL_MS)
          if (!isCallActive && localAudioTrack == null && localVideoTrack == null) break
          val slots = synchronized(sessionLock) { peerSessions.values.toList() }
          if (slots.isEmpty()) continue
          slots.forEach { slot ->
            evaluatePeerConnectionStats(slot)
          }
        }
      }
    }
  }

  private fun stopNetworkStatsMonitor() {
    synchronized(statsMonitorLock) {
      statsMonitorJob?.cancel()
      statsMonitorJob = null
      consecutiveWorseSamples = 0
      consecutiveBetterSamples = 0
    }
  }

  private suspend fun evaluatePeerConnectionStats(slot: PeerSessionSlot) {
    val pc = slot.peerConnection ?: return
    if (!isPeerConnectionAlive(pc)) return
    val report = withTimeoutOrNull(1_200L) {
      suspendCancellableCoroutine<org.webrtc.RTCStatsReport?> { cont ->
        val dispatched = runCatching {
          pc.getStats { r ->
            if (cont.isActive) cont.resume(r)
          }
        }.isSuccess
        if (!dispatched && cont.isActive) cont.resume(null)
      }
    } ?: return

    val statsMap = report.statsMap
    var rttMs = 0
    var totalLost = 0L
    var totalReceived = 0L
    var bandwidthLimited = false
    var hasStatsSample = false

    for (stat in statsMap.values) {
      when (stat.type) {
        "candidate-pair" -> {
          val stateStr = stat.members["state"]?.toString()
          val nominated = stat.members["nominated"] == true
          if (stateStr == "succeeded" || nominated) {
            val rttSec = (stat.members["currentRoundTripTime"] as? Number)?.toDouble()
            if (rttSec != null && rttSec > 0.0) {
              rttMs = (rttSec * 1000.0).roundToInt().coerceAtLeast(1)
              hasStatsSample = true
            }
          }
        }
        "inbound-rtp" -> {
          val lost = (stat.members["packetsLost"] as? Number)?.toLong() ?: 0L
          val received = (stat.members["packetsReceived"] as? Number)?.toLong() ?: 0L
          if (lost > 0L || received > 0L) hasStatsSample = true
          totalLost += lost.coerceAtLeast(0L)
          totalReceived += received.coerceAtLeast(0L)
        }
        "outbound-rtp" -> {
          val kind = stat.members["kind"]?.toString() ?: stat.members["mediaType"]?.toString()
          if (kind == "video") {
            val lim = stat.members["qualityLimitationReason"]?.toString()
            if (lim == "bandwidth" || lim == "cpu") {
              bandwidthLimited = true
              hasStatsSample = true
            }
          }
        }
      }
    }

    val deltaLost = (totalLost - slot.lastInboundPacketsLost).coerceAtLeast(0L)
    val deltaReceived = (totalReceived - slot.lastInboundPacketsReceived).coerceAtLeast(0L)
    slot.lastInboundPacketsLost = totalLost
    slot.lastInboundPacketsReceived = totalReceived

    val lossPct = AdaptiveCallQualityPolicy.computeIntervalPacketLossPercent(deltaLost, deltaReceived)
    val measuredLevel = AdaptiveCallQualityPolicy.evaluateNetworkLevel(
      rttMs = rttMs,
      packetLossPercent = lossPct,
      bandwidthLimited = bandwidthLimited,
      hasSample = hasStatsSample,
    )

    val prevProfile = currentAdaptiveProfile
    val currentSeverity = prevProfile.level.ordinal
    val measuredSeverity = measuredLevel.ordinal
    val effectiveLevel = when {
      measuredLevel == NetworkQualityLevel.UNKNOWN -> prevProfile.level
      measuredSeverity > currentSeverity -> {
        consecutiveWorseSamples++
        consecutiveBetterSamples = 0
        if (consecutiveWorseSamples >= 2 || measuredLevel == NetworkQualityLevel.POOR && lossPct >= 8.0) {
          consecutiveWorseSamples = 0
          measuredLevel
        } else {
          prevProfile.level.takeIf { it != NetworkQualityLevel.UNKNOWN } ?: measuredLevel
        }
      }
      measuredSeverity < currentSeverity -> {
        consecutiveBetterSamples++
        consecutiveWorseSamples = 0
        if (consecutiveBetterSamples >= 3) {
          consecutiveBetterSamples = 0
          measuredLevel
        } else {
          prevProfile.level
        }
      }
      else -> {
        consecutiveWorseSamples = 0
        consecutiveBetterSamples = 0
        measuredLevel
      }
    }

    val now = System.currentTimeMillis()
    val nextProfile = AdaptiveCallQualityPolicy.selectProfile(currentVideoQuality, effectiveLevel)
    val profileChanged = nextProfile != prevProfile
    if (profileChanged) {
      synchronized(mediaLock) {
        currentAdaptiveProfile = nextProfile
        applyCaptureFormatIfRunning(nextProfile)
        applyVideoQualityToSender(slot.videoSender, currentVideoQuality, nextProfile)
        prioritizeAudioSender(slot.audioSender, nextProfile.audioPrioritized)
      }
    }

    val levelChanged = effectiveLevel != prevProfile.level
    if (levelChanged || profileChanged || (now - slot.lastNetworkUiEmitMs) >= UI_UPDATE_THROTTLE_MS) {
      slot.lastNetworkUiEmitMs = now
      emitEvent(
        WebRtcEvent.NetworkQualityUpdated(
          peerKey = slot.peerKey,
          level = effectiveLevel,
          rttMs = rttMs,
          packetLossPercent = lossPct,
          width = nextProfile.width,
          height = nextProfile.height,
          fps = nextProfile.fps,
          audioPrioritized = nextProfile.audioPrioritized,
          autoDowngraded = nextProfile.autoDowngraded,
        )
      )
    }

    if (effectiveLevel != NetworkQualityLevel.UNKNOWN &&
      (slot.lastReportedLocalLevel != effectiveLevel || now - slot.lastReportedQualitySentAtMs >= 10_000L)
    ) {
      slot.lastReportedLocalLevel = effectiveLevel
      slot.lastReportedQualitySentAtMs = now
      sendNetworkQualityNoticeToSlot(slot, effectiveLevel, rttMs, lossPct)
    }
  }

  private fun sendNetworkQualityNoticeToSlot(
    slot: PeerSessionSlot,
    level: NetworkQualityLevel,
    rttMs: Int,
    lossPct: Double,
  ) {
    sendControlMessageToSlot(
      slot,
      JSONObject().apply {
        put("kind", "ctrl")
        put("action", "net_quality")
        put("level", level.name)
        put("rttMs", rttMs)
        put("lossPct", "%.1f".format(java.util.Locale.US, lossPct))
      },
    )
  }

  fun startVideo(
    renegotiate: Boolean = true,
    quality: VideoQuality = currentVideoQuality,
  ): Boolean = synchronized(mediaLock) {
    if (ContextCompat.checkSelfPermission(appContext, Manifest.permission.CAMERA) != PackageManager.PERMISSION_GRANTED) {
      emitEvent(
        WebRtcEvent.MediaWarning(
          "إذن الكاميرا غير ممنوح حالياً. يمكنك الاستمرار في المحادثة الصوتية أو النصية."
        )
      )
      return@synchronized false
    }
    var createdCapturer: CameraVideoCapturer? = null
    var createdHelper: SurfaceTextureHelper? = null
    var createdSource: VideoSource? = null
    var createdTrack: VideoTrack? = null
    return@synchronized runCatching {
      isCallActive = true
      isCallMediaAllowed = true
      currentVideoQuality = quality
      currentVideoQualityMode = when (quality) {
        VideoQuality.AUTO -> VideoQualityMode.AUTO
        VideoQuality.HIGH_360P -> VideoQualityMode.P360
        VideoQuality.HIGH_480P -> VideoQualityMode.P480
      }
      val profile = AdaptiveCallQualityPolicy.selectProfile(quality, currentAdaptiveProfile.level)
      currentAdaptiveProfile = profile
      if (peerSessions.isEmpty()) ensurePeerConnection(DEFAULT_PEER_KEY)
      val capWidth = profile.width
      val capHeight = profile.height
      val capFps = profile.fps
      if (localVideoTrack != null) {
        if (!isCapturerRunning) {
          videoCapturer?.let { cap ->
            runCatching {
              cap.startCapture(capWidth, capHeight, capFps)
              isCapturerRunning = true
              lastCaptureWidth = capWidth
              lastCaptureHeight = capHeight
              lastCaptureFps = capFps
            }
          }
        } else {
          applyCaptureFormatIfRunning(profile)
        }
        localVideoTrack?.let { track ->
          runCatching { track.setEnabled(true) }
          localRenderer?.let { renderer ->
            if (boundLocalRendererTrack !== track) {
              runCatching { track.removeSink(renderer) }
              runCatching { track.addSink(renderer) }
              boundLocalRendererTrack = track
            }
            runCatching { renderer.setMirror(isFrontCameraSelected) }
          }
          localTileRenderers.forEach { renderer ->
            runCatching { renderer.setMirror(isFrontCameraSelected) }
          }
          peerSessions.values.forEach { slot ->
            slot.peerConnection?.let { pc ->
              slot.videoSender = attachOrUpdateTrack(
                pc = pc,
                mediaType = MediaStreamTrack.MediaType.MEDIA_TYPE_VIDEO,
                track = track,
                existingSender = slot.videoSender,
              )
              applyVideoQualityToSender(slot.videoSender, quality, profile)
            }
          }
        }
        startNetworkStatsMonitor()
        if (renegotiate) triggerAutoRenegotiationIfReady()
        return@synchronized true
      }
      val enumerator = Camera2Enumerator(appContext)
      val deviceName = pickCameraDevice(enumerator, front = isFrontCameraSelected)
        ?: throw IllegalStateException("لا توجد كاميرا متاحة على هذا الجهاز")

      val capturer = enumerator.createCapturer(deviceName, null)
        ?: throw IllegalStateException("تعذر فتح وحدة التقاط الكاميرا")
      createdCapturer = capturer

      val factory = ensurePeerConnectionFactory()
        ?: throw IllegalStateException("محرك WebRTC غير متاح في هذه البيئة")
      val ctx = eglBase?.eglBaseContext
        ?: throw IllegalStateException("سياق الرسوميات غير متاح")
      val helper = SurfaceTextureHelper.create("KaibaCaptureThread", ctx)
      createdHelper = helper
      val source = factory.createVideoSource(capturer.isScreencast)
      createdSource = source
      capturer.initialize(helper, appContext, source.capturerObserver)
      capturer.startCapture(capWidth, capHeight, capFps)
      isCapturerRunning = true
      lastCaptureWidth = capWidth
      lastCaptureHeight = capHeight
      lastCaptureFps = capFps

      val track = factory.createVideoTrack("ARDAMSv0", source)
      createdTrack = track
      track.setEnabled(true)

      videoCapturer = capturer
      surfaceTextureHelper = helper
      videoSource = source
      localVideoTrack = track
      localRenderer?.let { renderer ->
        runCatching { track.removeSink(renderer) }
        runCatching { track.addSink(renderer) }
        boundLocalRendererTrack = track
        runCatching { renderer.setMirror(isFrontCameraSelected) }
      }
      localTileRenderers.forEach { renderer ->
        runCatching { track.removeSink(renderer) }
        runCatching { track.addSink(renderer) }
        runCatching { renderer.setMirror(isFrontCameraSelected) }
      }
      peerSessions.values.forEach { slot ->
        slot.peerConnection?.let { pc ->
          slot.videoSender = attachOrUpdateTrack(
            pc = pc,
            mediaType = MediaStreamTrack.MediaType.MEDIA_TYPE_VIDEO,
            track = track,
            existingSender = slot.videoSender,
          )
          applyVideoQualityToSender(slot.videoSender, quality, profile)
        }
      }
      startNetworkStatsMonitor()
      if (renegotiate) triggerAutoRenegotiationIfReady()
      true
    }.getOrElse { err ->
      if (localVideoTrack == null) {
        runCatching { createdTrack?.setEnabled(false) }
        runCatching { createdTrack?.dispose() }
      }
      if (videoCapturer == null) {
        isCapturerRunning = false
        runCatching { createdCapturer?.stopCapture() }
        runCatching { createdCapturer?.dispose() }
      }
      if (videoSource == null) {
        runCatching { createdSource?.dispose() }
      }
      if (surfaceTextureHelper == null) {
        runCatching { createdHelper?.dispose() }
      }
      stopVideo()
      emitEvent(
        WebRtcEvent.MediaWarning(
          "تعذر تشغيل الكاميرا (${err.localizedMessage ?: "غير متاحة"}). يمكنك الاستمرار في المحادثة النصية أو الصوتية."
        )
      )
      false
    }
  }

  fun setCameraEnabled(enabled: Boolean) {
    synchronized(mediaLock) {
      if (enabled) {
        if (!isCapturerRunning) {
          videoCapturer?.let { cap ->
            runCatching {
              cap.startCapture(lastCaptureWidth, lastCaptureHeight, lastCaptureFps)
              isCapturerRunning = true
            }
          }
        }
        runCatching { localVideoTrack?.setEnabled(true) }
      } else {
        runCatching { localVideoTrack?.setEnabled(false) }
        if (isCapturerRunning) {
          runCatching { videoCapturer?.stopCapture() }
          isCapturerRunning = false
        }
      }
    }
  }

  fun switchCamera(onSwitched: (Boolean) -> Unit) {
    val capturer = videoCapturer ?: return
    runCatching {
      capturer.switchCamera(
        object : CameraVideoCapturer.CameraSwitchHandler {
          override fun onCameraSwitchDone(isFrontCamera: Boolean) {
            isFrontCameraSelected = isFrontCamera
            scope.launch {
              runCatching { localRenderer?.setMirror(isFrontCamera) }
              localTileRenderers.forEach { renderer ->
                runCatching { renderer.setMirror(isFrontCamera) }
              }
              onSwitched(isFrontCamera)
            }
          }

          override fun onCameraSwitchError(errorDescription: String?) {
            emitEvent(WebRtcEvent.MediaWarning("تعذر تبديل الكاميرا: $errorDescription"))
          }
        }
      )
    }
  }

  fun stopVideo() = synchronized(mediaLock) {
    isCapturerRunning = false
    runCatching {
      runCatching { localVideoTrack?.setEnabled(false) }
      localRenderer?.let { renderer -> runCatching { localVideoTrack?.removeSink(renderer) } }
      localTileRenderers.forEach { renderer -> runCatching { localVideoTrack?.removeSink(renderer) } }
      runCatching { videoCapturer?.stopCapture() }
    }
    runCatching { videoCapturer?.dispose() }
    videoCapturer = null
    val slots = synchronized(sessionLock) { peerSessions.values.toList() }
    slots.forEach { slot ->
      val pc = slot.peerConnection
      if (isPeerConnectionAlive(pc)) {
        slot.videoSender?.let { sender ->
          runCatching { sender.setTrack(null, false) }
          safeGetTransceivers(pc).firstOrNull { runCatching { it.sender == sender }.getOrDefault(false) }?.let { t ->
            runCatching { t.direction = RtpTransceiver.RtpTransceiverDirection.RECV_ONLY }
          }
        }
      }
      slot.videoSender = null
    }
    runCatching { localVideoTrack?.dispose() }
    localVideoTrack = null
    boundLocalRendererTrack = null
    runCatching { videoSource?.dispose() }
    videoSource = null
    runCatching { surfaceTextureHelper?.stopListening() }
    runCatching { surfaceTextureHelper?.dispose() }
    surfaceTextureHelper = null
    if (localAudioTrack == null && !isCallActive) {
      stopNetworkStatsMonitor()
    }
  }

  fun sendRenegotiationOfferOverDataChannel(sdp: SessionDescription, peerKey: String = DEFAULT_PEER_KEY): Boolean {
    val slot = findBestSlot(peerKey) ?: return false
    return sendControlMessageToSlotBoolean(
      slot,
      JSONObject().apply {
        put("kind", "ctrl")
        put("action", "renegotiate_offer")
        put("sdp", sdp.description)
      },
    )
  }

  fun sendRenegotiationAnswerOverDataChannel(sdp: SessionDescription, peerKey: String = DEFAULT_PEER_KEY): Boolean {
    val slot = findBestSlot(peerKey) ?: return false
    return sendControlMessageToSlotBoolean(
      slot,
      JSONObject().apply {
        put("kind", "ctrl")
        put("action", "renegotiate_answer")
        put("sdp", sdp.description)
      },
    )
  }

  private fun scheduleSilentIceRestart(slot: PeerSessionSlot, immediate: Boolean) {
    if (!isCallActive) return
    val pc = slot.peerConnection ?: return
    if (!isPeerConnectionAlive(pc)) return
    val now = System.currentTimeMillis()
    if (now - slot.lastIceRestartAtMs < ICE_RESTART_COOLDOWN_MS && slot.iceRestartJob?.isActive == true) {
      return
    }
    slot.iceRestartJob?.cancel()
    slot.iceRestartJob = scope.launch {
      if (!immediate) {
        delay(ICE_DISCONNECT_RESTART_DELAY_MS)
      }
      if (!isCallActive) return@launch
      val livePc = slot.peerConnection ?: return@launch
      if (!isPeerConnectionAlive(livePc)) return@launch
      val iceState = runCatching { livePc.iceConnectionState() }.getOrNull()
      if (!immediate &&
        (iceState == PeerConnection.IceConnectionState.CONNECTED ||
          iceState == PeerConnection.IceConnectionState.COMPLETED)
      ) {
        return@launch
      }
      val elapsed = System.currentTimeMillis() - slot.lastIceRestartAtMs
      if (elapsed < ICE_RESTART_COOLDOWN_MS) {
        delay(ICE_RESTART_COOLDOWN_MS - elapsed)
      }
      if (!isCallActive || !isPeerConnectionAlive(slot.peerConnection)) return@launch
      slot.lastIceRestartAtMs = System.currentTimeMillis()
      val sigState = runCatching { livePc.signalingState() }.getOrNull()
      if (sigState == PeerConnection.SignalingState.STABLE) {
        createOffer(
          isRenegotiation = true,
          peerKey = slot.peerKey,
          iceRestart = true,
        )
      } else {
        slot.pendingRenegotiation = true
        runCatching { livePc.restartIce() }
      }
    }
  }

  fun triggerIceRestartForActiveCalls() {
    if (!isCallActive) return
    val slots = synchronized(sessionLock) { peerSessions.values.toList() }
    slots.forEach { slot ->
      val pc = slot.peerConnection ?: return@forEach
      if (isPeerConnectionAlive(pc)) {
        scheduleSilentIceRestart(slot, immediate = true)
      }
    }
  }

  private fun triggerAutoRenegotiationForSlot(slot: PeerSessionSlot) {
    val pc = slot.peerConnection ?: return
    if (pc.signalingState() == PeerConnection.SignalingState.STABLE) {
      slot.pendingRenegotiation = false
      createOffer(
        isRenegotiation = slot.dataChannel?.state() == DataChannel.State.OPEN,
        peerKey = slot.peerKey,
      )
    } else {
      slot.pendingRenegotiation = true
    }
  }

  fun triggerAutoRenegotiationIfReady() {
    val slots = synchronized(sessionLock) { peerSessions.values.toList() }
    slots.forEach { slot ->
      triggerAutoRenegotiationForSlot(slot)
    }
  }

  private fun pickCameraDevice(enumerator: Camera2Enumerator, front: Boolean): String? {
    val preferredOverride = preferredCameraDeviceName
    if (preferredOverride != null && preferredOverride in enumerator.deviceNames) {
      isFrontCameraSelected = enumerator.isFrontFacing(preferredOverride)
      return preferredOverride
    }
    val preferred = enumerator.deviceNames.firstOrNull {
      if (front) enumerator.isFrontFacing(it) else enumerator.isBackFacing(it)
    }
    return preferred ?: enumerator.deviceNames.firstOrNull()
  }

  private fun updatePathHintFromCandidate(slot: PeerSessionSlot, sdp: String) {
    val next = when {
      sdp.contains(" typ relay ") -> NetworkPathType.TURN_RELAY
      sdp.contains(" typ srflx ") && slot.detectedPathType != NetworkPathType.TURN_RELAY -> NetworkPathType.WAN_DIRECT
      sdp.contains(" typ host ") && slot.detectedPathType == NetworkPathType.UNKNOWN -> NetworkPathType.LAN_HOST
      else -> slot.detectedPathType
    }
    if (next != slot.detectedPathType) {
      slot.detectedPathType = next
      emitEvent(WebRtcEvent.NetworkPathDetected(slot.peerKey, next))
    }
  }

  private fun inspectActiveCandidatePath(slot: PeerSessionSlot) {
    val pc = slot.peerConnection ?: return
    if (runCatching { pc.signalingState() == PeerConnection.SignalingState.CLOSED }.getOrDefault(true)) return
    runCatching {
      pc.getStats { report ->
        val statsMap = report.statsMap
        val succeededPair = statsMap.values.firstOrNull { stat ->
          stat.type == "candidate-pair" && stat.members["state"] == "succeeded"
        }
        val remoteCandId = succeededPair?.members?.get("remoteCandidateId") as? String
        val localCandId = succeededPair?.members?.get("localCandidateId") as? String
        val remoteType = (statsMap[remoteCandId]?.members?.get("candidateType") as? String).orEmpty()
        val localType = (statsMap[localCandId]?.members?.get("candidateType") as? String).orEmpty()
        val path = when {
          remoteType == "relay" || localType == "relay" -> NetworkPathType.TURN_RELAY
          remoteType == "srflx" || remoteType == "prflx" || localType == "srflx" -> NetworkPathType.WAN_DIRECT
          localType == "host" || remoteType == "host" -> NetworkPathType.LAN_HOST
          else -> slot.detectedPathType
        }
        if (path != NetworkPathType.UNKNOWN) {
          slot.detectedPathType = path
          emitEvent(WebRtcEvent.NetworkPathDetected(slot.peerKey, path))
        }
      }
    }
  }

  private fun disposeSlotResources(slot: PeerSessionSlot) {
    slot.iceRestartJob?.cancel()
    slot.iceRestartJob = null
    slot.lastIceRestartAtMs = 0L
    slot.lastNetworkUiEmitMs = 0L
    slot.lastHeartbeatSentAtMs = 0L
    slot.lastPeerActivityAtMs = 0L
    slot.heartbeatTimedOut = false
    slot.remoteRenderer?.let { r -> runCatching { slot.remoteVideoTrack?.removeSink(r) } }
    slot.remoteRenderer = null
    slot.boundVideoTrack = null
    slot.boundRenderer = null
    runCatching { slot.remoteAudioTrack?.setEnabled(false) }
    runCatching { slot.remoteVideoTrack?.setEnabled(false) }
    slot.remoteAudioTrack = null
    slot.remoteVideoTrack = null
    slot.audioSender = null
    slot.videoSender = null
    slot.hasRemoteVideo = false
    slot.remoteDeclaredVideoActive = null
    slot.hasRemoteAudio = false
    slot.hasRemoteDescription = false
    slot.isLocalOfferer = false
    slot.pendingRenegotiation = false
    slot.renegotiatedOnIceConnect = false
    slot.detectedPathType = NetworkPathType.UNKNOWN
    slot.lastInboundPacketsLost = 0L
    slot.lastInboundPacketsReceived = 0L
    slot.lastReportedLocalLevel = NetworkQualityLevel.UNKNOWN
    slot.lastReportedQualitySentAtMs = 0L
    slot.gatheredCandidates.clear()
    slot.pendingRemoteCandidates.clear()
    val dc = slot.dataChannel
    slot.dataChannel = null
    runCatching { dc?.unregisterObserver() }
    runCatching { dc?.close() }
    runCatching { dc?.dispose() }
    val pc = slot.peerConnection
    slot.peerConnection = null
    runCatching { pc?.close() }
    runCatching { pc?.dispose() }
  }

  fun resetPeerSession(peerKey: String) {
    val norm = normalizePeerKey(peerKey)
    val slot = synchronized(sessionLock) {
      peerSessions.remove(norm)
        ?: if (norm != DEFAULT_PEER_KEY && peerSessions.size == 1 && peerSessions.containsKey(DEFAULT_PEER_KEY)) {
          peerSessions.remove(DEFAULT_PEER_KEY)
        } else null
    } ?: return
    disposeSlotResources(slot)
    publishAggregateMediaState()
  }

  fun resetForNewCall(peerKey: String? = null, forIncomingRing: Boolean = false) {
    stopOutgoingRingbackTone()
    stopNetworkStatsMonitor()
    stopAudioWatchdog()
    stopVideo()
    stopAudio(resetRouting = !forIncomingRing)
    isCallActive = false
    isCallMediaAllowed = false
    if (forIncomingRing) {
      prepareAudioForRinging()
    }
    if (peerKey.isNullOrBlank()) {
      currentVideoQualityMode = VideoQualityMode.AUTO
      currentVideoQuality = VideoQuality.AUTO
      currentAdaptiveProfile = AdaptiveCallQualityPolicy.selectProfile(VideoQuality.AUTO, NetworkQualityLevel.UNKNOWN)
    }
    savedAudioStatesBeforeVoiceNote = null
    incomingFileBuffers.values.forEach { it.clear() }
    incomingFileBuffers.clear()
    val slotsToDispose = synchronized(sessionLock) {
      if (peerKey.isNullOrBlank()) {
        peerSessions.values.toList().also { peerSessions.clear() }
      } else {
        val norm = normalizePeerKey(peerKey)
        val removed = mutableListOf<PeerSessionSlot>()
        peerSessions.remove(norm)?.let { removed += it }
        if (norm != DEFAULT_PEER_KEY) {
          peerSessions.remove(DEFAULT_PEER_KEY)?.let { removed += it }
        } else if (removed.isEmpty() && peerSessions.size == 1) {
          val soleKey = peerSessions.keys.firstOrNull()
          if (soleKey != null) {
            peerSessions.remove(soleKey)?.let { removed += it }
          }
        }
        removed
      }
    }
    slotsToDispose.forEach { disposeSlotResources(it) }
    val noRemainingPeers = synchronized(sessionLock) { peerSessions.isEmpty() }
    if (!forIncomingRing && (peerKey.isNullOrBlank() || noRemainingPeers)) {
      disposePeerConnectionFactoryAndAudioModule()
      forceReleaseAudio()
    }
    publishAggregateMediaState()
  }

  /**
   * Releases all idle WebRTC PeerConnections, media tracks, AudioDeviceModule, PeerConnectionFactory,
   * and UPnP multicast resources when the app enters background without an active call or file transfer.
   */
  fun releaseIdleResourcesForBackground() {
    if (isCallActive || isCallMediaAllowed || hasActiveFileTransfers()) return
    stopOutgoingRingbackTone()
    stopNetworkStatsMonitor()
    stopDataChannelHeartbeat()
    stopAudioWatchdog()
    stopVideo()
    stopAudio()
    val slotsToDispose = synchronized(sessionLock) {
      peerSessions.values.toList().also { peerSessions.clear() }
    }
    slotsToDispose.forEach { disposeSlotResources(it) }
    if (slotsToDispose.isNotEmpty()) {
      publishAggregateMediaState()
      emitEvent(WebRtcEvent.NetworkPathDetected(DEFAULT_PEER_KEY, NetworkPathType.UNKNOWN))
    }
    disposePeerConnectionFactoryAndAudioModule()
    forceReleaseAudio()
    upnpPortMapper.closePortMapping()
  }

  fun resetUnhealthyPeerSessions() {
    val toDispose = synchronized(sessionLock) {
      val unhealthyKeys = peerSessions.entries.mapNotNull { (key, slot) ->
        val ice = slot.peerConnection?.iceConnectionState()
        val dcState = slot.dataChannel?.state()
        val isDead = slot.peerConnection == null ||
          ice == PeerConnection.IceConnectionState.FAILED ||
          ice == PeerConnection.IceConnectionState.CLOSED ||
          ice == PeerConnection.IceConnectionState.DISCONNECTED ||
          dcState == DataChannel.State.CLOSED ||
          dcState == DataChannel.State.CLOSING
        if (isDead) {
          key
        } else {
          slot.renegotiatedOnIceConnect = false
          slot.pendingRenegotiation = false
          null
        }
      }
      unhealthyKeys.mapNotNull { peerSessions.remove(it) }
    }
    toDispose.forEach { disposeSlotResources(it) }
    if (toDispose.isNotEmpty()) {
      publishAggregateMediaState()
    }
  }

  fun resetConnection(restartAudioWatchdog: Boolean = true) {
    // 1. إيقاف نغمة الانتظار والمراقبة وتدمير مسارات الصوت والفيديو
    stopOutgoingRingbackTone()
    stopNetworkStatsMonitor()
    stopDataChannelHeartbeat()
    isCallActive = false
    isCallMediaAllowed = false
    stopVideo()
    stopAudio()
    currentVideoQualityMode = VideoQualityMode.AUTO
    currentVideoQuality = VideoQuality.AUTO
    currentAdaptiveProfile = AdaptiveCallQualityPolicy.selectProfile(VideoQuality.AUTO, NetworkQualityLevel.UNKNOWN)
    savedAudioStatesBeforeVoiceNote = null

    // 2. إغلاق اتصالات الأقران (PeerConnections) وتدميرها بشكل ذري آمن
    val slotsToDispose = synchronized(sessionLock) {
      peerSessions.values.toList().also { peerSessions.clear() }
    }
    slotsToDispose.forEach { disposeSlotResources(it) }
    incomingFileBuffers.values.forEach { it.clear() }
    incomingFileBuffers.clear()
    deferredFileChunks.values.forEach { list -> synchronized(list) { list.clear() } }
    deferredFileChunks.clear()
    deferredBufferCreatedAtMs.clear()
    deferredMetadataEmitted.clear()
    approvedDownloadFileIds.clear()
    cachedAvatarUri = null
    cachedAvatarBase64 = null
    publishAggregateMediaState()
    emitEvent(WebRtcEvent.NetworkPathDetected(DEFAULT_PEER_KEY, NetworkPathType.UNKNOWN))

    // 3. تدمير PeerConnectionFactory و JavaAudioDeviceModule وتحرير تركيز الصوت بالكامل
    disposePeerConnectionFactoryAndAudioModule()
    forceReleaseAudio()
  }

  fun dispose() {
    upnpPortMapper.dispose()
    stopNetworkStatsMonitor()
    stopDataChannelHeartbeat()
    resetConnection(restartAudioWatchdog = false)
    forceReleaseAudio()
    attachLocalRenderer(null)
    localTileRenderers.clear()
    remoteRenderersByPeer.clear()
    disposePeerConnectionFactoryAndAudioModule()
    synchronized(eglLock) {
      runCatching { _eglBase?.release() }
      _eglBase = null
    }
    processingScope.cancel()
    scope.cancel()
  }

  private fun emitEvent(event: WebRtcEvent) {
    if (!_events.tryEmit(event)) {
      processingScope.launch { _events.emit(event) }
    }
  }

  private open class SimpleSdpObserver : SdpObserver {
    override fun onCreateSuccess(sdp: SessionDescription) = Unit
    override fun onSetSuccess() = Unit
    override fun onCreateFailure(error: String?) = Unit
    override fun onSetFailure(error: String?) = Unit
  }
}
