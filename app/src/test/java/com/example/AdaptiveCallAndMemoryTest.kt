package com.example

import com.example.model.AppLanguage
import com.example.model.NetworkQualityInfo
import com.example.model.NetworkQualityLevel
import com.example.model.VideoQuality
import com.example.ui.theme.stringsFor
import com.example.webrtc.AdaptiveCallQualityPolicy
import com.example.webrtc.ChunkAssemblyBuffer
import com.example.webrtc.OpusSdpOptimizer
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test

class AdaptiveCallAndMemoryTest {

  @Test
  fun `auto quality defaults to 240p at 18fps and steps down FPS and prioritizes voice under poor network`() {
    val normal = AdaptiveCallQualityPolicy.selectProfile(
      manualQuality = VideoQuality.AUTO,
      level = NetworkQualityLevel.EXCELLENT,
    )
    assertEquals(426, normal.width)
    assertEquals(240, normal.height)
    assertEquals(18, normal.fps)
    assertEquals(1.0, normal.scaleResolutionDownBy, 0.001)
    assertFalse(normal.audioPrioritized)
    assertFalse(normal.autoDowngraded)

    val fair = AdaptiveCallQualityPolicy.selectProfile(
      manualQuality = VideoQuality.AUTO,
      level = NetworkQualityLevel.FAIR,
    )
    assertEquals(426, fair.width)
    assertEquals(240, fair.height)
    assertEquals(16, fair.fps)
    assertEquals(1.0, fair.scaleResolutionDownBy, 0.001)
    assertTrue(fair.autoDowngraded)

    val poor = AdaptiveCallQualityPolicy.selectProfile(
      manualQuality = VideoQuality.AUTO,
      level = NetworkQualityLevel.POOR,
    )
    assertEquals(426, poor.width)
    assertEquals(240, poor.height)
    assertEquals(15, poor.fps)
    assertEquals(1.0, poor.scaleResolutionDownBy, 0.001)
    assertTrue(poor.audioPrioritized)
    assertTrue(poor.autoDowngraded)
  }

  @Test
  fun `manual 360p and 480p profiles honor target dimensions and degrade cleanly under poor network`() {
    val p360 = AdaptiveCallQualityPolicy.selectProfile(VideoQuality.HIGH_360P, NetworkQualityLevel.EXCELLENT)
    assertEquals(640, p360.width)
    assertEquals(360, p360.height)
    assertEquals(22, p360.fps)
    assertEquals(1.0, p360.scaleResolutionDownBy, 0.001)

    val p480 = AdaptiveCallQualityPolicy.selectProfile(VideoQuality.HIGH_480P, NetworkQualityLevel.EXCELLENT)
    assertEquals(640, p480.width)
    assertEquals(480, p480.height)
    assertEquals(24, p480.fps)
    assertEquals(1.0, p480.scaleResolutionDownBy, 0.001)

    val p480Poor = AdaptiveCallQualityPolicy.selectProfile(VideoQuality.HIGH_480P, NetworkQualityLevel.POOR)
    assertEquals(426, p480Poor.width)
    assertEquals(240, p480Poor.height)
    assertEquals(15, p480Poor.fps)
    assertTrue(p480Poor.audioPrioritized)
    assertTrue(p480Poor.autoDowngraded)
  }

  @Test
  fun `opus sdp optimizer places opus first and enforces fec and voice bitrate tuning`() {
    val rawSdp = listOf(
      "v=0",
      "o=- 1 2 IN IP4 127.0.0.1",
      "s=-",
      "t=0 0",
      "m=audio 9 UDP/TLS/RTP/SAVPF 0 8 111 103",
      "c=IN IP4 0.0.0.0",
      "a=rtpmap:0 PCMU/8000",
      "a=rtpmap:111 opus/48000/2",
      "a=fmtp:111 minptime=20;stereo=1",
      "m=video 9 UDP/TLS/RTP/SAVPF 96",
      "a=rtpmap:96 VP8/90000",
    ).joinToString("\r\n")

    val tuned = OpusSdpOptimizer.tuneSdpForVoicePriority(rawSdp, maxAverageBitrateBps = 40_000)
    val lines = tuned.split("\r\n")
    val mAudio = lines.first { it.startsWith("m=audio ") }
    assertTrue("Opus payload type 111 should be listed first: $mAudio", mAudio.startsWith("m=audio 9 UDP/TLS/RTP/SAVPF 111 "))

    val fmtp111 = lines.first { it.startsWith("a=fmtp:111 ") }
    assertTrue(fmtp111.contains("useinbandfec=1"))
    assertTrue(fmtp111.contains("minptime=10"))
    assertTrue(fmtp111.contains("usedtx=0"))
    assertTrue(fmtp111.contains("stereo=0"))
    assertTrue(fmtp111.contains("sprop-stereo=0"))
    assertTrue(fmtp111.contains("maxaveragebitrate=40000"))
    assertTrue(fmtp111.contains("cbr=0"))
  }

  @Test
  fun `network evaluator classifies latency loss and bandwidth limitation accurately`() {
    assertEquals(
      NetworkQualityLevel.UNKNOWN,
      AdaptiveCallQualityPolicy.evaluateNetworkLevel(0, 0.0, bandwidthLimited = false, hasSample = false),
    )
    assertEquals(
      NetworkQualityLevel.EXCELLENT,
      AdaptiveCallQualityPolicy.evaluateNetworkLevel(42, 0.2, bandwidthLimited = false, hasSample = true),
    )
    assertEquals(
      NetworkQualityLevel.FAIR,
      AdaptiveCallQualityPolicy.evaluateNetworkLevel(195, 1.0, bandwidthLimited = false, hasSample = true),
    )
    assertEquals(
      NetworkQualityLevel.POOR,
      AdaptiveCallQualityPolicy.evaluateNetworkLevel(120, 6.2, bandwidthLimited = false, hasSample = true),
    )
    assertEquals(
      NetworkQualityLevel.POOR,
      AdaptiveCallQualityPolicy.evaluateNetworkLevel(90, 0.0, bandwidthLimited = true, hasSample = true),
    )
    assertEquals(
      10.0,
      AdaptiveCallQualityPolicy.computeIntervalPacketLossPercent(deltaLost = 10, deltaReceived = 90),
      0.01,
    )
  }

  @Test
  fun `effective network quality reflects weakest link for either peer`() {
    val remotePoor = NetworkQualityInfo(
      localLevel = NetworkQualityLevel.EXCELLENT,
      remoteLevel = NetworkQualityLevel.POOR,
    )
    assertEquals(NetworkQualityLevel.POOR, remotePoor.effectiveLevel)

    val localFair = NetworkQualityInfo(
      localLevel = NetworkQualityLevel.FAIR,
      remoteLevel = NetworkQualityLevel.EXCELLENT,
    )
    assertEquals(NetworkQualityLevel.FAIR, localFair.effectiveLevel)
  }

  @Test
  fun `chunk assembly buffer tracks buffered bytes and clears on cleanup`() {
    val buf = ChunkAssemblyBuffer(
      messageId = "m1",
      conversationId = "dm_peer1",
      senderId = "peer1",
      senderName = "Peer",
      fileId = "f1",
      fileName = "doc.pdf",
      mimeType = "application/pdf",
      isVoiceNote = false,
      durationSeconds = 0L,
      timestampMillis = 1234L,
      totalChunks = 2,
    )
    buf.putChunk(0, ByteArray(1024) { 1 })
    assertEquals(1024L, buf.currentBufferedBytes())
    buf.clear()
    assertEquals(0L, buf.currentBufferedBytes())
  }

  @Test
  fun `localized pause camera and network status strings exist in arabic and english`() {
    val ar = stringsFor(AppLanguage.ARABIC)
    val en = stringsFor(AppLanguage.ENGLISH)
    assertTrue(ar.extra.pauseCameraAudioOnlyBtn.isNotBlank())
    assertTrue(ar.extra.netQualityWeakAudioPriority.isNotBlank())
    assertTrue(ar.extra.netQualityRemoteWeak.isNotBlank())
    assertTrue(en.extra.pauseCameraAudioOnlyBtn.isNotBlank())
    assertTrue(en.extra.netQualityWeakAudioPriority.isNotBlank())
    assertTrue(en.extra.netQualityRemoteWeak.isNotBlank())
  }
}
