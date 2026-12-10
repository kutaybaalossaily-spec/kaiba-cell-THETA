package com.example

import android.content.Context
import androidx.test.core.app.ApplicationProvider
import com.example.service.NativeBackgroundBridge
import com.example.signaling.LanDiscoveryService
import com.example.signaling.ReconnectBackoffPolicy
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner
import org.robolectric.annotation.Config

@RunWith(RobolectricTestRunner::class)
@Config(sdk = [36])
class BackgroundPowerPolicyTest {

  @Test
  fun `exponential backoff scales 5s to 10s to 30s and caps in foreground`() {
    assertEquals(5_000L, ReconnectBackoffPolicy.nextDelayMillis(0, idleInBackground = false))
    assertEquals(10_000L, ReconnectBackoffPolicy.nextDelayMillis(1, idleInBackground = false))
    assertEquals(30_000L, ReconnectBackoffPolicy.nextDelayMillis(2, idleInBackground = false))
    assertEquals(30_000L, ReconnectBackoffPolicy.nextDelayMillis(5, idleInBackground = false))
  }

  @Test
  fun `exponential backoff scales up to 60s when idle in background`() {
    assertEquals(10_000L, ReconnectBackoffPolicy.nextDelayMillis(0, idleInBackground = true))
    assertEquals(20_000L, ReconnectBackoffPolicy.nextDelayMillis(1, idleInBackground = true))
    assertEquals(60_000L, ReconnectBackoffPolicy.nextDelayMillis(2, idleInBackground = true))
    assertEquals(60_000L, ReconnectBackoffPolicy.nextDelayMillis(10, idleInBackground = true))
  }

  @Test
  fun `native background bridge does not throttle while active call or transfer is running`() {
    val ctx = ApplicationProvider.getApplicationContext<Context>()

    // Idle in background -> throttled, no active work
    NativeBackgroundBridge.updateTaskState(
      context = ctx,
      inForeground = false,
      hasActiveCall = false,
      hasActiveTransfer = false,
    )
    assertFalse(NativeBackgroundBridge.hasActiveBackgroundWork())
    assertTrue(NativeBackgroundBridge.shouldThrottleBackground())

    // Active file transfer in background -> allowed to continue without throttling
    NativeBackgroundBridge.updateTaskState(
      context = ctx,
      inForeground = false,
      hasActiveCall = false,
      hasActiveTransfer = true,
    )
    assertTrue(NativeBackgroundBridge.hasActiveBackgroundWork())
    assertFalse(NativeBackgroundBridge.shouldThrottleBackground())

    // File transfer finishes while still in background -> immediately throttled again
    NativeBackgroundBridge.updateTaskState(
      context = ctx,
      inForeground = false,
      hasActiveCall = false,
      hasActiveTransfer = false,
    )
    assertFalse(NativeBackgroundBridge.hasActiveBackgroundWork())
    assertTrue(NativeBackgroundBridge.shouldThrottleBackground())

    // Foreground -> not throttled
    NativeBackgroundBridge.updateTaskState(
      context = ctx,
      inForeground = true,
      hasActiveCall = false,
      hasActiveTransfer = false,
    )
    assertFalse(NativeBackgroundBridge.shouldThrottleBackground())
  }

  @Test
  fun `lan discovery stops beacons and releases multicast lock when paused for background`() {
    val ctx = ApplicationProvider.getApplicationContext<Context>()
    val discovery = LanDiscoveryService(ctx)
    try {
      discovery.start(
        myPeerId = "peer_alpha_1",
        displayName = "Alpha",
        publicKeyBase64 = "pub123",
        wsPort = 8765,
      )
      assertTrue(discovery.isDiscoveryRunning())

      discovery.setBackgroundIdle(true)
      assertFalse(discovery.isDiscoveryRunning())
      assertFalse(discovery.isMulticastLockHeld())

      // Calling start while paused in background must NOT restart UDP/MulticastLock
      discovery.start(
        myPeerId = "peer_alpha_1",
        displayName = "Alpha",
        publicKeyBase64 = "pub123",
        wsPort = 8765,
      )
      assertFalse(discovery.isDiscoveryRunning())
      assertFalse(discovery.isMulticastLockHeld())

      // Returning to foreground resumes cleanly with saved config
      discovery.setBackgroundIdle(false)
      assertTrue(discovery.isDiscoveryRunning())
    } finally {
      discovery.dispose()
    }
  }
}
