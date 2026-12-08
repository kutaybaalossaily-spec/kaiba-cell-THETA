package com.example

import com.example.webrtc.SmartTurnSelector
import com.example.webrtc.TurnServerCandidate
import kotlinx.coroutines.runBlocking
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertTrue
import org.junit.Test
import java.net.DatagramPacket
import java.net.DatagramSocket
import java.net.InetAddress
import kotlin.concurrent.thread

class SmartTurnSelectorTest {

  @Test
  fun `free turn server list contains all expected servers and credentials`() {
    val servers = SmartTurnSelector.FREE_TURN_SERVERS
    val urls = servers.map { it.url }

    assertTrue(urls.contains("turn:openrelay.metered.ca:80"))
    assertTrue(urls.contains("turn:openrelay.metered.ca:443"))
    assertTrue(urls.contains("turn:relay1.expressturn.com:3478"))
    assertTrue(urls.contains("turn:turn.jami.net:3478"))

    val openRelay80 = servers.first { it.url == "turn:openrelay.metered.ca:80" }
    assertEquals("openrelayproject", openRelay80.username)
    assertEquals("openrelayproject", openRelay80.password)
    assertEquals(80, openRelay80.port)

    val openRelay443 = servers.first { it.url == "turn:openrelay.metered.ca:443" }
    assertEquals("openrelayproject", openRelay443.username)
    assertEquals("openrelayproject", openRelay443.password)
    assertEquals(443, openRelay443.port)

    val jami = servers.first { it.url == "turn:turn.jami.net:3478" }
    assertEquals("ring", jami.username)
    assertEquals("ring", jami.password)
    assertEquals(3478, jami.port)
  }

  @Test
  fun `buildStunBindingRequest produces valid 20-byte RFC 5389 STUN header`() {
    val req = SmartTurnSelector.buildStunBindingRequest()
    assertEquals(20, req.size)
    assertEquals(0x00.toByte(), req[0])
    assertEquals(0x01.toByte(), req[1])
    assertEquals(0x00.toByte(), req[2])
    assertEquals(0x00.toByte(), req[3])
    assertEquals(0x21.toByte(), req[4])
    assertEquals(0x12.toByte(), req[5])
    assertEquals(0xA4.toByte(), req[6])
    assertEquals(0x42.toByte(), req[7])
  }

  @Test
  fun `rankTurnServers selects fastest responding UDP STUN server`() = runBlocking {
    val fastSocket = DatagramSocket(0, InetAddress.getByName("127.0.0.1"))
    val slowSocket = DatagramSocket(0, InetAddress.getByName("127.0.0.1"))
    val closedSocket = DatagramSocket(0, InetAddress.getByName("127.0.0.1"))
    val unreachablePort = closedSocket.localPort
    closedSocket.close()

    val fastThread = thread(start = true, isDaemon = true) {
      runCatching {
        val buf = ByteArray(256)
        val packet = DatagramPacket(buf, buf.size)
        fastSocket.receive(packet)
        val resp = SmartTurnSelector.buildStunBindingRequest().apply {
          this[0] = 0x01
          this[1] = 0x01
        }
        fastSocket.send(DatagramPacket(resp, resp.size, packet.address, packet.port))
      }
    }

    val slowThread = thread(start = true, isDaemon = true) {
      runCatching {
        val buf = ByteArray(256)
        val packet = DatagramPacket(buf, buf.size)
        slowSocket.receive(packet)
        Thread.sleep(90L)
        val resp = SmartTurnSelector.buildStunBindingRequest().apply {
          this[0] = 0x01
          this[1] = 0x01
        }
        slowSocket.send(DatagramPacket(resp, resp.size, packet.address, packet.port))
      }
    }

    try {
      val candidates = listOf(
        TurnServerCandidate("turn:127.0.0.1:$unreachablePort", "127.0.0.1", unreachablePort, "u", "p"),
        TurnServerCandidate("turn:127.0.0.1:${slowSocket.localPort}", "127.0.0.1", slowSocket.localPort, "u", "p"),
        TurnServerCandidate("turn:127.0.0.1:${fastSocket.localPort}", "127.0.0.1", fastSocket.localPort, "u", "p"),
      )

      val ranked = SmartTurnSelector.rankTurnServers(candidates = candidates, timeoutMs = 400)
      assertTrue("Expected at least 2 responsive loopback servers", ranked.size >= 2)
      val fastest = ranked.firstOrNull()
      assertNotNull(fastest)
      assertEquals("turn:127.0.0.1:${fastSocket.localPort}", fastest?.candidate?.url)
      assertTrue(ranked[0].latencyMs <= ranked[1].latencyMs)
    } finally {
      runCatching { fastSocket.close() }
      runCatching { slowSocket.close() }
      fastThread.join(500L)
      slowThread.join(500L)
    }
  }

  @Test
  fun `ui state exposes custom turn fields and localized labels`() {
    val defaultState = com.example.model.MirsalUiState()
    assertEquals("", defaultState.customTurnUrl)
    assertEquals("", defaultState.customTurnUsername)
    assertEquals("", defaultState.customTurnPassword)

    val customState = defaultState.copy(
      customTurnUrl = "turn:global.relay.metered.ca:80",
      customTurnUsername = "user123",
      customTurnPassword = "secret",
    )
    assertEquals("turn:global.relay.metered.ca:80", customState.customTurnUrl)
    assertEquals("user123", customState.customTurnUsername)
    assertEquals("secret", customState.customTurnPassword)

    val ar = com.example.ui.theme.stringsFor(com.example.model.AppLanguage.ARABIC)
    assertEquals("إعدادات خادم TURN المخصص", ar.extra.customTurnSectionTitle)
    assertEquals("حفظ إعدادات TURN", ar.extra.saveTurnSettingsBtn)
    assertEquals("turn:global.relay.metered.ca:80", ar.extra.customTurnUrlPlaceholder)
  }
}
