package com.example.signaling

import android.content.Context
import android.net.wifi.WifiManager
import android.util.Log
import com.example.model.DecentralizedPeer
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
import org.json.JSONObject
import java.net.DatagramPacket
import java.net.DatagramSocket
import java.net.InetAddress
import java.net.InetSocketAddress
import java.net.NetworkInterface
import java.net.SocketTimeoutException
import java.util.concurrent.ConcurrentHashMap

/**
 * Automatic UDP broadcast discovery for peers on the same Wi-Fi / LAN router (similar to Jami LAN discovery).
 */
class LanDiscoveryService(context: Context) {
  private val appContext = context.applicationContext
  private val exceptionHandler = CoroutineExceptionHandler { _, throwable ->
    Log.w("LanDiscoveryService", "Discovery coroutine error: ${throwable.message}", throwable)
  }
  private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO + exceptionHandler)

  private var listenSocket: DatagramSocket? = null
  private var listenJob: Job? = null
  private var beaconJob: Job? = null
  private var multicastLock: WifiManager.MulticastLock? = null

  private val seenPeers = ConcurrentHashMap<String, Pair<DecentralizedPeer, Long>>()

  private val _discoveredPeers = MutableStateFlow<List<DecentralizedPeer>>(emptyList())
  val discoveredPeers: StateFlow<List<DecentralizedPeer>> = _discoveredPeers.asStateFlow()

  private data class StartConfig(
    val myPeerId: String,
    val displayName: String,
    val publicKeyBase64: String,
    val wsPort: Int,
  )

  @Volatile
  private var isRunning = false

  @Volatile
  private var pausedForBackground = false

  @Volatile
  private var lastStartConfig: StartConfig? = null

  fun start(
    myPeerId: String,
    displayName: String,
    publicKeyBase64: String,
    wsPort: Int,
  ) {
    if (myPeerId.isBlank()) return
    val config = StartConfig(
      myPeerId = myPeerId,
      displayName = displayName,
      publicKeyBase64 = publicKeyBase64,
      wsPort = wsPort,
    )
    lastStartConfig = config
    if (pausedForBackground) {
      // Do not acquire MulticastLock or emit UDP beacons while paused in idle background
      return
    }
    startInternal(config)
  }

  fun setBackgroundIdle(idle: Boolean) {
    if (idle) {
      pauseForBackground()
    } else {
      resumeFromBackground()
    }
  }

  fun pauseForBackground() {
    pausedForBackground = true
    stopSocketsAndLocks(clearDiscovered = false)
  }

  fun resumeFromBackground() {
    val wasPaused = pausedForBackground
    pausedForBackground = false
    val config = lastStartConfig ?: return
    if (wasPaused || !isRunning) {
      startInternal(config)
    }
  }

  fun isDiscoveryRunning(): Boolean = isRunning

  fun isMulticastLockHeld(): Boolean = multicastLock?.isHeld == true

  private fun startInternal(config: StartConfig) {
    stopSocketsAndLocks(clearDiscovered = true)
    isRunning = true

    runCatching {
      val wifi = appContext.getSystemService(Context.WIFI_SERVICE) as? WifiManager
      multicastLock = wifi?.createMulticastLock("MirsalLanDiscovery")?.apply {
        setReferenceCounted(false)
        acquire()
      }
    }

    listenJob = scope.launch {
      var errorAttempt = 0
      try {
        val socket = DatagramSocket(null).apply {
          reuseAddress = true
          broadcast = true
          soTimeout = 2500
          bind(InetSocketAddress(DISCOVERY_PORT))
        }
        listenSocket = socket
        val buffer = ByteArray(4096)

        while (isActive && isRunning && !pausedForBackground && !socket.isClosed) {
          try {
            val packet = DatagramPacket(buffer, buffer.size)
            socket.receive(packet)
            errorAttempt = 0
            val payload = String(packet.data, 0, packet.length, Charsets.UTF_8)
            val obj = runCatching { JSONObject(payload) }.getOrNull() ?: continue
            if (obj.safeString("kind") != "mirsal_beacon") continue
            val peerId = obj.safeString("peerId").trim().lowercase()
            if (peerId.isEmpty() || peerId.length > 64 || peerId == config.myPeerId.lowercase()) continue
            if (!PEER_ID_PATTERN.matches(peerId)) continue

            val senderIp = packet.address?.hostAddress ?: obj.safeString("ip").take(64)
            val peerPort = obj.safeInt("wsPort", config.wsPort).takeIf { it in 1..65535 } ?: config.wsPort
            val peer = DecentralizedPeer(
              peerId = peerId,
              displayName = obj.safeString("name", "مستخدم محلي").take(64),
              publicKeyBase64 = obj.safeString("pubKey", "").take(512),
              isTrusted = false,
              lastKnownLanIp = senderIp,
              lanWsPort = peerPort,
              isOnlineOnLan = true,
            )
            if (seenPeers.size < 64 || seenPeers.containsKey(peerId)) {
              seenPeers[peerId] = peer to System.currentTimeMillis()
              publishFreshPeers()
            }
          } catch (_: SocketTimeoutException) {
            errorAttempt = 0
            pruneStalePeers()
          } catch (_: Exception) {
            pruneStalePeers()
            if (!isRunning || pausedForBackground || socket.isClosed) break
            val backoffMs = ReconnectBackoffPolicy.nextDelayMillis(errorAttempt, pausedForBackground)
            errorAttempt++
            delay(backoffMs)
          }
        }
      } catch (_: Exception) {
        // Discovery socket unavailable
      }
    }

    beaconJob = scope.launch {
      while (isActive && isRunning && !pausedForBackground) {
        runCatching {
          val localIp = SignalingCodec.getLocalWifiIpAddress()
          val beacon = JSONObject().apply {
            put("kind", "mirsal_beacon")
            put("peerId", config.myPeerId)
            put("name", config.displayName)
            put("pubKey", config.publicKeyBase64)
            put("ip", localIp)
            put("wsPort", config.wsPort)
            put("ts", System.currentTimeMillis())
          }.toString().toByteArray(Charsets.UTF_8)

          DatagramSocket().use { sender ->
            sender.broadcast = true
            val targets = collectBroadcastAddresses()
            for (addr in targets) {
              runCatching {
                sender.send(DatagramPacket(beacon, beacon.size, addr, DISCOVERY_PORT))
              }
            }
          }
        }
        pruneStalePeers()
        delay(BEACON_INTERVAL_MS)
      }
    }
  }

  private fun collectBroadcastAddresses(): List<InetAddress> {
    val set = linkedSetOf<InetAddress>()
    runCatching { set.add(InetAddress.getByName("255.255.255.255")) }
    runCatching {
      val interfaces = NetworkInterface.getNetworkInterfaces()?.toList().orEmpty()
      for (iface in interfaces) {
        if (!iface.isUp || iface.isLoopback) continue
        for (ia in iface.interfaceAddresses) {
          ia.broadcast?.let { set.add(it) }
        }
      }
    }
    return set.toList()
  }

  private fun pruneStalePeers() {
    val cutoff = System.currentTimeMillis() - PEER_TTL_MS
    val changed = seenPeers.entries.removeIf { it.value.second < cutoff }
    if (changed) publishFreshPeers()
  }

  private fun publishFreshPeers() {
    val next = seenPeers.values
      .map { it.first }
      .sortedBy { it.displayName }
    if (_discoveredPeers.value != next) {
      _discoveredPeers.value = next
    }
  }

  private fun stopSocketsAndLocks(clearDiscovered: Boolean) {
    isRunning = false
    beaconJob?.cancel()
    beaconJob = null
    listenJob?.cancel()
    listenJob = null
    runCatching { listenSocket?.close() }
    listenSocket = null
    runCatching {
      if (multicastLock?.isHeld == true) multicastLock?.release()
    }
    multicastLock = null
    if (clearDiscovered) {
      seenPeers.clear()
      _discoveredPeers.value = emptyList()
    }
  }

  fun stop() {
    pausedForBackground = false
    lastStartConfig = null
    stopSocketsAndLocks(clearDiscovered = true)
  }

  fun dispose() {
    stop()
    runCatching { scope.cancel() }
  }

  companion object {
    private const val DISCOVERY_PORT = 45678
    private const val BEACON_INTERVAL_MS = 4500L
    private const val PEER_TTL_MS = 14000L
    private val PEER_ID_PATTERN = Regex("^[a-z0-9_-]{4,64}$")
  }
}
