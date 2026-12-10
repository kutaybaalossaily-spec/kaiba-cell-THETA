package com.example.service

import android.Manifest
import android.annotation.SuppressLint
import android.content.ComponentName
import android.content.Context
import android.content.pm.PackageManager
import android.net.ConnectivityManager
import android.net.Network
import android.net.NetworkCapabilities
import android.net.NetworkRequest
import android.net.Uri
import android.os.Build
import android.os.Bundle
import android.telecom.DisconnectCause
import android.telecom.PhoneAccount
import android.telecom.PhoneAccountHandle
import android.telecom.TelecomManager
import android.telecom.VideoProfile
import android.widget.Toast
import androidx.core.app.NotificationManagerCompat
import androidx.core.content.ContextCompat
import com.example.crypto.DecentralizedIdentityCrypto
import com.example.crypto.LocalCryptoIdentity
import com.example.data.DecentralizedRepository
import com.example.data.SubscriberRepository
import com.example.data.WorkspaceRepository
import com.example.data.WorkspaceSnapshot
import com.example.data.local.ConversationRepository
import com.example.data.local.KaibaRoomDatabase
import com.example.data.local.PendingMessageEntity
import com.example.data.local.PendingMessageRepository
import com.example.data.local.deterministicDirectConversationId
import com.example.data.local.normalizeDirectPeerId
import com.example.media.MediaDeviceEnumerator
import com.example.media.VoiceNotePlayer
import com.example.media.VoiceNoteRecorder
import com.example.model.AppLanguage
import com.example.model.AppThemeMode
import com.example.model.AttachmentInfo
import com.example.model.BlockedPeer
import com.example.model.CallLifecycleState
import com.example.model.CallParticipant
import com.example.model.CallRosterMember
import com.example.model.CallState
import com.example.model.ChatMessage
import com.example.model.ConnectionStatus
import com.example.model.ConversationThread
import com.example.model.ConversationType
import com.example.model.DecentralizedPeer
import com.example.model.IceServerSettings
import com.example.model.InAppMessageBanner
import com.example.model.IncomingCallPrompt
import com.example.model.MessageDeliveryState
import com.example.model.MirsalUiState
import com.example.model.NetworkPathType
import com.example.model.PendingRequest
import com.example.model.PresenceStatus
import com.example.model.SettingsTab
import com.example.model.SignalingListenerStatus
import com.example.model.SignalingTransportMode
import com.example.model.SwarmMember
import com.example.model.VideoQuality
import com.example.model.VideoQualityMode
import com.example.model.VoiceRecordingState
import com.example.notifications.CallerDisplayNameResolver
import com.example.notifications.DeviceNotificationAdapter
import com.example.notifications.IncomingCallFloatingOverlay
import com.example.signaling.DecentralizedMeshSignaling
import com.example.signaling.LanDiscoveryService
import com.example.signaling.LocalLanWebSocketServer
import com.example.signaling.MeshSignalEvent
import com.example.signaling.SignalingCodec
import com.example.signaling.SignalingEvent
import com.example.signaling.WebSocketSignalingTransport
import com.example.signaling.safeString
import com.example.telecom.KaibaConnection
import com.example.telecom.KaibaConnectionService
import com.example.ui.theme.formatAttachmentKindLabel
import com.example.ui.theme.stringsFor
import com.example.webrtc.FileTransferOutcome
import com.example.webrtc.WebRtcEngine
import com.example.webrtc.WebRtcEvent
import android.util.Log
import kotlinx.coroutines.CoroutineExceptionHandler
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.SharingStarted
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.onEach
import kotlinx.coroutines.flow.stateIn
import kotlinx.coroutines.flow.update
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.sync.withPermit
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import org.json.JSONArray
import org.json.JSONObject
import org.webrtc.PeerConnection
import org.webrtc.SessionDescription
import java.io.File
import java.net.Inet4Address
import java.net.NetworkInterface
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicBoolean

/**
 * Evaluates effective peer presence from real transport liveness (DataChannel, LAN, or fresh signaling activity)
 * to prevent stale "ONLINE" status after silent network disconnects.
 */
internal object PresenceLivenessPolicy {
  const val PRESENCE_STALE_TIMEOUT_MS = 22_000L

  fun evaluateEffectivePresence(
    currentPresence: PresenceStatus,
    isDataChannelOpen: Boolean,
    isOnLan: Boolean,
    hasActiveSignalingTransport: Boolean,
    lastActivityAtMs: Long,
    nowMs: Long,
  ): PresenceStatus {
    if (isDataChannelOpen || isOnLan) return PresenceStatus.ONLINE
    if (currentPresence == PresenceStatus.OFFLINE) return PresenceStatus.OFFLINE
    if (!hasActiveSignalingTransport) return PresenceStatus.OFFLINE
    val elapsed = if (lastActivityAtMs > 0L) nowMs - lastActivityAtMs else Long.MAX_VALUE
    return if (elapsed <= PRESENCE_STALE_TIMEOUT_MS) currentPresence else PresenceStatus.OFFLINE
  }
}

/**
 * Process-scoped core engine for Kaiba Cell.
 */
class KaibaCellEngine private constructor(private val appContext: Context) {

  private val engineExceptionHandler = CoroutineExceptionHandler { _, throwable ->
    Log.e("KaibaCellEngine", "Uncaught engine coroutine error: ${throwable.message}", throwable)
  }
  private val engineScope = CoroutineScope(SupervisorJob() + Dispatchers.Main.immediate + engineExceptionHandler)
  @OptIn(kotlinx.coroutines.ExperimentalCoroutinesApi::class)
  private val mediaDispatcher = Dispatchers.Default.limitedParallelism(1)

  private val subscriberRepo = SubscriberRepository(appContext)
  private val decentralizedRepo = DecentralizedRepository(appContext)
  private val workspaceRepo = WorkspaceRepository(appContext)
  private val conversationRepo by lazy {
    ConversationRepository(KaibaRoomDatabase.getInstance(appContext).conversationDao())
  }
  private val pendingMessageRepo by lazy {
    PendingMessageRepository(KaibaRoomDatabase.getInstance(appContext).pendingMessageDao())
  }
  val webRtcEngine = WebRtcEngine(appContext)
  private val wsTransport = WebSocketSignalingTransport()
  private val localWsServer = LocalLanWebSocketServer()
  private val lanDiscovery = LanDiscoveryService(appContext)
  private val meshSignaling = DecentralizedMeshSignaling()
  private val voiceRecorder = VoiceNoteRecorder(appContext)
  private val voicePlayer = VoiceNotePlayer(appContext)
  private val notificationAdapter = DeviceNotificationAdapter(appContext)

  private val _uiState = MutableStateFlow(MirsalUiState())
  val uiState: StateFlow<MirsalUiState> = _uiState.asStateFlow()

  private val roomConversationsCache = ConcurrentHashMap<String, ConversationThread>()
  val conversationsFromDb: StateFlow<List<ConversationThread>> =
    conversationRepo.conversationsFlow
      .onEach { list ->
        roomConversationsCache.clear()
        list.forEach { roomConversationsCache[it.id] = it }
      }
      .stateIn(engineScope, SharingStarted.Eagerly, emptyList())

  private var localIdentity: LocalCryptoIdentity? = null
  private val meshTargetPublicKeys = ConcurrentHashMap<String, String>()
  private val peerOfferConversationMap = ConcurrentHashMap<String, String>()
  private val acceptedCallPeers = ConcurrentHashMap<String, String>()
  private val outgoingCallTargets = ConcurrentHashMap<String, Boolean>()
  private val pendingCallRosters = ConcurrentHashMap<String, List<CallRosterMember>>()
  private val pendingAttachmentBytesCache = ConcurrentHashMap<String, ByteArray>()
  private val pendingOutgoingQueue = ConcurrentHashMap<String, PendingMessageEntity>()
  private val lastPeerActivityMillis = ConcurrentHashMap<String, Long>()
  private val pendingAutoOfferPeers = CopyOnWriteArrayList<String>()
  private val autoPairingInFlight = ConcurrentHashMap<String, Long>()
  private val processedReactionEvents = ConcurrentHashMap<String, Long>()
  private val workspacePersistMutex = Mutex()
  private var persistDebounceJob: Job? = null
  private val fileTransferSemaphore = Semaphore(2)
  private val isFlushingTextOutgoing = AtomicBoolean(false)
  private val pendingTextFlushRequested = AtomicBoolean(false)
  private val isFlushingFileOutgoing = AtomicBoolean(false)
  private val pendingFileFlushRequested = AtomicBoolean(false)
  private val activeFileTransferJobs = ConcurrentHashMap<String, Job>()
  @Volatile
  private var connectivityCallbackRegistered = false
  @Volatile
  private var networkCallback: ConnectivityManager.NetworkCallback? = null
  @Volatile
  private var wifiNetworkCallback: ConnectivityManager.NetworkCallback? = null
  private var callTimerJob: Job? = null
  private var callTimeoutJob: Job? = null
  private var ringingTimeoutJob: Job? = null
  private var incomingConnectTimeoutJob: Job? = null
  private var mediaActivationJob: Job? = null
  private var voiceRecTimerJob: Job? = null
  private var bannerDismissJob: Job? = null
  private var statusBannerDismissJob: Job? = null
  private var groupCallNoticeJob: Job? = null
  private var localTypingIdleJob: Job? = null
  private var disappearingCleanupJob: Job? = null
  private var presenceWatchdogJob: Job? = null
  private var audioWatchdogJob: Job? = null
  private var lastTypingSentAtMillis: Long = 0L
  private var lastTypingSentConvId: String = ""
  private val remoteTypingExpiryJobs = ConcurrentHashMap<String, Job>()
  private var pendingMeshTargetPeerId: String = ""
  private var pendingMeshTargetPublicKey: String = ""
  private var pendingAutoOfferForWs = false

  @Volatile
  private var isAppInForeground = false

  // ✅ FIX #2: متغير لتمييز من بدأ المكالمة
  @Volatile
  private var isCurrentCallInitiator = false

  @Volatile
  private var pendingLaunchConversationId: String? = null

  @Volatile
  private var pendingInviteDeepLinkUri: String? = null

  private val telecomManager: TelecomManager? =
    runCatching { appContext.getSystemService(Context.TELECOM_SERVICE) as? TelecomManager }.getOrNull()
  private val phoneAccountHandle: PhoneAccountHandle by lazy {
    PhoneAccountHandle(ComponentName(appContext, KaibaConnectionService::class.java), KAIBA_PHONE_ACCOUNT_ID)
  }
  private val activeTelecomConnections = ConcurrentHashMap<String, KaibaConnection>()
  private val inFlightInviteCallIds = ConcurrentHashMap.newKeySet<String>()
  @Volatile
  private var activeTelecomConnection: KaibaConnection? = null

  @Volatile
  private var lastNetworkQualityUiUpdateMs: Long = 0L
  @Volatile
  private var lastRemoteNetQualityUiUpdateMs: Long = 0L

  companion object {
    private const val CALL_RING_TIMEOUT_MS = 30_000L
    private const val INCOMING_RING_BACKUP_TIMEOUT_MS = 32_000L
    private const val INCOMING_CONNECT_TIMEOUT_MS = 15_000L
    private const val AUTO_PAIR_COOLDOWN_MS = 4_000L
    private const val MAX_FILE_TRANSFER_BYTES = 20L * 1024L * 1024L
    private const val FILE_SEND_TIMEOUT_MS = 60_000L
    private const val MAX_FILE_FLUSH_RETRIES = 3
    private const val UI_EVENT_THROTTLE_MS = 300L
    private const val KAIBA_PHONE_ACCOUNT_ID = "kaiba_cell_self_managed_account"
    private const val KAIBA_CALL_URI_SCHEME = "kaibacell"

    @Volatile
    private var instance: KaibaCellEngine? = null

    fun getInstance(context: Context): KaibaCellEngine {
      return instance ?: synchronized(this) {
        instance ?: KaibaCellEngine(context.applicationContext).also { instance = it }
      }
    }

    fun startIfAutoLoginEnabled(context: Context) {
      getInstance(context).ensureStartedInBackground()
    }
  }

  init {
    pendingLaunchConversationId = null
    ensureTelecomPhoneAccountRegistered()
    engineScope.launch(Dispatchers.IO) {
      subscriberRepo.ensureSeeded()
      val identity = decentralizedRepo.getOrCreateIdentity()
      localIdentity = identity

      val roomConvs = conversationRepo.getAllConversations()
      val snapshot = workspaceRepo.loadWorkspace()
      val initialContacts = decentralizedRepo.getContacts()
      val initialBlocked = decentralizedRepo.getBlockedPeers()
      val savedAutoLogin = subscriberRepo.autoLoginEnabledFlow.first()
      val savedName = subscriberRepo.lastDisplayNameFlow.first()
      val savedCode = subscriberRepo.lastSubscriberCodeFlow.first()
      val savedCell = subscriberRepo.lastCellKeyFlow.first()
      val savedAlias = decentralizedRepo.aliasFlow.first()
      val savedAvatarUri = decentralizedRepo.profileImageUriFlow.first()
      val savedLanguage = decentralizedRepo.appLanguageFlow.first()
      val savedTheme = decentralizedRepo.themeModeFlow.first()
      val savedAppLockEnabled = decentralizedRepo.appLockEnabledFlow.first()
      val savedHasPin = decentralizedRepo.hasAppLockPinFlow.first()
      val initialNotifSettings = decentralizedRepo.notificationSettingsFlow.first().copy(
        hasNotificationPermission = notificationAdapter.hasNotificationPermission(),
        hasOverlayPermission = notificationAdapter.hasOverlayPermission(),
        hasFullScreenIntentPermission = notificationAdapter.hasFullScreenIntentPermission(),
      )
      val initialBootstrapUrl = decentralizedRepo.getCustomBootstrapUrl()
      val initialIceSettings = decentralizedRepo.iceSettingsFlow.first()
      webRtcEngine.updateIceSettings(initialIceSettings)
      val initialLocalWifi = isWifiOrHotspotConnected()
      notificationAdapter.ensureChannelsCreated(savedLanguage)
      val nowInit = System.currentTimeMillis()
      val dedupedSnapshot = workspaceRepo.deduplicateWorkspaceSnapshot(
        snapshot.copy(conversations = (roomConvs + snapshot.conversations))
      )
      val (cleanedConvsRaw, cleanedMsgs, expiredFiles) = stripExpiredMessages(
        conversations = dedupedSnapshot.conversations,
        messagesByConversation = dedupedSnapshot.messagesByConversation,
        nowMillis = nowInit,
      )
      val cleanedConvs = resetTransientPresenceToOfflineIfNotLive(cleanedConvsRaw)
      roomConversationsCache.clear()
      cleanedConvs.forEach { roomConversationsCache[it.id] = it }
      conversationRepo.syncConversationsSnapshot(cleanedConvs)
      val mergedInitialContacts = mergeContactLists(
        saved = initialContacts.map { it.copy(presence = PresenceStatus.OFFLINE) },
        current = _uiState.value.contacts,
        directConvs = cleanedConvs,
        blockedPeers = initialBlocked,
        myPeerId = identity.peerId,
      )

      _uiState.update { state ->
        state.copy(
          displayName = savedName.ifBlank { state.displayName },
          currentSubscriberCode = savedCode.ifBlank { state.currentSubscriberCode },
          cellKey = savedCell.ifBlank { state.cellKey },
          alias = savedAlias.ifBlank { state.alias },
          profileImageUri = savedAvatarUri,
          appLanguage = savedLanguage,
          themeMode = savedTheme,
          conversations = sortConversations(cleanedConvs),
          messagesByConversation = cleanedMsgs,
          pendingRequests = dedupedSnapshot.pendingRequests,
          contacts = mergedInitialContacts,
          blockedPeers = initialBlocked,
          activeConversationId = null,
          notificationSettings = initialNotifSettings,
          appLockEnabled = savedAppLockEnabled,
          hasAppLockPin = savedHasPin,
          customTurnUrl = initialIceSettings.customTurnUrl,
          customTurnUsername = initialIceSettings.customTurnUsername,
          customTurnPassword = initialIceSettings.customTurnCredential,
          signaling = state.signaling.copy(
            customBootstrapUrl = initialBootstrapUrl,
            wsServerUrlInput = initialBootstrapUrl.ifBlank { state.signaling.wsServerUrlInput },
            iceSettings = initialIceSettings,
            isLocalNetworkConnected = initialLocalWifi,
          ),
          isPreferencesHydrated = true,
        )
      }
      if (expiredFiles.isNotEmpty() || cleanedMsgs != snapshot.messagesByConversation) {
        deleteAttachmentFilesAsync(expiredFiles)
        persistWorkspaceAsync()
      }
      updateShareableCard(identity, _uiState.value.displayName, _uiState.value.alias)
      hydratePendingOutgoingQueue(cleanedMsgs)

      if (savedAutoLogin && savedName.isNotBlank() && savedCode.isNotBlank()) {
        unlockRoom()
      }

      launch {
        subscriberRepo.subscribersFlow.collect { list ->
          _uiState.update { it.copy(authorizedSubscribers = list) }
        }
      }
      launch {
        subscriberRepo.lastDisplayNameFlow.collect { name ->
          if (_uiState.value.displayName.isBlank() && name.isNotBlank()) {
            _uiState.update { it.copy(displayName = name) }
            localIdentity?.let { updateShareableCard(it, name, _uiState.value.alias) }
          }
        }
      }
      launch {
        subscriberRepo.lastSubscriberCodeFlow.collect { code ->
          if (_uiState.value.currentSubscriberCode.isBlank() && code.isNotBlank()) {
            _uiState.update { it.copy(currentSubscriberCode = code) }
          }
        }
      }
      launch {
        subscriberRepo.lastCellKeyFlow.collect { cellKey ->
          if (_uiState.value.cellKey.isBlank() && cellKey.isNotBlank()) {
            _uiState.update { it.copy(cellKey = cellKey) }
          }
        }
      }
      launch {
        decentralizedRepo.aliasFlow.collect { alias ->
          _uiState.update { it.copy(alias = alias) }
          localIdentity?.let { updateShareableCard(it, _uiState.value.displayName, alias) }
        }
      }
      launch {
        decentralizedRepo.profileImageUriFlow.collect { uri ->
          _uiState.update { it.copy(profileImageUri = uri) }
        }
      }
      launch {
        decentralizedRepo.presenceFlow.collect { presence ->
          _uiState.update { it.copy(presence = presence) }
        }
      }
      launch {
        decentralizedRepo.strictAuthorizedOnlyFlow.collect { strict ->
          _uiState.update { it.copy(strictAuthorizedOnly = strict) }
        }
      }
      launch {
        decentralizedRepo.contactsFlow.collect { contacts ->
          _uiState.update { state ->
            val merged = mergeContactLists(
              saved = contacts,
              current = emptyList(),
              directConvs = emptyList(),
              blockedPeers = state.blockedPeers,
              myPeerId = state.myPeerId,
            )
            state.copy(contacts = merged)
          }
        }
      }
      launch {
        decentralizedRepo.blockedPeersFlow.collect { blocked ->
          _uiState.update { it.copy(blockedPeers = blocked) }
        }
      }
      launch {
        decentralizedRepo.appLanguageFlow.collect { lang ->
          _uiState.update { it.copy(appLanguage = lang) }
          notificationAdapter.ensureChannelsCreated(lang)
          updateListenerDiagnostics()
        }
      }
      launch {
        decentralizedRepo.themeModeFlow.collect { mode ->
          _uiState.update { it.copy(themeMode = mode) }
        }
      }
      launch {
        decentralizedRepo.appLockEnabledFlow.collect { enabled ->
          _uiState.update { it.copy(appLockEnabled = enabled) }
        }
      }
      launch {
        decentralizedRepo.hasAppLockPinFlow.collect { hasPin ->
          _uiState.update { it.copy(hasAppLockPin = hasPin) }
        }
      }
      launch {
        decentralizedRepo.relaysFlow.collect { relays ->
          val statusMap = meshSignaling.relayStatusMap.value
          val merged = relays.map { node -> node.copy(isConnected = statusMap[node.url] == true) }
          _uiState.update { state ->
            state.copy(
              signaling = state.signaling.copy(
                relayNodes = merged,
                connectedRelayCount = merged.count { it.isConnected },
              )
            )
          }
          if (_uiState.value.isUnlocked) {
            localIdentity?.let { id ->
              meshSignaling.start(
                identity = id,
                displayName = _uiState.value.displayName,
                relayUrls = relays.filter { it.isEnabled }.map { it.url },
              )
            }
          }
        }
      }
      launch {
        decentralizedRepo.iceSettingsFlow.collect { settings ->
          webRtcEngine.updateIceSettings(settings)
          _uiState.update { state ->
            state.copy(
              customTurnUrl = settings.customTurnUrl,
              customTurnUsername = settings.customTurnUsername,
              customTurnPassword = settings.customTurnCredential,
              signaling = state.signaling.copy(iceSettings = settings),
            )
          }
        }
      }
      launch {
        decentralizedRepo.notificationSettingsFlow.collect { notifSettings ->
          _uiState.update { state ->
            state.copy(
              notificationSettings = notifSettings.copy(
                hasNotificationPermission = notificationAdapter.hasNotificationPermission(),
                hasOverlayPermission = notificationAdapter.hasOverlayPermission(),
                hasFullScreenIntentPermission = notificationAdapter.hasFullScreenIntentPermission(),
              )
            )
          }
        }
      }
      launch {
        decentralizedRepo.customBootstrapUrlFlow.collect { bootstrapUrl ->
          _uiState.update { state ->
            state.copy(
              signaling = state.signaling.copy(
                customBootstrapUrl = bootstrapUrl,
                wsServerUrlInput = if (bootstrapUrl.isNotBlank()) bootstrapUrl else state.signaling.wsServerUrlInput,
              )
            )
          }
        }
      }
    }

    refreshMediaPermissions()
    refreshNotificationPermission()
    refreshMediaDevices()
    refreshLanIp()
    observeWebRtcEvents()
    observeWsEvents()
    observeMeshEvents()
    observeDiscoveryAndRelayStatus()
    observeRemoteMediaState()
    observeNativeBackgroundBridge()
    registerNetworkConnectivityObserver()
    startDisappearingMessagesCleanupJob()
  }

  private fun isEnglish(): Boolean = _uiState.value.appLanguage == AppLanguage.ENGLISH

  private fun canRunWebRtcSessionNow(): Boolean =
    isAppInForeground || isCallInProgress() || webRtcEngine.isCallActive

  fun hasActiveFileTransfer(): Boolean =
    activeFileTransferJobs.isNotEmpty() || webRtcEngine.hasActiveFileTransfers()

  fun hasActiveBackgroundWork(): Boolean =
    isCallInProgress() || webRtcEngine.isCallActive || hasActiveFileTransfer()

  fun ensureStartedInBackground() {
    val state = _uiState.value
    if (state.isUnlocked) {
      val hasActiveWork = hasActiveBackgroundWork()
      val idleBackground = !isAppInForeground && !hasActiveWork
      if (idleBackground) {
        lanDiscovery.setBackgroundIdle(true)
        meshSignaling.setBackgroundIdle(true)
        wsTransport.setBackgroundIdle(true)
      }
      val needsWsReconnect = !wsTransport.currentEndpoint().isNullOrBlank() &&
        !wsTransport.isConnected &&
        !wsTransport.isReconnecting
      val needsMeshReconnect = !meshSignaling.hasAnyConnectedRelay() && !meshSignaling.isAnyRelayReconnecting()
      if (!NativeBackgroundBridge.isKeepAliveActive.value ||
        !localWsServer.isRunning ||
        needsMeshReconnect ||
        needsWsReconnect
      ) {
        reconnectSignalingNow(quiet = true)
      }
      // في الخلفية نكتفي بإرسال الرسائل النصية المعلقة عبر WebSocket/Mesh وحفظ DataStore دون تشغيل PeerConnection
      flushPendingTextMessages()
    }
  }

  private fun observeNativeBackgroundBridge() {
    engineScope.launch {
      NativeBackgroundBridge.isKeepAliveActive.collect { active ->
        _uiState.update { state ->
          state.copy(signaling = state.signaling.copy(isNativeBridgeActive = active))
        }
        updateListenerDiagnostics()
      }
    }
  }

  private fun updateShareableCard(identity: LocalCryptoIdentity, name: String, alias: String) {
    wsTransport.setLocalPeerId(identity.peerId)
    localWsServer.setLocalPeerId(identity.peerId)
    webRtcEngine.setLocalPeerId(identity.peerId)
    val card = DecentralizedIdentityCrypto.encodePeerCard(
      peerId = identity.peerId,
      displayName = name.ifBlank { "مستخدم Kaiba Cell" },
      alias = alias,
      publicKeyBase64 = identity.publicKeyBase64,
    )
    _uiState.update {
      it.copy(
        myPeerId = identity.peerId,
        myPublicKeyBase64 = identity.publicKeyBase64,
        myShareableCard = card,
      )
    }
  }

  private fun directTargetPeerKey(conversationId: String): String? {
    val conv = _uiState.value.conversations.firstOrNull { it.id == conversationId }
    return if (conv?.type == ConversationType.DIRECT) {
      conv.peerId.takeIf { it.isNotBlank() }
    } else null
  }

  private fun sortConversations(list: List<ConversationThread>): List<ConversationThread> {
    return list.sortedWith(
      compareByDescending<ConversationThread> { it.isPinned }
        .thenByDescending { it.lastTimestampMillis }
    )
  }

  private fun persistWorkspaceAsync() {
    persistDebounceJob?.cancel()
    persistDebounceJob = engineScope.launch(Dispatchers.IO) {
      delay(350L)
      persistWorkspaceImmediate()
    }
  }

  private suspend fun persistWorkspaceImmediate() {
    workspacePersistMutex.withLock {
      val state = _uiState.value
      val cleanSnapshot = workspaceRepo.deduplicateWorkspaceSnapshot(
        WorkspaceSnapshot(
          conversations = sortConversations(state.conversations),
          messagesByConversation = state.messagesByConversation,
          pendingRequests = state.pendingRequests,
        )
      )
      workspaceRepo.saveWorkspace(cleanSnapshot)
      conversationRepo.syncConversationsSnapshot(cleanSnapshot.conversations)
    }
  }

  private fun observeDiscoveryAndRelayStatus() {
    engineScope.launch {
      lanDiscovery.discoveredPeers.collect { peers ->
        _uiState.update { state ->
          val lanIds = peers.map { it.peerId.lowercase() }.toSet()
          val updatedConversations = state.conversations.map { conv ->
            if (conv.type != ConversationType.DIRECT || conv.peerId.isBlank()) {
              conv
            } else {
              val isLan = conv.peerId.lowercase() in lanIds
              val isDcOpen = webRtcEngine.isPeerDataChannelOpen(conv.peerId)
              val nextPresence = when {
                isLan || isDcOpen -> PresenceStatus.ONLINE
                conv.presence == PresenceStatus.BUSY -> PresenceStatus.BUSY
                else -> PresenceStatus.OFFLINE
              }
              if (conv.presence != nextPresence) conv.copy(presence = nextPresence) else conv
            }
          }
          val localWifiActive = isWifiOrHotspotConnected() ||
            (peers.isNotEmpty() && state.signaling.localLanIp != "127.0.0.1")
          if (state.lanDiscoveredPeers == peers &&
            updatedConversations == state.conversations &&
            state.signaling.isLocalNetworkConnected == localWifiActive
          ) {
            state
          } else {
            state.copy(
              lanDiscoveredPeers = peers,
              conversations = updatedConversations,
              signaling = state.signaling.copy(isLocalNetworkConnected = localWifiActive),
            )
          }
        }
        if (_uiState.value.isUnlocked && peers.isNotEmpty()) {
          handleAutoLanPeerDiscovery(peers)
        }
      }
    }
    engineScope.launch {
      meshSignaling.relayStatusMap.collect { statusMap ->
        _uiState.update { state ->
          val updatedRelays = state.signaling.relayNodes.map { node ->
            node.copy(isConnected = statusMap[node.url] == true)
          }
          val connectedCount = updatedRelays.count { it.isConnected }
          if (state.signaling.relayNodes == updatedRelays &&
            state.signaling.connectedRelayCount == connectedCount
          ) {
            state
          } else {
            state.copy(
              signaling = state.signaling.copy(
                relayNodes = updatedRelays,
                connectedRelayCount = connectedCount,
              )
            )
          }
        }
        updateListenerDiagnostics()
        if (_uiState.value.isUnlocked && statusMap.values.any { it }) {
          flushPendingTextMessages()
          if (canRunWebRtcSessionNow()) {
            triggerPendingQueuePairing()
          }
        }
      }
    }
  }

  private fun observeRemoteMediaState() {
    engineScope.launch {
      webRtcEngine.hasRemoteVideo.collect { hasVideo ->
        _uiState.update { state ->
          state.copy(callState = state.callState.copy(hasRemoteVideo = hasVideo))
        }
      }
    }
    engineScope.launch {
      webRtcEngine.hasRemoteAudio.collect { hasAudio ->
        _uiState.update { state ->
          state.copy(callState = state.callState.copy(hasRemoteAudio = hasAudio))
        }
      }
    }
    engineScope.launch {
      webRtcEngine.remotePeerMedia.collect { mediaMap ->
        _uiState.update { state ->
          val updatedParticipants = state.callState.participants.map { participant ->
            if (participant.isLocal) {
              participant
            } else {
              val media = mediaMap[participant.peerId]
                ?: mediaMap[participant.peerId.trim().lowercase()]
                ?: if (!state.callState.isGroupCall && mediaMap.size == 1) mediaMap.values.firstOrNull() else null
              if (media != null) {
                participant.copy(
                  isVideoActive = media.hasVideo,
                  isAudioActive = media.hasAudio || participant.isAudioActive,
                  connectionStatus = if (media.isDataChannelOpen) {
                    connectedStatusForPath(state.signaling.networkPathType)
                  } else {
                    participant.connectionStatus
                  },
                )
              } else {
                participant
              }
            }
          }
          state.copy(
            signaling = state.signaling.copy(activePeerSessionCount = mediaMap.size),
            callState = state.callState.copy(participants = updatedParticipants),
          )
        }
      }
    }
    engineScope.launch {
      webRtcEngine.fileTransferProgress.collect { progressMap ->
        _uiState.update { state ->
          if (state.fileTransferProgressByFileId == progressMap) state
          else state.copy(fileTransferProgressByFileId = progressMap)
        }
      }
    }
  }

  private fun dispatchDescriptionOverSignaling(
    description: SessionDescription,
    targetPeerId: String,
    conversationId: String,
  ) {
    val state = _uiState.value
    val targetPub = meshTargetPublicKeys[targetPeerId] ?: pendingMeshTargetPublicKey
    engineScope.launch(Dispatchers.IO) {
      if (wsTransport.isConnected || state.signaling.isWsConnected || !wsTransport.currentEndpoint().isNullOrBlank()) {
        wsTransport.sendDescription(
          description = description,
          peerName = state.displayName,
          fromPeerId = state.myPeerId,
          targetPeerId = targetPeerId,
          conversationId = conversationId,
        )
      }
      if (localWsServer.hasConnectedClients()) {
        localWsServer.sendDescription(
          description = description,
          peerName = state.displayName,
          fromPeerId = state.myPeerId,
          targetPeerId = targetPeerId,
          conversationId = conversationId,
        )
      }
      if (targetPeerId.isNotBlank() && meshSignaling.hasAnyConnectedRelay()) {
        when (description.type) {
          SessionDescription.Type.OFFER -> meshSignaling.sendOffer(
            targetPeerId = targetPeerId,
            targetPublicKey = targetPub,
            sdp = description.description,
            conversationId = conversationId,
          )
          SessionDescription.Type.ANSWER -> meshSignaling.sendAnswer(
            targetPeerId = targetPeerId,
            targetPublicKey = targetPub,
            sdp = description.description,
            conversationId = conversationId,
          )
          else -> Unit
        }
      }
    }
  }

  private fun observeWebRtcEvents() {
    engineScope.launch {
      webRtcEngine.events.collect { event ->
        when (event) {
          is WebRtcEvent.LocalDescriptionReady -> {
            val resolvedTargetPeerId = if (event.peerKey != WebRtcEngine.DEFAULT_PEER_KEY) {
              event.peerKey
            } else {
              pendingMeshTargetPeerId
            }
            val resolvedConvId = peerOfferConversationMap[event.peerKey]
              ?: _uiState.value.callState.activeCallConversationId.ifBlank {
                _uiState.value.activeConversationId.orEmpty()
              }

            if (event.isRenegotiation) {
              val sentViaDc = when (event.description.type) {
                SessionDescription.Type.OFFER ->
                  webRtcEngine.sendRenegotiationOfferOverDataChannel(event.description, event.peerKey)
                SessionDescription.Type.ANSWER ->
                  webRtcEngine.sendRenegotiationAnswerOverDataChannel(event.description, event.peerKey)
                else -> false
              }
              if (!sentViaDc) {
                dispatchDescriptionOverSignaling(event.description, resolvedTargetPeerId, resolvedConvId)
              }
              return@collect
            }

            _uiState.update { state ->
              val feedback = when (event.description.type) {
                SessionDescription.Type.OFFER -> if (isEnglish()) {
                  "Completing automatic P2P pairing..."
                } else if (resolvedTargetPeerId.isNotBlank()) {
                  "جاري إتمام الاقتران التلقائي عبر الشبكة..."
                } else {
                  "تم إرسال إشارة الاقتران التلقائي..."
                }
                SessionDescription.Type.ANSWER -> if (isEnglish()) {
                  "Automatic pairing answer exchanged"
                } else {
                  "تم تبادل إجابة الاقتران التلقائي بنجاح"
                }
                else -> state.signaling.signalingFeedback
              }
              state.copy(
                signaling = state.signaling.copy(signalingFeedback = feedback),
                connectionStatus = if (isConnectedStatus(state.connectionStatus)) {
                  state.connectionStatus
                } else {
                  ConnectionStatus.SIGNALING
                },
              )
            }

            dispatchDescriptionOverSignaling(event.description, resolvedTargetPeerId, resolvedConvId)
          }

          is WebRtcEvent.LocalIceCandidate -> {
            val resolvedTargetPeerId = if (event.peerKey != WebRtcEngine.DEFAULT_PEER_KEY) {
              event.peerKey
            } else {
              pendingMeshTargetPeerId
            }
            val myIdSnapshot = _uiState.value.myPeerId
            val isWsActiveSnapshot = wsTransport.isConnected ||
              _uiState.value.signaling.isWsConnected ||
              !wsTransport.currentEndpoint().isNullOrBlank()
            val targetPub = meshTargetPublicKeys[resolvedTargetPeerId] ?: pendingMeshTargetPublicKey
            engineScope.launch(Dispatchers.IO) {
              if (isWsActiveSnapshot) {
                wsTransport.sendIceCandidate(
                  candidate = event.candidate,
                  fromPeerId = myIdSnapshot,
                  targetPeerId = resolvedTargetPeerId,
                )
              }
              if (localWsServer.hasConnectedClients()) {
                localWsServer.sendIceCandidate(
                  candidate = event.candidate,
                  fromPeerId = myIdSnapshot,
                  targetPeerId = resolvedTargetPeerId,
                )
              }
              if (resolvedTargetPeerId.isNotBlank() && meshSignaling.hasAnyConnectedRelay()) {
                meshSignaling.sendIceCandidate(
                  targetPeerId = resolvedTargetPeerId,
                  targetPublicKey = targetPub,
                  candidate = event.candidate,
                )
              }
            }
          }

          is WebRtcEvent.IceGatheringChanged -> {
            _uiState.update { state ->
              state.copy(signaling = state.signaling.copy(isGatheringIce = event.isGathering))
            }
          }

          is WebRtcEvent.NetworkPathDetected -> {
            _uiState.update { state ->
              val updatedConn = if (isConnectedStatus(state.connectionStatus) || state.isDataChannelOpen) {
                connectedStatusForPath(event.pathType)
              } else state.connectionStatus
              state.copy(
                connectionStatus = updatedConn,
                signaling = state.signaling.copy(networkPathType = event.pathType),
              )
            }
          }

          is WebRtcEvent.IceConnectionStateChanged -> {
            val newStatus = when (event.state) {
              PeerConnection.IceConnectionState.CONNECTED,
              PeerConnection.IceConnectionState.COMPLETED -> connectedStatusForPath(_uiState.value.signaling.networkPathType)
              PeerConnection.IceConnectionState.CHECKING -> ConnectionStatus.CONNECTING
              PeerConnection.IceConnectionState.FAILED -> ConnectionStatus.FAILED
              PeerConnection.IceConnectionState.DISCONNECTED,
              PeerConnection.IceConnectionState.CLOSED -> {
                if (_uiState.value.isUnlocked) ConnectionStatus.DISCONNECTED else ConnectionStatus.LOCKED
              }
              else -> _uiState.value.connectionStatus
            }
            if (event.state == PeerConnection.IceConnectionState.CONNECTED ||
              event.state == PeerConnection.IceConnectionState.COMPLETED
            ) {
              incomingConnectTimeoutJob?.cancel()
              incomingConnectTimeoutJob = null
            }
            val reconnectingHint = if (
              _uiState.value.callState.lifecycleState == CallLifecycleState.CONNECTED &&
              (event.state == PeerConnection.IceConnectionState.DISCONNECTED ||
                event.state == PeerConnection.IceConnectionState.FAILED ||
                event.state == PeerConnection.IceConnectionState.CHECKING)
            ) {
              stringsFor(_uiState.value.appLanguage).extra.netQualityReconnecting
            } else {
              ""
            }
            _uiState.update { state ->
              val updatedParticipants = state.callState.participants.map { p ->
                if (p.peerId.equals(event.peerKey, ignoreCase = true) ||
                  (!state.callState.isGroupCall && !p.isLocal)
                ) {
                  p.copy(connectionStatus = newStatus)
                } else p
              }
              val nextCallStatusText = when {
                state.callState.lifecycleState != CallLifecycleState.CONNECTED -> state.callState.statusText
                event.state == PeerConnection.IceConnectionState.CONNECTED ||
                  event.state == PeerConnection.IceConnectionState.COMPLETED -> ""
                reconnectingHint.isNotBlank() -> reconnectingHint
                else -> state.callState.statusText
              }
              state.copy(
                connectionStatus = newStatus,
                callState = state.callState.copy(
                  statusText = nextCallStatusText,
                  participants = updatedParticipants,
                ),
              )
            }
            if (isConnectedStatus(newStatus)) {
              updatePeerPresence(event.peerKey, PresenceStatus.ONLINE)
              webRtcEngine.sendPeerGreeting(
                _uiState.value.displayName,
                _uiState.value.myPeerId,
                _uiState.value.presence,
              )
            } else if (newStatus == ConnectionStatus.DISCONNECTED || newStatus == ConnectionStatus.FAILED) {
              val onLan = _uiState.value.lanDiscoveredPeers.any { it.peerId.equals(event.peerKey, ignoreCase = true) }
              if (!onLan && !webRtcEngine.isPeerDataChannelOpen(event.peerKey)) {
                updatePeerPresence(event.peerKey, PresenceStatus.OFFLINE)
              }
            }
          }

          is WebRtcEvent.DataChannelStateChanged -> {
            val anyOpen = event.isOpen || webRtcEngine.remotePeerMedia.value.values.any { it.isDataChannelOpen }
            _uiState.update { state ->
              val connectedStatus = connectedStatusForPath(state.signaling.networkPathType)
              val updatedParticipants = state.callState.participants.map { p ->
                if ((p.peerId.equals(event.peerKey, ignoreCase = true) || (!state.callState.isGroupCall && !p.isLocal)) && event.isOpen) {
                  p.copy(connectionStatus = connectedStatus)
                } else p
              }
              state.copy(
                isDataChannelOpen = anyOpen,
                connectionStatus = when {
                  anyOpen -> connectedStatus
                  isConnectedStatus(state.connectionStatus) -> ConnectionStatus.DISCONNECTED
                  else -> state.connectionStatus
                },
                callState = state.callState.copy(participants = updatedParticipants),
              )
            }
            if (event.isOpen) {
              updatePeerPresence(event.peerKey, PresenceStatus.ONLINE)
              autoPairingInFlight.remove(event.peerKey)
              webRtcEngine.sendPeerGreeting(
                _uiState.value.displayName,
                _uiState.value.myPeerId,
                _uiState.value.presence,
              )
              val activeCall = _uiState.value.callState
              if (activeCall.lifecycleState == CallLifecycleState.CONNECTED) {
                webRtcEngine.sendCallStateNotice(
                  audioActive = !activeCall.isMicMuted,
                  videoActive = activeCall.isVideoActive && activeCall.isCameraEnabled,
                )
              }
              flushPendingOutgoingMessages(flushFiles = true)
            } else {
              val onLan = _uiState.value.lanDiscoveredPeers.any { it.peerId.equals(event.peerKey, ignoreCase = true) }
              if (!onLan) {
                updatePeerPresence(event.peerKey, PresenceStatus.OFFLINE)
              }
            }
          }

          is WebRtcEvent.PeerHeartbeatTimedOut -> {
            val anyOpen = webRtcEngine.remotePeerMedia.value.values.any { it.isDataChannelOpen }
            _uiState.update { state ->
              state.copy(
                isDataChannelOpen = anyOpen,
                connectionStatus = if (!anyOpen && isConnectedStatus(state.connectionStatus)) {
                  ConnectionStatus.DISCONNECTED
                } else {
                  state.connectionStatus
                },
              )
            }
            updatePeerPresence(event.peerKey, PresenceStatus.OFFLINE)
          }

          is WebRtcEvent.ChatMessageReceived -> {
            val curState = _uiState.value
            val senderBlocked = event.senderId.isNotBlank() &&
              curState.blockedPeers.any { it.peerId.equals(event.senderId, ignoreCase = true) }
            if (senderBlocked) return@collect
            val senderAuthorized = event.senderId.isBlank() || curState.contacts.any {
              it.peerId.equals(event.senderId, ignoreCase = true) && it.isTrusted
            }
            if (curState.strictAuthorizedOnly && !senderAuthorized) return@collect
            if (event.senderId.isNotBlank()) {
              upsertContactImmediateAndPersist(
                peer = DecentralizedPeer(
                  peerId = event.senderId,
                  displayName = event.senderName.ifBlank { if (isEnglish()) "Connected Peer" else "طرف متصل" },
                  isTrusted = true,
                  presence = PresenceStatus.ONLINE,
                ),
                isAutoAdd = true,
              )
            }
            val targetConvId = resolveInboundConversation(
              suggestedConvId = event.conversationId,
              senderId = event.senderId,
              senderName = event.senderName,
            )
            clearRemoteTypingForPeer(targetConvId, event.senderId)
            val msg = ChatMessage(
              id = event.id,
              conversationId = targetConvId,
              senderId = event.senderId,
              senderName = event.senderName,
              subscriberId = event.subscriberId,
              text = event.text,
              timestampMillis = event.timestampMillis,
              isLocal = false,
              deliveryState = MessageDeliveryState.DELIVERED,
              replyToId = event.replyToId,
              replyToSender = event.replyToSender,
              replyToPreview = event.replyToPreview,
              expiryTimeMillis = computeExpiryForConversation(targetConvId, System.currentTimeMillis()),
            )
            appendMessageToConversation(targetConvId, msg, previewOverride = event.text)
          }

          is WebRtcEvent.FileMetadataReceived -> {
            val targetConvId = resolveInboundConversation(
              suggestedConvId = event.conversationId,
              senderId = event.senderId,
              senderName = event.senderName,
            )
            clearRemoteTypingForPeer(targetConvId, event.senderId)
            val alreadyHasMessage = _uiState.value.messagesByConversation[targetConvId].orEmpty()
              .any { it.attachment?.id == event.fileId }
            if (!alreadyHasMessage) {
              val preview = when {
                event.isVoiceNote -> if (isEnglish()) "Voice message (${event.durationSeconds}s)" else "رسالة صوتية (${event.durationSeconds} ث)"
                event.isViewOnce -> if (isEnglish()) "View-once photo" else "صورة للعرض لمرة واحدة"
                else -> formatAttachmentKindLabel(
                  fileName = event.fileName,
                  mimeType = event.mimeType,
                  isVoiceNote = false,
                  isViewOnce = false,
                  isArabic = !isEnglish(),
                )
              }
              val msg = ChatMessage(
                id = event.messageId,
                conversationId = targetConvId,
                senderId = event.senderId,
                senderName = event.senderName,
                text = when {
                  event.isVoiceNote -> if (isEnglish()) "Voice message" else "رسالة صوتية"
                  event.isViewOnce -> if (isEnglish()) "View once photo" else "صورة تُعرض لمرة واحدة"
                  else -> event.fileName
                },
                timestampMillis = event.timestampMillis,
                isLocal = false,
                deliveryState = MessageDeliveryState.DELIVERED,
                attachment = AttachmentInfo(
                  id = event.fileId,
                  fileName = event.fileName,
                  mimeType = event.mimeType,
                  sizeBytes = event.sizeBytes,
                  localPathOrUri = "",
                  isVoiceNote = event.isVoiceNote,
                  durationSeconds = event.durationSeconds,
                  isDownloaded = false,
                  isDownloading = false,
                  senderPeerId = event.senderId,
                  isViewOnce = event.isViewOnce,
                  isOpened = false,
                ),
                expiryTimeMillis = computeExpiryForConversation(targetConvId, System.currentTimeMillis()),
              )
              appendMessageToConversation(targetConvId, msg, previewOverride = preview)
            }
          }

          is WebRtcEvent.FileDownloadRequested -> {
            val requestedAttachment = _uiState.value.messagesByConversation.entries.firstNotNullOfOrNull { (convId, list) ->
              list.firstOrNull { it.attachment?.id == event.fileId }?.let { convId to it }
            }
            if (requestedAttachment != null) {
              val (convId, msg) = requestedAttachment
              val att = msg.attachment
              if (att != null && !att.isOpened && att.localPathOrUri.isNotBlank()) {
                val targetKey = event.requesterPeerKey.takeIf { it.isNotBlank() } ?: directTargetPeerKey(convId)
                if (webRtcEngine.isDataChannelOpenForTarget(targetKey)) {
                  engineScope.launch(Dispatchers.IO) {
                    webRtcEngine.sendFileOverDataChannel(
                      messageId = msg.id,
                      conversationId = convId,
                      senderId = _uiState.value.myPeerId,
                      senderName = _uiState.value.displayName,
                      fileId = att.id,
                      fileName = att.fileName,
                      mimeType = att.mimeType,
                      sizeBytes = att.sizeBytes,
                      localPathOrUri = att.localPathOrUri,
                      isVoiceNote = att.isVoiceNote,
                      durationSeconds = att.durationSeconds,
                      timestampMillis = msg.timestampMillis,
                      targetPeerKey = targetKey,
                      isViewOnce = att.isViewOnce,
                      timeoutMs = FILE_SEND_TIMEOUT_MS,
                    )
                  }
                }
              }
            }
          }

          is WebRtcEvent.FileAttachmentReceived -> {
            val attachment = workspaceRepo.saveReceivedAttachmentBytes(
              id = event.fileId,
              fileName = event.fileName,
              mimeType = event.mimeType,
              bytes = event.bytes,
              isVoiceNote = event.isVoiceNote,
              durationSeconds = event.durationSeconds,
              isViewOnce = event.isViewOnce,
            ).copy(
              isDownloaded = true,
              isDownloading = false,
              senderPeerId = event.senderId,
              isViewOnce = event.isViewOnce,
              isOpened = false,
            )
            val targetConvId = resolveInboundConversation(
              suggestedConvId = event.conversationId,
              senderId = event.senderId,
              senderName = event.senderName,
            )
            clearRemoteTypingForPeer(targetConvId, event.senderId)
            val existingPlaceholder = _uiState.value.messagesByConversation[targetConvId].orEmpty()
              .firstOrNull { it.attachment?.id == event.fileId }
            if (existingPlaceholder != null) {
              if (existingPlaceholder.attachment?.isOpened == true) {
                attachment.localPathOrUri.takeIf { it.isNotBlank() }?.let { path ->
                  deleteAttachmentFilesAsync(listOf(path))
                }
              } else {
                _uiState.update { state ->
                  val updatedMsgs = state.messagesByConversation[targetConvId].orEmpty().map { m ->
                    if (m.attachment?.id == event.fileId) {
                      m.copy(attachment = attachment)
                    } else m
                  }
                  state.copy(
                    messagesByConversation = state.messagesByConversation + (targetConvId to updatedMsgs)
                  )
                }
                persistWorkspaceAsync()
              }
            } else {
              val preview = when {
                event.isVoiceNote -> if (isEnglish()) "Voice message (${event.durationSeconds}s)" else "رسالة صوتية (${event.durationSeconds} ث)"
                event.isViewOnce -> if (isEnglish()) "View-once photo" else "صورة للعرض لمرة واحدة"
                else -> formatAttachmentKindLabel(
                  fileName = event.fileName,
                  mimeType = event.mimeType,
                  isVoiceNote = false,
                  isViewOnce = false,
                  isArabic = !isEnglish(),
                )
              }
              val msg = ChatMessage(
                id = event.messageId,
                conversationId = targetConvId,
                senderId = event.senderId,
                senderName = event.senderName,
                text = when {
                  event.isVoiceNote -> if (isEnglish()) "Voice message" else "رسالة صوتية"
                  event.isViewOnce -> if (isEnglish()) "View once photo" else "صورة تُعرض لمرة واحدة"
                  else -> event.fileName
                },
                timestampMillis = event.timestampMillis,
                isLocal = false,
                deliveryState = MessageDeliveryState.DELIVERED,
                attachment = attachment,
                expiryTimeMillis = computeExpiryForConversation(targetConvId, System.currentTimeMillis()),
              )
              appendMessageToConversation(targetConvId, msg, previewOverride = preview)
            }
          }

          is WebRtcEvent.MessageAckReceived -> {
            applyMessageAck(
              conversationId = event.conversationId,
              messageId = event.messageId,
              isRead = event.isRead,
            )
          }

          is WebRtcEvent.ReactionReceived -> {
            val convId = event.conversationId.takeIf { id ->
              id.isNotBlank() && _uiState.value.messagesByConversation[id]?.any { it.id == event.messageId } == true
            } ?: _uiState.value.messagesByConversation.entries.firstOrNull { (_, msgs) ->
              msgs.any { it.id == event.messageId }
            }?.key ?: event.conversationId.ifBlank { _uiState.value.activeConversationId.orEmpty() }
            applyIncomingReaction(
              conversationId = convId,
              messageId = event.messageId,
              emoji = event.emoji,
              reactorId = event.reactorId,
              action = event.action,
              eventId = event.eventId,
            )
          }

          is WebRtcEvent.TypingStatusReceived -> {
            val senderKey = event.senderId.ifBlank { event.peerKey }.trim().lowercase()
            if (senderKey.isNotBlank() && !senderKey.equals(_uiState.value.myPeerId, ignoreCase = true)) {
              val targetConvId = resolveExistingConversationId(event.conversationId, senderKey)
              if (targetConvId != null) {
                if (event.isTyping) {
                  val peerName = _uiState.value.contacts
                    .firstOrNull { it.peerId.equals(senderKey, ignoreCase = true) }
                    ?.displayName
                    ?: _uiState.value.conversations.firstOrNull { it.id == targetConvId }?.let { conv ->
                      if (conv.type == ConversationType.DIRECT) conv.title
                      else conv.members.firstOrNull { it.peerId.equals(senderKey, ignoreCase = true) }?.displayName
                    }
                    ?: ""
                  setRemoteTypingForPeer(targetConvId, senderKey, peerName)
                } else {
                  clearRemoteTypingForPeer(targetConvId, senderKey)
                }
              }
            }
          }

          is WebRtcEvent.PinMessageReceived -> {
            val targetConvId = resolveExistingConversationId(
              suggestedConvId = event.conversationId,
              senderKey = event.senderId,
              messageId = event.messageId,
            )
            if (targetConvId != null) {
              var changed = false
              _uiState.update { state ->
                val msgExists = state.messagesByConversation[targetConvId].orEmpty().any { it.id == event.messageId }
                val nextPinId = if (event.isPinned && msgExists) event.messageId else null
                val updatedConvs = state.conversations.map { conv ->
                  if (conv.id == targetConvId) {
                    if (conv.pinnedMessageId != nextPinId) {
                      changed = true
                      conv.copy(pinnedMessageId = nextPinId)
                    } else conv
                  } else conv
                }
                state.copy(conversations = updatedConvs)
              }
              if (changed) {
                persistWorkspaceAsync()
              }
            }
          }

          is WebRtcEvent.MessageEdited -> {
            applyRemoteMessageEdit(
              conversationId = event.conversationId,
              messageId = event.messageId,
              newText = event.newText,
              senderId = event.senderId,
            )
          }

          is WebRtcEvent.MessageDeleted -> {
            applyRemoteMessageDelete(
              conversationId = event.conversationId,
              messageId = event.messageId,
              senderId = event.senderId,
            )
          }

          is WebRtcEvent.DisappearingTimerChanged -> {
            applyRemoteDisappearingTimer(
              conversationId = event.conversationId,
              durationMillis = event.durationMillis,
              senderId = event.senderId,
            )
          }

          is WebRtcEvent.ViewOnceOpenedReceived -> {
            applyViewOnceOpened(
              conversationId = event.conversationId,
              messageId = event.messageId,
              fileId = event.fileId,
              senderId = event.senderId,
              sendAckToPeers = false,
            )
          }

          is WebRtcEvent.RemotePeerInfo -> {
            val rawPeerId = event.peerId.ifBlank { event.peerKey }
            val normalizedPeer = normalizeDirectPeerId(rawPeerId)
            val sanitizedAvatar = event.avatarBase64?.trim()?.takeIf { it.isNotEmpty() }
            val existingDirect = findDirectConversationWithRoomFallback(
              peerId = normalizedPeer,
              displayName = event.peerName,
            )
            if (existingDirect != null) {
              val effectivePeerId = normalizeDirectPeerId(existingDirect.peerId).ifBlank { normalizedPeer }
              updatePeerPresence(effectivePeerId, event.presence)
              if (sanitizedAvatar != null && effectivePeerId.isNotBlank()) {
                val existingContact = _uiState.value.contacts.firstOrNull {
                  it.peerId.equals(effectivePeerId, ignoreCase = true)
                }
                if (existingContact != null && existingContact.avatarBase64 != sanitizedAvatar) {
                  upsertContactImmediateAndPersist(
                    peer = existingContact.copy(
                      displayName = event.peerName.ifBlank { existingContact.displayName },
                      presence = event.presence,
                      avatarBase64 = sanitizedAvatar,
                    ),
                    isAutoAdd = true,
                  )
                }
              }
            } else if (isRealDirectPeerId(normalizedPeer)) {
              ensureDirectConversationInDb(
                peerId = normalizedPeer,
                displayName = event.peerName,
                presence = event.presence,
                avatarBase64 = sanitizedAvatar,
              )
            } else if (normalizedPeer.isNotBlank()) {
              updatePeerPresence(normalizedPeer, event.presence)
            }
            _uiState.update { state ->
              val updatedParticipants = state.callState.participants.map { p ->
                if (p.peerId == event.peerKey || p.peerId == rawPeerId) {
                  p.copy(displayName = event.peerName)
                } else p
              }
              state.copy(
                callState = state.callState.copy(
                  remotePeerName = event.peerName,
                  remotePeerId = event.peerId.ifBlank { state.callState.remotePeerId },
                  participants = updatedParticipants,
                ),
              )
            }
          }

          is WebRtcEvent.RemoteCallState -> {
            val currentCall = _uiState.value.callState
            if (currentCall.lifecycleState == CallLifecycleState.CONNECTED) {
              _uiState.update { state ->
                val updatedParticipants = state.callState.participants.map { p ->
                  if (p.peerId == event.peerKey || (!state.callState.isGroupCall && !p.isLocal)) {
                    p.copy(
                      isAudioActive = event.audioActive,
                      isVideoActive = event.videoActive,
                      isSpeaking = event.audioActive,
                    )
                  } else p
                }
                val nextSpeaker = if (event.audioActive && state.callState.activeSpeakerId.isBlank()) {
                  event.peerKey
                } else state.callState.activeSpeakerId
                state.copy(
                  callState = state.callState.copy(
                    participants = updatedParticipants,
                    activeSpeakerId = nextSpeaker,
                  )
                )
              }
              if (!event.audioActive && !event.videoActive && !currentCall.isGroupCall &&
                (currentCall.hasRemoteAudio || currentCall.hasRemoteVideo)
              ) {
                val convId = currentCall.activeCallConversationId.ifBlank {
                  _uiState.value.activeConversationId.orEmpty()
                }
                resetCallStateToIdle()
                if (convId.isNotBlank()) {
                  appendSystemEvent(convId, if (isEnglish()) "Call ended by peer" else "أنهى الطرف الآخر المكالمة")
                }
              }
            }
          }

          is WebRtcEvent.CallInviteReceived -> {
            handleIncomingCallInvite(
              callId = event.callId,
              fromPeerId = event.callerId.ifBlank { event.peerKey },
              callerName = event.callerName,
              fromPublicKey = "",
              conversationId = event.conversationId,
              groupTitle = event.groupTitle,
              isVideoCall = event.isVideoCall,
              targetPeerId = event.targetPeerId,
              rosterParticipants = event.participants,
            )
          }

          is WebRtcEvent.CallRosterReceived -> {
            val myId = _uiState.value.myPeerId
            if (myId.isNotBlank() && event.targetPeerId.isNotBlank() && !event.targetPeerId.equals(myId, ignoreCase = true)) {
              return@collect
            }
            handleRemoteCallRoster(
              callId = event.callId,
              fromPeerId = event.fromPeerId.ifBlank { event.peerKey },
              fromName = event.peerName,
              conversationId = event.conversationId,
              groupTitle = event.groupTitle,
              isVideoCall = event.isVideoCall,
              roster = event.participants,
            )
          }

          is WebRtcEvent.CallAcceptReceived -> {
            handleRemoteCallAccepted(
              callId = event.callId,
              fromPeerId = event.peerKey,
              fromName = _uiState.value.callState.remotePeerName,
              conversationId = event.conversationId,
              isVideoCall = event.isVideoCall,
            )
          }

          is WebRtcEvent.CallDeclineReceived -> {
            handleRemoteCallDeclined(
              callId = event.callId,
              fromPeerId = event.peerKey,
              fromName = _uiState.value.callState.remotePeerName.ifBlank { if (isEnglish()) "Peer" else "الطرف الآخر" },
              reason = event.reason,
              conversationId = event.conversationId,
            )
          }

          is WebRtcEvent.CallCancelReceived -> {
            handleRemoteCallCancelled(
              callId = event.callId,
              fromPeerId = event.peerKey,
              fromName = _uiState.value.incomingCallPrompt?.callerName ?: if (isEnglish()) "Peer" else "الطرف الآخر",
              reason = event.reason,
              conversationId = event.conversationId,
            )
          }

          is WebRtcEvent.RemotePeerLeftGroupCall -> {
            handleRemotePeerLeftGroupCall(event.peerKey)
          }

          is WebRtcEvent.NetworkQualityUpdated -> {
            val nowMs = System.currentTimeMillis()
            val curNet = _uiState.value.callState.networkQuality
            val criticalChange = curNet.localLevel != event.level ||
              curNet.activeWidth != event.width ||
              curNet.activeHeight != event.height ||
              curNet.activeFps != event.fps
            if (criticalChange || nowMs - lastNetworkQualityUiUpdateMs >= UI_EVENT_THROTTLE_MS) {
              lastNetworkQualityUiUpdateMs = nowMs
              _uiState.update { state ->
                val currentNet = state.callState.networkQuality
                val updatedNet = currentNet.copy(
                  localLevel = event.level,
                  rttMs = if (event.rttMs > 0) event.rttMs else currentNet.rttMs,
                  packetLossPercent = event.packetLossPercent,
                  activeWidth = event.width,
                  activeHeight = event.height,
                  activeFps = event.fps,
                  isAudioPrioritized = event.audioPrioritized,
                  isAutoDowngraded = event.autoDowngraded,
                )
                if (updatedNet == currentNet) {
                  state
                } else {
                  state.copy(callState = state.callState.copy(networkQuality = updatedNet))
                }
              }
            }
          }

          is WebRtcEvent.RemoteNetworkQualityReceived -> {
            val nowMs = System.currentTimeMillis()
            val curRemote = _uiState.value.callState.networkQuality.remoteLevel
            if (curRemote != event.level || nowMs - lastRemoteNetQualityUiUpdateMs >= UI_EVENT_THROTTLE_MS) {
              lastRemoteNetQualityUiUpdateMs = nowMs
              _uiState.update { state ->
                val currentNet = state.callState.networkQuality
                val updatedNet = currentNet.copy(
                  remoteLevel = event.level,
                  rttMs = if (currentNet.rttMs <= 0 && event.rttMs > 0) event.rttMs else currentNet.rttMs,
                )
                if (updatedNet == currentNet) {
                  state
                } else {
                  state.copy(callState = state.callState.copy(networkQuality = updatedNet))
                }
              }
            }
          }

          is WebRtcEvent.MediaWarning -> {
            _uiState.update { state ->
              state.copy(mediaAccess = state.mediaAccess.copy(mediaNoticeArabic = event.arabicMessage))
            }
          }

          is WebRtcEvent.Error -> {
            _uiState.update { state ->
              state.copy(signaling = state.signaling.copy(signalingFeedback = event.arabicMessage))
            }
          }
        }
      }
    }
  }

  private fun observeWsEvents() {
    engineScope.launch {
      wsTransport.events.collect { event ->
        handleLanSignalingEvent(event)
      }
    }
    engineScope.launch {
      localWsServer.events.collect { event ->
        handleLanSignalingEvent(event)
      }
    }
  }

  private suspend fun handleLanSignalingEvent(event: SignalingEvent) {
    NativeBackgroundBridge.recordSignalActivity()
    when (event) {
      SignalingEvent.Connected -> {
        _uiState.update { state ->
          state.copy(
            signaling = state.signaling.copy(
              isWsConnected = true,
              isWsReconnecting = false,
              wsStatusText = if (isEnglish()) "Connected to local signaling server" else "متصل تلقائياً بخادم الإشارة المحلي",
              signalingFeedback = if (isEnglish()) "Auto-linked to signaling server" else "تم الربط بخادم الإشارة تلقائياً",
            )
          )
        }
        updateListenerDiagnostics()
        flushPendingOutgoingMessages()
        if (pendingAutoOfferForWs) {
          pendingAutoOfferForWs = false
          if (canRunWebRtcSessionNow()) {
            val peerKey = _uiState.value.signaling.activeRemotePeerId.ifBlank { WebRtcEngine.DEFAULT_PEER_KEY }
            webRtcEngine.createOffer(isRenegotiation = false, peerKey = peerKey)
          }
        }
        val queuedPeers = pendingAutoOfferPeers.toList()
        pendingAutoOfferPeers.clear()
        if (canRunWebRtcSessionNow()) {
          queuedPeers.distinct().forEach { peerKey ->
            if (!webRtcEngine.isPeerDataChannelOpen(peerKey)) {
              webRtcEngine.createOffer(isRenegotiation = false, peerKey = peerKey)
            }
          }
        }
      }
      is SignalingEvent.PeerHelloReceived -> {
        updatePeerPresence(event.peerId, PresenceStatus.ONLINE)
        if (_uiState.value.isUnlocked) {
          flushPendingOutgoingMessages()
        }
      }
      is SignalingEvent.Reconnecting -> {
        _uiState.update { state ->
          state.copy(
            signaling = state.signaling.copy(
              isWsConnected = false,
              isWsReconnecting = true,
              wsStatusText = event.reason,
            )
          )
        }
        updateListenerDiagnostics()
      }
      is SignalingEvent.Disconnected -> {
        _uiState.update { state ->
          state.copy(
            signaling = state.signaling.copy(
              isWsConnected = false,
              isWsReconnecting = wsTransport.isReconnecting,
              wsStatusText = if (wsTransport.isReconnecting) {
                if (isEnglish()) "Reconnecting to signaling..." else "جاري إعادة الاتصال بخادم الإشارة..."
              } else {
                if (isEnglish()) "Signaling disconnected" else "تم قطع الاتصال بخادم الإشارة"
              },
            )
          )
        }
        updateListenerDiagnostics()
        reconcileAllPeerPresences()
      }
      is SignalingEvent.Error -> {
        pendingAutoOfferForWs = false
        _uiState.update { state ->
          state.copy(
            signaling = state.signaling.copy(
              isWsConnected = false,
              isWsReconnecting = wsTransport.isReconnecting,
              wsStatusText = event.message,
              signalingFeedback = event.message,
            )
          )
        }
        updateListenerDiagnostics()
        reconcileAllPeerPresences()
      }
      is SignalingEvent.OfferReceived -> {
        val peerKey = event.fromPeerId.ifBlank { WebRtcEngine.DEFAULT_PEER_KEY }
        val myId = _uiState.value.myPeerId
        if (myId.isNotBlank() && peerKey.equals(myId, ignoreCase = true)) return
        if (myId.isNotBlank() && event.targetPeerId.isNotBlank() && !event.targetPeerId.equals(myId, ignoreCase = true)) return
        if (event.conversationId.isNotBlank()) {
          peerOfferConversationMap[peerKey] = event.conversationId
        }
        if (event.fromPeerId.isNotBlank()) {
          val normalizedFrom = normalizeDirectPeerId(event.fromPeerId)
          val existingDirect = findDirectConversationWithRoomFallback(
            peerId = normalizedFrom,
            displayName = event.peerName,
          )
          if (existingDirect != null) {
            updatePeerPresence(existingDirect.peerId.ifBlank { normalizedFrom }, PresenceStatus.ONLINE)
          } else if (isRealDirectPeerId(normalizedFrom)) {
            ensureDirectConversationInDb(
              peerId = normalizedFrom,
              displayName = event.peerName.ifBlank { if (isEnglish()) "LAN Peer" else "نظير LAN" },
              presence = PresenceStatus.ONLINE,
            )
          }
        }
        if (event.peerName.isNotBlank()) {
          _uiState.update { state ->
            state.copy(callState = state.callState.copy(remotePeerName = event.peerName))
          }
        }
        if (!canRunWebRtcSessionNow()) return
        _uiState.update { it.copy(connectionStatus = ConnectionStatus.CONNECTING) }
        webRtcEngine.handleRemoteOfferAndCreateAnswer(event.sdp, peerKey = peerKey)
      }
      is SignalingEvent.AnswerReceived -> {
        val peerKey = event.fromPeerId.ifBlank { WebRtcEngine.DEFAULT_PEER_KEY }
        val myId = _uiState.value.myPeerId
        if (myId.isNotBlank() && peerKey.equals(myId, ignoreCase = true)) return
        if (myId.isNotBlank() && event.targetPeerId.isNotBlank() && !event.targetPeerId.equals(myId, ignoreCase = true)) return
        if (event.peerName.isNotBlank()) {
          _uiState.update { state ->
            state.copy(callState = state.callState.copy(remotePeerName = event.peerName))
          }
        }
        _uiState.update { it.copy(connectionStatus = ConnectionStatus.CONNECTING) }
        webRtcEngine.applyRemoteAnswer(event.sdp, peerKey = peerKey)
      }
      is SignalingEvent.IceReceived -> {
        val peerKey = event.fromPeerId.ifBlank { WebRtcEngine.DEFAULT_PEER_KEY }
        val myId = _uiState.value.myPeerId
        if (myId.isNotBlank() && peerKey.equals(myId, ignoreCase = true)) return
        if (myId.isNotBlank() && event.targetPeerId.isNotBlank() && !event.targetPeerId.equals(myId, ignoreCase = true)) return
        webRtcEngine.addRemoteIceCandidate(event.candidate, peerKey = peerKey)
      }
      is SignalingEvent.ChatMessageReceived -> {
        val myId = _uiState.value.myPeerId
        if (myId.isNotBlank() && event.targetPeerId.isNotBlank() && !event.targetPeerId.equals(myId, ignoreCase = true)) return
        handleInboundSignalingChatMessage(
          id = event.id,
          conversationId = event.conversationId,
          groupTitle = event.groupTitle,
          senderId = event.senderId,
          senderName = event.senderName,
          senderPublicKey = "",
          subscriberId = event.subscriberId,
          text = event.text,
          timestampMillis = event.timestampMillis,
          replyToId = event.replyToId,
          replyToSender = event.replyToSender,
          replyToPreview = event.replyToPreview,
        )
      }
      is SignalingEvent.MessageAckReceived -> {
        val myId = _uiState.value.myPeerId
        if (myId.isNotBlank() && event.fromPeerId.equals(myId, ignoreCase = true)) return
        if (myId.isNotBlank() && event.targetPeerId.isNotBlank() && !event.targetPeerId.equals(myId, ignoreCase = true)) return
        applyMessageAck(
          conversationId = event.conversationId,
          messageId = event.messageId,
          isRead = event.isRead,
        )
      }
      is SignalingEvent.ReactionReceived -> {
        val myId = _uiState.value.myPeerId
        if (myId.isNotBlank() && event.fromPeerId.equals(myId, ignoreCase = true)) return
        if (myId.isNotBlank() && event.targetPeerId.isNotBlank() && !event.targetPeerId.equals(myId, ignoreCase = true)) return
        applyIncomingReaction(
          conversationId = event.conversationId,
          messageId = event.messageId,
          emoji = event.emoji,
          reactorId = event.reactorId.ifBlank { event.fromPeerId },
          action = event.action,
          eventId = event.eventId,
        )
      }
      is SignalingEvent.CallInviteReceived -> {
        val myId = _uiState.value.myPeerId
        if (myId.isNotBlank() && event.fromPeerId.equals(myId, ignoreCase = true)) return
        if (myId.isNotBlank() && event.targetPeerId.isNotBlank() && !event.targetPeerId.equals(myId, ignoreCase = true)) return
        handleIncomingCallInvite(
          callId = event.callId,
          fromPeerId = event.fromPeerId.ifBlank { WebRtcEngine.DEFAULT_PEER_KEY },
          callerName = event.peerName,
          fromPublicKey = "",
          conversationId = event.conversationId,
          groupTitle = event.groupTitle,
          isVideoCall = event.isVideoCall,
          targetPeerId = event.targetPeerId,
          rosterParticipants = event.participants,
        )
      }
      is SignalingEvent.CallRosterReceived -> {
        val myId = _uiState.value.myPeerId
        if (myId.isNotBlank() && event.fromPeerId.equals(myId, ignoreCase = true)) return
        if (myId.isNotBlank() && event.targetPeerId.isNotBlank() && !event.targetPeerId.equals(myId, ignoreCase = true)) return
        handleRemoteCallRoster(
          callId = event.callId,
          fromPeerId = event.fromPeerId.ifBlank { WebRtcEngine.DEFAULT_PEER_KEY },
          fromName = event.peerName,
          conversationId = event.conversationId,
          groupTitle = event.groupTitle,
          isVideoCall = event.isVideoCall,
          roster = event.participants,
        )
      }
      is SignalingEvent.CallAcceptReceived -> {
        val myId = _uiState.value.myPeerId
        if (myId.isNotBlank() && event.fromPeerId.equals(myId, ignoreCase = true)) return
        if (myId.isNotBlank() && event.targetPeerId.isNotBlank() && !event.targetPeerId.equals(myId, ignoreCase = true)) return
        handleRemoteCallAccepted(
          callId = event.callId,
          fromPeerId = event.fromPeerId.ifBlank { WebRtcEngine.DEFAULT_PEER_KEY },
          fromName = event.peerName,
          conversationId = event.conversationId,
          isVideoCall = event.isVideoCall,
        )
      }
      is SignalingEvent.CallDeclined -> {
        val myId = _uiState.value.myPeerId
        if (myId.isNotBlank() && event.targetPeerId.isNotBlank() && !event.targetPeerId.equals(myId, ignoreCase = true)) return
        handleRemoteCallDeclined(
          callId = event.callId,
          fromPeerId = event.fromPeerId.ifBlank { WebRtcEngine.DEFAULT_PEER_KEY },
          fromName = event.peerName,
          reason = event.reason,
          conversationId = event.conversationId,
        )
      }
      is SignalingEvent.CallCancelled -> {
        val myId = _uiState.value.myPeerId
        if (myId.isNotBlank() && event.targetPeerId.isNotBlank() && !event.targetPeerId.equals(myId, ignoreCase = true)) return
        handleRemoteCallCancelled(
          callId = event.callId,
          fromPeerId = event.fromPeerId.ifBlank { WebRtcEngine.DEFAULT_PEER_KEY },
          fromName = event.peerName,
          reason = event.reason,
          conversationId = event.conversationId,
        )
      }
    }
  }

  private fun observeMeshEvents() {
    engineScope.launch {
      meshSignaling.events.collect { event ->
        NativeBackgroundBridge.recordSignalActivity()
        when (event) {
          is MeshSignalEvent.OfferReceived -> {
            val state = _uiState.value
            val isBlocked = state.blockedPeers.any { it.peerId.equals(event.fromPeerId, ignoreCase = true) }
            if (isBlocked) {
              meshSignaling.sendCallDeclined(event.fromPeerId, event.fromPublicKey, reason = "blocked")
              return@collect
            }
            val isAuthorizedContact = state.contacts.any {
              it.peerId.equals(event.fromPeerId, ignoreCase = true) && it.isTrusted
            }
            if (state.strictAuthorizedOnly && !isAuthorizedContact) {
              meshSignaling.sendCallDeclined(event.fromPeerId, event.fromPublicKey, reason = "unauthorized")
              setStatusBanner(
                if (isEnglish()) "Blocked request from unauthorized ID: ${DecentralizedIdentityCrypto.shortPeerId(event.fromPeerId)}"
                else "تم حجب طلب اتصال من معرّف غير مصرح به: ${DecentralizedIdentityCrypto.shortPeerId(event.fromPeerId)}"
              )
              return@collect
            }

            if (event.fromPublicKey.isNotBlank()) {
              meshTargetPublicKeys[event.fromPeerId] = event.fromPublicKey
            }
            if (event.conversationId.isNotBlank()) {
              peerOfferConversationMap[event.fromPeerId] = event.conversationId
            }

            if (!isAuthorizedContact) {
              upsertContactImmediateAndPersist(
                peer = DecentralizedPeer(
                  peerId = event.fromPeerId,
                  displayName = event.fromName,
                  publicKeyBase64 = event.fromPublicKey,
                  isTrusted = true,
                  presence = PresenceStatus.ONLINE,
                ),
                isAutoAdd = true,
              )
            }

            val normalizedOfferPeer = normalizeDirectPeerId(event.fromPeerId)
            val existingOfferDirect = findDirectConversationWithRoomFallback(
              peerId = normalizedOfferPeer,
              displayName = event.fromName,
            )
            if (existingOfferDirect != null) {
              updatePeerPresence(existingOfferDirect.peerId.ifBlank { normalizedOfferPeer }, PresenceStatus.ONLINE)
            } else if (isRealDirectPeerId(normalizedOfferPeer)) {
              ensureDirectConversationInDb(normalizedOfferPeer, event.fromName, PresenceStatus.ONLINE)
            }
            if (!canRunWebRtcSessionNow()) return@collect
            _uiState.update { it.copy(connectionStatus = ConnectionStatus.CONNECTING) }
            webRtcEngine.handleRemoteOfferAndCreateAnswer(event.sdp, peerKey = event.fromPeerId)
          }

          is MeshSignalEvent.AnswerReceived -> {
            if (event.fromPublicKey.isNotBlank()) {
              pendingMeshTargetPublicKey = event.fromPublicKey
              meshTargetPublicKeys[event.fromPeerId] = event.fromPublicKey
              upsertContactImmediateAndPersist(
                peer = DecentralizedPeer(
                  peerId = event.fromPeerId,
                  displayName = event.fromName,
                  publicKeyBase64 = event.fromPublicKey,
                  presence = PresenceStatus.ONLINE,
                ),
                isAutoAdd = true,
              )
            }
            val normalizedAnswerPeer = normalizeDirectPeerId(event.fromPeerId)
            val existingAnswerDirect = findDirectConversationWithRoomFallback(
              peerId = normalizedAnswerPeer,
              displayName = event.fromName,
            )
            if (existingAnswerDirect != null) {
              updatePeerPresence(existingAnswerDirect.peerId.ifBlank { normalizedAnswerPeer }, PresenceStatus.ONLINE)
            } else if (isRealDirectPeerId(normalizedAnswerPeer)) {
              ensureDirectConversationInDb(normalizedAnswerPeer, event.fromName, PresenceStatus.ONLINE)
            }
            _uiState.update { state ->
              val existingParticipants = state.callState.participants
              val updatedParticipants = if (existingParticipants.any { it.peerId == event.fromPeerId }) {
                existingParticipants.map {
                  if (it.peerId == event.fromPeerId) {
                    it.copy(displayName = event.fromName, connectionStatus = ConnectionStatus.CONNECTING)
                  } else it
                }
              } else {
                existingParticipants + CallParticipant(
                  peerId = event.fromPeerId,
                  displayName = event.fromName,
                  connectionStatus = ConnectionStatus.CONNECTING,
                )
              }
              state.copy(
                connectionStatus = ConnectionStatus.CONNECTING,
                callState = state.callState.copy(
                  remotePeerName = event.fromName,
                  remotePeerId = event.fromPeerId,
                  participants = updatedParticipants,
                ),
                signaling = state.signaling.copy(
                  signalingFeedback = if (isEnglish()) {
                    "«${event.fromName}» paired — establishing P2P..."
                  } else {
                    "قبل «${event.fromName}» الطلب — جاري تثبيت اتصال P2P..."
                  },
                ),
              )
            }
            webRtcEngine.applyRemoteAnswer(event.sdp, peerKey = event.fromPeerId)
          }

          is MeshSignalEvent.IceReceived -> {
            webRtcEngine.addRemoteIceCandidate(
              event.candidate,
              peerKey = event.fromPeerId.ifBlank { WebRtcEngine.DEFAULT_PEER_KEY },
            )
          }

          is MeshSignalEvent.CallInviteReceived -> {
            handleIncomingCallInvite(
              callId = event.callId,
              fromPeerId = event.fromPeerId,
              callerName = event.fromName,
              fromPublicKey = event.fromPublicKey,
              conversationId = event.conversationId,
              groupTitle = event.groupTitle,
              isVideoCall = event.isVideoCall,
              wasEncrypted = event.wasEncrypted,
              targetPeerId = event.targetPeerId,
              rosterParticipants = event.participants,
            )
          }

          is MeshSignalEvent.CallRosterReceived -> {
            handleRemoteCallRoster(
              callId = event.callId,
              fromPeerId = event.fromPeerId,
              fromName = event.fromName,
              conversationId = event.conversationId,
              groupTitle = event.groupTitle,
              isVideoCall = event.isVideoCall,
              roster = event.participants,
            )
          }

          is MeshSignalEvent.CallAcceptReceived -> {
            if (event.fromPublicKey.isNotBlank()) {
              meshTargetPublicKeys[event.fromPeerId] = event.fromPublicKey
            }
            handleRemoteCallAccepted(
              callId = event.callId,
              fromPeerId = event.fromPeerId,
              fromName = event.fromName,
              conversationId = event.conversationId,
              isVideoCall = event.isVideoCall,
            )
          }

          is MeshSignalEvent.CallDeclined -> {
            handleRemoteCallDeclined(
              callId = event.callId,
              fromPeerId = event.fromPeerId,
              fromName = event.fromName,
              reason = event.reason,
              conversationId = event.conversationId,
            )
          }

          is MeshSignalEvent.CallCancelled -> {
            handleRemoteCallCancelled(
              callId = event.callId,
              fromPeerId = event.fromPeerId,
              fromName = event.fromName,
              reason = event.reason,
              conversationId = event.conversationId,
            )
          }

          is MeshSignalEvent.ChatMessageReceived -> {
            updatePeerPresence(event.fromPeerId, PresenceStatus.ONLINE)
            handleInboundSignalingChatMessage(
              id = event.id,
              conversationId = event.conversationId,
              groupTitle = event.groupTitle,
              senderId = event.fromPeerId,
              senderName = event.fromName,
              senderPublicKey = event.fromPublicKey,
              subscriberId = event.subscriberId,
              text = event.text,
              timestampMillis = event.timestampMillis,
              replyToId = event.replyToId,
              replyToSender = event.replyToSender,
              replyToPreview = event.replyToPreview,
            )
            if (_uiState.value.isUnlocked) {
              flushPendingOutgoingMessages()
            }
          }

          is MeshSignalEvent.MessageAckReceived -> {
            updatePeerPresence(event.fromPeerId, PresenceStatus.ONLINE)
            applyMessageAck(
              conversationId = event.conversationId,
              messageId = event.messageId,
              isRead = event.isRead,
            )
            if (_uiState.value.isUnlocked) {
              flushPendingOutgoingMessages()
            }
          }

          is MeshSignalEvent.ReactionReceived -> {
            updatePeerPresence(event.fromPeerId, PresenceStatus.ONLINE)
            applyIncomingReaction(
              conversationId = event.conversationId,
              messageId = event.messageId,
              emoji = event.emoji,
              reactorId = event.reactorId.ifBlank { event.fromPeerId },
              action = event.action,
              eventId = event.eventId,
            )
          }

          is MeshSignalEvent.RelayStateChanged -> {
            updateListenerDiagnostics()
            if (event.connectedCount > 0 && _uiState.value.isUnlocked) {
              flushPendingOutgoingMessages(flushFiles = webRtcEngine.isDataChannelOpenForTarget(null))
              triggerPendingQueuePairing()
            } else if (event.connectedCount == 0) {
              reconcileAllPeerPresences()
            }
          }

          is MeshSignalEvent.RelayNotice -> setSignalingFeedback(event.message)
        }
      }
    }
  }

  private fun isConnectedStatus(status: ConnectionStatus): Boolean =
    status == ConnectionStatus.CONNECTED_LAN || status == ConnectionStatus.CONNECTED_WAN

  private fun connectedStatusForPath(pathType: NetworkPathType): ConnectionStatus =
    when (pathType) {
      NetworkPathType.WAN_DIRECT, NetworkPathType.TURN_RELAY -> ConnectionStatus.CONNECTED_WAN
      else -> ConnectionStatus.CONNECTED_LAN
    }

  fun setAppLanguage(language: AppLanguage) {
    _uiState.update { it.copy(appLanguage = language) }
    notificationAdapter.ensureChannelsCreated(language)
    updateListenerDiagnostics()
    engineScope.launch { decentralizedRepo.saveAppLanguage(language) }
  }

  fun setThemeMode(mode: AppThemeMode) {
    _uiState.update { it.copy(themeMode = mode) }
    engineScope.launch { decentralizedRepo.saveThemeMode(mode) }
  }

  fun updateGateInputs(
    displayName: String? = null,
    alias: String? = null,
    subscriberCode: String? = null,
    cellKey: String? = null,
  ) {
    _uiState.update { state ->
      state.copy(
        displayName = displayName ?: state.displayName,
        alias = alias ?: state.alias,
        currentSubscriberCode = subscriberCode ?: state.currentSubscriberCode,
        cellKey = cellKey ?: state.cellKey,
        gateError = null,
      )
    }
  }

  fun unlockRoom() {
    val name = _uiState.value.displayName.trim()
    val alias = _uiState.value.alias.trim()
    val code = _uiState.value.currentSubscriberCode.trim()
    val cellKey = _uiState.value.cellKey.trim()
    if (name.isEmpty()) {
      _uiState.update {
        it.copy(gateError = if (isEnglish()) "Please enter a display name" else "يرجى إدخال الاسم المعروض")
      }
      return
    }
    if (code.isEmpty()) {
      _uiState.update {
        it.copy(
          gateError = if (isEnglish()) "Please enter an access passcode"
          else "يرجى إدخال رمز دخول للجلسة (يُقبل أي رمز جديد تلقائياً)"
        )
      }
      return
    }

    engineScope.launch {
      val matched = subscriberRepo.registerOrUnlockPasscode(
        codeInput = code,
        displayName = name,
        cellKeyInput = cellKey,
      )
      if (matched == null) {
        _uiState.update {
          it.copy(
            gateError = if (isEnglish()) "Could not register passcode." else "تعذر تسجيل رمز الدخول. تأكد من كتابة الرمز."
          )
        }
        return@launch
      }
      decentralizedRepo.saveProfileMeta(alias = alias)
      refreshLanIp()
      val identity = localIdentity ?: decentralizedRepo.getOrCreateIdentity().also { localIdentity = it }
      updateShareableCard(identity, name, alias)

      val enabledRelayUrls = _uiState.value.signaling.relayNodes
        .filter { it.isEnabled }
        .map { it.url }
      meshSignaling.start(identity, name, enabledRelayUrls)
      lanDiscovery.start(
        myPeerId = identity.peerId,
        displayName = name,
        publicKeyBase64 = identity.publicKeyBase64,
        wsPort = _uiState.value.signaling.localServerPort,
      )
      startLocalLanServerInternal(quiet = true)
      NativeBackgroundBridge.startKeepAlive(appContext, name)

      val roomConvs = conversationRepo.getAllConversations()
      val diskSnapshot = workspaceRepo.loadWorkspace()
      val mergedDisk = workspaceRepo.deduplicateWorkspaceSnapshot(
        diskSnapshot.copy(conversations = roomConvs + diskSnapshot.conversations)
      )
      val savedContacts = decentralizedRepo.getContacts()
      val savedBlocked = decentralizedRepo.getBlockedPeers()

      val currentState = _uiState.value
      val mergedSnapshot = mergeWorkspaceSnapshots(
        primary = WorkspaceSnapshot(
          conversations = currentState.conversations,
          messagesByConversation = currentState.messagesByConversation,
          pendingRequests = currentState.pendingRequests,
        ),
        secondary = mergedDisk,
      )
      val (cleanedMergedConvsRaw, cleanedMergedMsgs, expiredFilesOnUnlock) = stripExpiredMessages(
        conversations = mergedSnapshot.conversations,
        messagesByConversation = mergedSnapshot.messagesByConversation,
        nowMillis = System.currentTimeMillis(),
      )
      if (expiredFilesOnUnlock.isNotEmpty()) {
        deleteAttachmentFilesAsync(expiredFilesOnUnlock)
      }

      var updatedConvs = resetTransientPresenceToOfflineIfNotLive(cleanedMergedConvsRaw)
      var updatedMsgs = cleanedMergedMsgs

      if (updatedConvs.isEmpty()) {
        val welcomeGroupId = "swarm_general"
        val welcomeThread = ConversationThread(
          id = welcomeGroupId,
          type = ConversationType.SWARM_GROUP,
          title = if (isEnglish()) "Local Swarm Group" else "مجموعة الشبكة المحلية (Swarm)",
          members = listOf(
            SwarmMember(
              peerId = identity.peerId,
              displayName = name,
              isAdmin = true,
              presence = PresenceStatus.ONLINE,
            )
          ),
          lastMessagePreview = if (isEnglish()) "Decentralized Swarm initialized" else "تم تهيئة سجل Swarm اللامركزي",
          lastTimestampMillis = System.currentTimeMillis(),
        )
        val eventMsg = ChatMessage(
          id = UUID.randomUUID().toString(),
          conversationId = welcomeGroupId,
          senderId = identity.peerId,
          senderName = if (isEnglish()) "Swarm Log" else "سجل Swarm",
          text = if (isEnglish()) {
            "$name created this decentralized group. Add members by Peer ID or start calling directly."
          } else {
            "أنشأ $name هذه المجموعة اللامركزية. يمكنك إضافة أعضاء بالمعرّف أو إنشاء مجموعات جديدة والاتصال مباشرة."
          },
          timestampMillis = System.currentTimeMillis(),
          isLocal = false,
          isSystem = true,
        )
        updatedConvs = listOf(welcomeThread)
        updatedMsgs = mapOf(welcomeGroupId to listOf(eventMsg))
      }

      if (cellKey.isNotEmpty()) {
        val slug = cellKey.lowercase().replace(Regex("[^a-z0-9_\\u0600-\\u06FF]"), "_").ifBlank { "cell" }
        val cellConvId = "cell_$slug"
        val existingCell = updatedConvs.firstOrNull { it.id == cellConvId }
        if (existingCell == null) {
          val cellThread = ConversationThread(
            id = cellConvId,
            type = ConversationType.SWARM_GROUP,
            title = if (isEnglish()) "Cell: $cellKey" else "خلية: $cellKey",
            cellKey = cellKey,
            members = listOf(
              SwarmMember(
                peerId = identity.peerId,
                displayName = name,
                isAdmin = true,
                presence = PresenceStatus.ONLINE,
              )
            ),
            lastMessagePreview = if (isEnglish()) "Linked to Cell key: $cellKey" else "تم ربط الجلسة بمفتاح الخلية: $cellKey",
            lastTimestampMillis = System.currentTimeMillis(),
          )
          val cellEvent = ChatMessage(
            id = UUID.randomUUID().toString(),
            conversationId = cellConvId,
            senderId = identity.peerId,
            senderName = if (isEnglish()) "Cell Log" else "سجل الخلية",
            text = if (isEnglish()) {
              "«$name» joined Cell «$cellKey»."
            } else {
              "انضم «$name» برمز (${matched.code}) إلى الخلية المرتبطة بالمفتاح «$cellKey»."
            },
            timestampMillis = System.currentTimeMillis(),
            isLocal = false,
            isSystem = true,
          )
          updatedConvs = listOf(cellThread) + updatedConvs
          updatedMsgs = updatedMsgs + (cellConvId to listOf(cellEvent))
        } else {
          updatedConvs = updatedConvs.map { conv ->
            if (conv.id == cellConvId) {
              val hasMe = conv.members.any { it.peerId == identity.peerId }
              val nextMembers = if (hasMe) conv.members else {
                conv.members + SwarmMember(identity.peerId, name, isAdmin = false, presence = PresenceStatus.ONLINE)
              }
              conv.copy(cellKey = cellKey, members = nextMembers)
            } else conv
          }
        }
      }

      val mergedContacts = mergeContactLists(
        saved = savedContacts,
        current = currentState.contacts,
        directConvs = updatedConvs,
        blockedPeers = savedBlocked,
        myPeerId = identity.peerId,
      )
      val savedContactIds = savedContacts.map { it.peerId.trim().lowercase() }.toSet()
      mergedContacts.forEach { contact ->
        if (contact.peerId.trim().lowercase() !in savedContactIds) {
          decentralizedRepo.upsertContact(contact)
        }
      }

      val targetActiveConvId = pendingLaunchConversationId?.takeIf { cid ->
        updatedConvs.any { it.id == cid }
      }
      pendingLaunchConversationId = null

      val savedBootstrapUrl = decentralizedRepo.getCustomBootstrapUrl()
      _uiState.update { state ->
        state.copy(
          isUnlocked = true,
          currentSubscriberCode = matched.code,
          cellKey = cellKey,
          displayName = name,
          alias = alias,
          conversations = updatedConvs,
          messagesByConversation = updatedMsgs,
          pendingRequests = mergedSnapshot.pendingRequests,
          contacts = mergedContacts,
          blockedPeers = savedBlocked,
          activeConversationId = targetActiveConvId,
          gateError = null,
          connectionStatus = ConnectionStatus.DISCONNECTED,
          signaling = state.signaling.copy(
            customBootstrapUrl = savedBootstrapUrl,
            wsServerUrlInput = savedBootstrapUrl.ifBlank { state.signaling.wsServerUrlInput },
            isLocalNetworkConnected = isWifiOrHotspotConnected(),
          ),
        )
      }
      if (!targetActiveConvId.isNullOrBlank()) {
        markConversationIncomingMessagesAsRead(targetActiveConvId)
      }
      pendingInviteDeepLinkUri?.let { pendingUri ->
        pendingInviteDeepLinkUri = null
        handleInviteDeepLink(pendingUri)
      }
      if (savedBootstrapUrl.isNotBlank() && !wsTransport.isConnected) {
        connectWebSocket()
      }
      updateListenerDiagnostics()
      if (isAppInForeground) {
        startPresenceWatchdogIfNeeded()
      }
      hydratePendingOutgoingQueue(updatedMsgs)
      triggerPendingQueuePairing()
      flushPendingOutgoingMessages(flushFiles = webRtcEngine.isDataChannelOpenForTarget(null))
      persistWorkspaceAsync()
    }
  }

  fun lockRoom() {
    persistDebounceJob?.cancel()
    persistDebounceJob = null
    engineScope.launch(Dispatchers.IO) {
      persistWorkspaceImmediate()
    }
    endCall()
    notificationAdapter.stopAllAlerts()
    NativeBackgroundBridge.stopKeepAlive(appContext)
    unregisterNetworkConnectivityObserver()
    callTimerJob?.cancel()
    callTimerJob = null
    callTimeoutJob?.cancel()
    callTimeoutJob = null
    ringingTimeoutJob?.cancel()
    ringingTimeoutJob = null
    incomingConnectTimeoutJob?.cancel()
    incomingConnectTimeoutJob = null
    mediaActivationJob?.cancel()
    mediaActivationJob = null
    voiceRecTimerJob?.cancel()
    voiceRecTimerJob = null
    groupCallNoticeJob?.cancel()
    groupCallNoticeJob = null
    bannerDismissJob?.cancel()
    bannerDismissJob = null
    statusBannerDismissJob?.cancel()
    statusBannerDismissJob = null
    localTypingIdleJob?.cancel()
    localTypingIdleJob = null
    disappearingCleanupJob?.cancel()
    disappearingCleanupJob = null
    presenceWatchdogJob?.cancel()
    presenceWatchdogJob = null
    lastTypingSentAtMillis = 0L
    lastTypingSentConvId = ""
    remoteTypingExpiryJobs.values.forEach { it.cancel() }
    remoteTypingExpiryJobs.clear()
    voiceRecorder.stopAndDiscard()
    voicePlayer.stop()
    wsTransport.disconnect()
    localWsServer.stop()
    lanDiscovery.stop()
    meshSignaling.stopAll()
    webRtcEngine.resetConnection()
    activeFileTransferJobs.values.forEach { it.cancel() }
    activeFileTransferJobs.clear()
    pendingAttachmentBytesCache.clear()
    pendingOutgoingQueue.clear()
    lastPeerActivityMillis.clear()
    pendingAutoOfferPeers.clear()
    autoPairingInFlight.clear()
    pendingMeshTargetPeerId = ""
    pendingMeshTargetPublicKey = ""
    pendingLaunchConversationId = null
    engineScope.launch {
      subscriberRepo.setAutoLoginEnabled(false)
    }
    _uiState.update { state ->
      state.copy(
        isUnlocked = false,
        activeConversationId = null,
        connectionStatus = ConnectionStatus.LOCKED,
        isDataChannelOpen = false,
        showSettingsModal = false,
        showDetailsDrawer = false,
        showConnectionSheet = false,
        showQrModal = false,
        showAddContactModal = false,
        showCreateSwarmModal = false,
        incomingCallPrompt = null,
        activeMessageBanner = null,
        unreadAnchorMessageId = null,
        typingPeersByConversation = emptyMap(),
        signaling = state.signaling.copy(
          isLocalServerRunning = false,
          isWsConnected = false,
          isWsReconnecting = false,
          activePeerSessionCount = 0,
        ),
      )
    }
    updateListenerDiagnostics()
  }

  fun cyclePresence() {
    val next = when (_uiState.value.presence) {
      PresenceStatus.ONLINE -> PresenceStatus.BUSY
      PresenceStatus.BUSY -> PresenceStatus.OFFLINE
      PresenceStatus.OFFLINE -> PresenceStatus.ONLINE
    }
    _uiState.update { it.copy(presence = next) }
    engineScope.launch { decentralizedRepo.saveProfileMeta(presence = next) }
    webRtcEngine.sendPeerGreeting(_uiState.value.displayName, _uiState.value.myPeerId, next)
  }

  fun updateProfileDetails(displayName: String, alias: String) {
    val cleanName = displayName.trim().ifBlank { _uiState.value.displayName }
    val cleanAlias = alias.trim()
    _uiState.update { it.copy(displayName = cleanName, alias = cleanAlias) }
    localIdentity?.let { updateShareableCard(it, cleanName, cleanAlias) }
    meshSignaling.updateDisplayName(cleanName)
    engineScope.launch {
      decentralizedRepo.saveProfileMeta(alias = cleanAlias)
      subscriberRepo.verifyAndSaveSession(_uiState.value.currentSubscriberCode, cleanName)
    }
  }

  fun updateProfilePicture(uri: Uri) {
    engineScope.launch(Dispatchers.IO) {
      val storedUri = runCatching {
        val dir = File(appContext.filesDir, "profile_avatars").apply { mkdirs() }
        val destFile = File(dir, "avatar_${System.currentTimeMillis()}.jpg")
        appContext.contentResolver.openInputStream(uri)?.use { input ->
          destFile.outputStream().use { output ->
            input.copyTo(output)
          }
        }
        if (destFile.exists() && destFile.length() > 0L) {
          dir.listFiles()?.forEach { existing ->
            if (existing.name != destFile.name) {
              runCatching { existing.delete() }
            }
          }
          Uri.fromFile(destFile).toString()
        } else {
          uri.toString()
        }
      }.getOrElse { uri.toString() }

      _uiState.update { it.copy(profileImageUri = storedUri) }
      decentralizedRepo.saveProfileMeta(profileImageUri = storedUri)
      if (_uiState.value.isUnlocked) {
        webRtcEngine.sendPeerGreeting(
          _uiState.value.displayName,
          _uiState.value.myPeerId,
          _uiState.value.presence,
        )
      }
      withContext(Dispatchers.Main) {
        Toast.makeText(
          appContext,
          if (isEnglish()) "Profile photo updated" else "تم تحديث الصورة الشخصية",
          Toast.LENGTH_SHORT,
        ).show()
      }
    }
  }

  fun saveConversationPeerAsContact(conversationId: String) {
    val state = _uiState.value
    val conv = state.conversations.firstOrNull { it.id == conversationId } ?: return
    if (conv.type != ConversationType.DIRECT || conv.peerId.isBlank()) return
    val normalizedId = conv.peerId.trim().lowercase()
    val lanMatch = state.lanDiscoveredPeers.firstOrNull { it.peerId.equals(normalizedId, ignoreCase = true) }
    val pubKey = meshTargetPublicKeys[normalizedId]
      ?: meshTargetPublicKeys[conv.peerId]
      ?: lanMatch?.publicKeyBase64.orEmpty()
    val peer = DecentralizedPeer(
      peerId = normalizedId,
      displayName = conv.title.ifBlank { "Kaiba Peer" },
      alias = conv.alias,
      publicKeyBase64 = pubKey,
      isTrusted = true,
      presence = conv.presence,
      lastKnownLanIp = lanMatch?.lastKnownLanIp,
      lanWsPort = lanMatch?.lanWsPort ?: 8765,
    )
    upsertContactImmediateAndPersist(
      peer = peer,
      unblockIfBlocked = true,
      showSavedToast = true,
      isAutoAdd = false,
    )
  }

  private fun isGenericPeerDisplayName(name: String): Boolean {
    return CallerDisplayNameResolver.isNonCustomDisplayName(name)
  }

  private fun upsertContactImmediateAndPersist(
    peer: DecentralizedPeer,
    unblockIfBlocked: Boolean = false,
    showSavedToast: Boolean = false,
    isAutoAdd: Boolean = false,
  ) {
    val normalizedId = peer.peerId.trim().lowercase()
    val myId = _uiState.value.myPeerId.trim().lowercase()
    if (
      normalizedId.isBlank() ||
      normalizedId == myId ||
      normalizedId == WebRtcEngine.DEFAULT_PEER_KEY ||
      normalizedId.startsWith("peer_")
    ) {
      return
    }
    val lanMatch = _uiState.value.lanDiscoveredPeers.firstOrNull {
      it.peerId.equals(normalizedId, ignoreCase = true)
    }
    val pubKey = peer.publicKeyBase64.ifBlank {
      meshTargetPublicKeys[normalizedId]
        ?: meshTargetPublicKeys[peer.peerId]
        ?: lanMatch?.publicKeyBase64.orEmpty()
    }
    if (pubKey.isNotBlank()) {
      meshTargetPublicKeys[normalizedId] = pubKey
    }
    var mergedToPersist: DecentralizedPeer? = null
    _uiState.update { state ->
      val existing = state.contacts.toMutableList()
      val idx = existing.indexOfFirst { it.peerId.equals(normalizedId, ignoreCase = true) }
      val merged = if (idx >= 0) {
        val old = existing[idx]
        val chosenName = when {
          !isAutoAdd && peer.displayName.isNotBlank() -> peer.displayName.trim()
          isGenericPeerDisplayName(old.displayName) && peer.displayName.isNotBlank() -> peer.displayName.trim()
          else -> old.displayName.ifBlank { peer.displayName.trim().ifBlank { "Kaiba Peer" } }
        }
        old.copy(
          displayName = chosenName,
          alias = peer.alias.ifBlank { old.alias },
          publicKeyBase64 = pubKey.ifBlank { old.publicKeyBase64 },
          isTrusted = true,
          presence = if (peer.presence != PresenceStatus.OFFLINE) peer.presence else old.presence,
          lastKnownLanIp = peer.lastKnownLanIp ?: old.lastKnownLanIp,
          lanWsPort = lanMatch?.lanWsPort ?: peer.lanWsPort,
          avatarBase64 = peer.avatarBase64?.takeIf { it.isNotBlank() } ?: old.avatarBase64,
        )
      } else {
        peer.copy(
          peerId = normalizedId,
          displayName = peer.displayName.trim().ifBlank { if (isEnglish()) "Kaiba Peer" else "نظير Kaiba Cell" },
          publicKeyBase64 = pubKey,
          isTrusted = true,
          lastKnownLanIp = peer.lastKnownLanIp ?: lanMatch?.lastKnownLanIp,
          lanWsPort = lanMatch?.lanWsPort ?: peer.lanWsPort,
        )
      }
      mergedToPersist = merged
      if (idx >= 0) existing[idx] = merged else existing.add(0, merged)
      val nextBlocked = if (unblockIfBlocked) {
        state.blockedPeers.filterNot { it.peerId.equals(normalizedId, ignoreCase = true) }
      } else {
        state.blockedPeers
      }
      state.copy(
        contacts = existing,
        blockedPeers = nextBlocked,
      )
    }
    val finalPeer = mergedToPersist ?: return
    engineScope.launch {
      decentralizedRepo.upsertContact(finalPeer)
      if (unblockIfBlocked) {
        decentralizedRepo.unblockPeer(normalizedId)
      }
      if (showSavedToast) {
        withContext(Dispatchers.Main) {
          Toast.makeText(
            appContext,
            if (isEnglish()) "Saved to contacts" else "تم حفظ جهة الاتصال",
            Toast.LENGTH_SHORT,
          ).show()
        }
      }
    }
  }

  fun setStrictAuthorizedOnly(enabled: Boolean) {
    _uiState.update { it.copy(strictAuthorizedOnly = enabled) }
    engineScope.launch { decentralizedRepo.setStrictAuthorizedOnly(enabled) }
  }

  fun regenerateDecentralizedIdentity() {
    engineScope.launch {
      val identity = decentralizedRepo.regenerateIdentity()
      localIdentity = identity
      updateShareableCard(identity, _uiState.value.displayName, _uiState.value.alias)
      if (_uiState.value.isUnlocked) {
        val enabledRelayUrls = _uiState.value.signaling.relayNodes
          .filter { it.isEnabled }
          .map { it.url }
        meshSignaling.start(identity, _uiState.value.displayName, enabledRelayUrls)
        lanDiscovery.start(
          myPeerId = identity.peerId,
          displayName = _uiState.value.displayName,
          publicKeyBase64 = identity.publicKeyBase64,
          wsPort = _uiState.value.signaling.localServerPort,
        )
      }
      setStatusBanner(
        if (isEnglish()) "Generated new Peer ID: ${DecentralizedIdentityCrypto.shortPeerId(identity.peerId)}"
        else "تم توليد معرّف جديد: ${DecentralizedIdentityCrypto.shortPeerId(identity.peerId)}"
      )
    }
  }

  fun updateSearchQuery(query: String) {
    _uiState.update { it.copy(searchQuery = query) }
  }

  fun setAppForeground(inForeground: Boolean) {
    val changed = isAppInForeground != inForeground
    isAppInForeground = inForeground
    (appContext as? com.example.KaibaCellApplication)?.isAppInForeground = inForeground
    val state = _uiState.value
    if (inForeground) {
      lanDiscovery.setBackgroundIdle(false)
      meshSignaling.setBackgroundIdle(false)
      wsTransport.setBackgroundIdle(false)
      if (state.isUnlocked) {
        startDisappearingMessagesCleanupJob()
        startPresenceWatchdogIfNeeded()
        reconcileAllPeerPresences()
      }
      purgeExpiredMessagesNow()
      refreshNotificationPermission()
      val activeId = state.activeConversationId
      if (state.isUnlocked && !activeId.isNullOrBlank() && !state.callState.isInCall) {
        markConversationIncomingMessagesAsRead(activeId)
        ensureAutoPairingForConversation(activeId)
      }
      evaluateBackgroundPowerState()
    } else if (state.isUnlocked) {
      if (changed) {
        NativeBackgroundBridge.startKeepAlive(appContext, state.displayName)
      }
      evaluateBackgroundPowerState()
      ensureStartedInBackground()
    } else {
      evaluateBackgroundPowerState()
    }
  }

  fun onScreenOffIdleCheck() {
    if (!hasActiveBackgroundWork()) {
      evaluateBackgroundPowerState()
    }
  }

  fun evaluateBackgroundPowerState() {
    val state = _uiState.value
    val hasActiveCall = isCallInProgress() || webRtcEngine.isCallActive
    val hasActiveTransfer = hasActiveFileTransfer()
    val hasActiveWork = hasActiveCall || hasActiveTransfer

    NativeBackgroundBridge.updateTaskState(
      context = appContext,
      inForeground = isAppInForeground,
      hasActiveCall = hasActiveCall,
      hasActiveTransfer = hasActiveTransfer,
      displayName = state.displayName,
    )

    if (!isAppInForeground && !hasActiveWork) {
      // Idle in background with no active call or file transfer: aggressively throttle timers/UDP/WebRTC
      lanDiscovery.setBackgroundIdle(true)
      disappearingCleanupJob?.cancel()
      disappearingCleanupJob = null
      presenceWatchdogJob?.cancel()
      presenceWatchdogJob = null
      meshSignaling.setBackgroundIdle(true)
      wsTransport.setBackgroundIdle(true)
      engineScope.launch(mediaDispatcher) {
        if (!isAppInForeground && !hasActiveBackgroundWork()) {
          webRtcEngine.releaseIdleResourcesForBackground()
        }
      }
    } else {
      meshSignaling.setBackgroundIdle(false)
      wsTransport.setBackgroundIdle(false)
      if (isAppInForeground) {
        lanDiscovery.setBackgroundIdle(false)
        if (state.isUnlocked && disappearingCleanupJob?.isActive != true) {
          startDisappearingMessagesCleanupJob()
        }
        if (state.isUnlocked && presenceWatchdogJob?.isActive != true) {
          startPresenceWatchdogIfNeeded()
        }
      }
    }
  }

  fun isAppCurrentlyInForeground(): Boolean = isAppInForeground

  fun isCallInProgress(): Boolean {
    val state = _uiState.value
    return state.callState.lifecycleState != CallLifecycleState.IDLE ||
      state.incomingCallPrompt != null ||
      hasActiveTelecomConnection()
  }

  fun handleNotificationIntent(conversationId: String?, isIncomingCallWake: Boolean) {
    if (isIncomingCallWake) {
      _uiState.update {
        it.copy(
          showSettingsModal = false,
          showAddContactModal = false,
          showQrModal = false,
          showCreateSwarmModal = false,
          showSubscribersModal = false,
          showConnectionSheet = false,
          showDetailsDrawer = false,
        )
      }
      return
    }
    if (!conversationId.isNullOrBlank()) {
      if (_uiState.value.isUnlocked) {
        selectConversation(conversationId)
      } else {
        pendingLaunchConversationId = conversationId
      }
    }
  }

  fun handleInviteDeepLink(rawUri: String) {
    val cleanUri = rawUri.trim()
    if (cleanUri.isEmpty()) return
    if (!_uiState.value.isUnlocked) {
      pendingInviteDeepLinkUri = cleanUri
      return
    }
    addPeerOrStartDirectChat(cleanUri) { error ->
      if (error == null) {
        _uiState.update { it.copy(showAddContactModal = false) }
        setStatusBanner(
          if (isEnglish()) "Contact added via invite link!" else "تمت إضافة جهة الاتصال عبر رابط الدعوة بنجاح"
        )
      } else {
        setStatusBanner(error)
      }
    }
  }

  private fun computeUnreadAnchorId(state: MirsalUiState, conversationId: String): String? {
    val conv = state.conversations.firstOrNull { it.id == conversationId }
    val list = state.messagesByConversation[conversationId].orEmpty()
    val firstUnread = list.firstOrNull {
      !it.isLocal && !it.isSystem && it.deliveryState != MessageDeliveryState.READ
    }?.id
    if (firstUnread != null) return firstUnread
    val unread = conv?.unreadCount ?: 0
    if (unread > 0) {
      return list.filter { !it.isLocal && !it.isSystem }.takeLast(unread).firstOrNull()?.id
    }
    return null
  }

  fun selectConversation(conversationId: String) {
    _uiState.update { state ->
      val anchorId = computeUnreadAnchorId(state, conversationId)
      val updatedConvs = state.conversations.map { conv ->
        if (conv.id == conversationId) conv.copy(unreadCount = 0) else conv
      }
      val nextBanner = if (state.activeMessageBanner?.conversationId == conversationId) null else state.activeMessageBanner
      state.copy(
        activeConversationId = conversationId,
        conversations = updatedConvs,
        replyingToMessage = null,
        activeMessageBanner = nextBanner,
        unreadAnchorMessageId = anchorId,
      )
    }
    markConversationIncomingMessagesAsRead(conversationId)
    ensureAutoPairingForConversation(conversationId)
    persistWorkspaceAsync()
  }

  fun openDirectChatWithContact(peer: DecentralizedPeer) {
    val convId = ensureDirectConversation(
      peerId = peer.peerId,
      displayName = peer.displayName,
      presence = peer.presence,
      alias = peer.alias,
    )
    _uiState.update { state ->
      val anchorId = computeUnreadAnchorId(state, convId)
      val updatedConvs = state.conversations.map { conv ->
        if (conv.id == convId) conv.copy(unreadCount = 0) else conv
      }
      state.copy(
        activeConversationId = convId,
        conversations = updatedConvs,
        replyingToMessage = null,
        showContactsSheet = false,
        unreadAnchorMessageId = anchorId,
      )
    }
    markConversationIncomingMessagesAsRead(convId)
    ensureAutoPairingForConversation(convId)
    persistWorkspaceAsync()
  }

  private fun markConversationIncomingMessagesAsRead(conversationId: String) {
    val toAck = mutableListOf<ChatMessage>()
    _uiState.update { state ->
      toAck.clear()
      val list = state.messagesByConversation[conversationId].orEmpty()
      if (list.isEmpty()) return@update state
      var changed = false
      val updatedList = list.map { msg ->
        if (!msg.isLocal && !msg.isSystem && msg.deliveryState != MessageDeliveryState.READ) {
          toAck += msg
          changed = true
          msg.copy(deliveryState = MessageDeliveryState.READ)
        } else msg
      }
      val updatedConvs = state.conversations.map { conv ->
        if (conv.id == conversationId && conv.unreadCount > 0) conv.copy(unreadCount = 0) else conv
      }
      if (!changed) {
        state.copy(conversations = updatedConvs)
      } else {
        state.copy(
          conversations = updatedConvs,
          messagesByConversation = state.messagesByConversation + (conversationId to updatedList),
        )
      }
    }
    if (toAck.isNotEmpty()) {
      toAck.forEach { msg ->
        sendMessageAckSignals(
          conversationId = conversationId,
          messageId = msg.id,
          targetPeerId = msg.senderId,
          isRead = true,
        )
      }
      persistWorkspaceAsync()
    }
  }

  fun openConversationFromBanner(conversationId: String) {
    bannerDismissJob?.cancel()
    if (_uiState.value.callState.isInCall) {
      _uiState.update {
        it.copy(
          activeMessageBanner = null,
          activeConversationId = conversationId,
          unreadAnchorMessageId = computeUnreadAnchorId(it, conversationId),
        )
      }
    } else {
      selectConversation(conversationId)
    }
  }

  fun dismissMessageBanner() {
    bannerDismissJob?.cancel()
    _uiState.update { it.copy(activeMessageBanner = null) }
  }

  fun clearActiveConversationSelection() {
    val closingConvId = _uiState.value.activeConversationId
    localTypingIdleJob?.cancel()
    localTypingIdleJob = null
    if (!closingConvId.isNullOrBlank()) {
      val prefix = "$closingConvId|"
      remoteTypingExpiryJobs.keys
        .filter { it.startsWith(prefix) }
        .forEach { key -> remoteTypingExpiryJobs.remove(key)?.cancel() }
    }
    voicePlayer.stop()
    if (activeFileTransferJobs.isEmpty()) {
      pendingAttachmentBytesCache.clear()
    }
    _uiState.update { state ->
      val updatedTyping = if (!closingConvId.isNullOrBlank()) {
        state.typingPeersByConversation - closingConvId
      } else {
        state.typingPeersByConversation
      }
      state.copy(
        activeConversationId = null,
        showDetailsDrawer = false,
        unreadAnchorMessageId = null,
        replyingToMessage = null,
        playingAttachmentId = null,
        typingPeersByConversation = updatedTyping,
      )
    }
    persistWorkspaceAsync()
  }

  fun addPeerOrStartDirectChat(rawInput: String, customName: String = "", onResult: (String?) -> Unit) {
    val decoded = DecentralizedIdentityCrypto.decodePeerCard(rawInput)
    decoded.onSuccess { card ->
      if (card.peerId == _uiState.value.myPeerId) {
        onResult(if (isEnglish()) "Cannot message your own Peer ID" else "لا يمكنك مراسلة معرّفك الشخصي")
        return@onSuccess
      }
      val displayName = customName.trim().ifBlank { card.displayName }
      val peer = DecentralizedPeer(
        peerId = card.peerId,
        displayName = displayName,
        alias = card.alias,
        publicKeyBase64 = card.publicKeyBase64,
        isTrusted = true,
        presence = PresenceStatus.ONLINE,
      )
      if (peer.publicKeyBase64.isNotBlank()) {
        meshTargetPublicKeys[peer.peerId] = peer.publicKeyBase64
      }
      upsertContactImmediateAndPersist(
        peer = peer,
        unblockIfBlocked = true,
        showSavedToast = true,
        isAutoAdd = false,
      )
      val convId = ensureDirectConversation(peer.peerId, peer.displayName, PresenceStatus.ONLINE, peer.alias)
      _uiState.update { it.copy(activeConversationId = convId, searchQuery = "") }
      ensureAutoPairingForConversation(convId)
      persistWorkspaceAsync()
      onResult(null)
    }.onFailure { err ->
      onResult(err.message ?: if (isEnglish()) "Invalid Peer ID" else "تعذر قراءة المعرّف")
    }
  }

  fun createSwarmGroup(title: String, memberInputs: List<String>, onResult: (String?) -> Unit) {
    val cleanTitle = title.trim()
    if (cleanTitle.isEmpty()) {
      onResult(if (isEnglish()) "Please enter a Swarm group name" else "يرجى إدخال اسم لمجموعة Swarm")
      return
    }
    val myId = _uiState.value.myPeerId
    val myName = _uiState.value.displayName.ifBlank { if (isEnglish()) "Me" else "أنا" }
    val members = mutableListOf(
      SwarmMember(peerId = myId, displayName = myName, isAdmin = true, presence = _uiState.value.presence)
    )
    memberInputs.forEach { raw ->
      val trimmed = raw.trim()
      if (trimmed.isNotEmpty()) {
        val matchedContact = _uiState.value.contacts.firstOrNull {
          it.peerId.equals(trimmed, ignoreCase = true) || it.displayName.equals(trimmed, ignoreCase = true)
        }
        if (matchedContact != null && members.none { it.peerId == matchedContact.peerId }) {
          members += SwarmMember(
            peerId = matchedContact.peerId,
            displayName = matchedContact.displayName,
            isAdmin = false,
            presence = matchedContact.presence,
          )
        } else {
          DecentralizedIdentityCrypto.decodePeerCard(trimmed).onSuccess { card ->
            if (card.peerId != myId && members.none { it.peerId == card.peerId }) {
              if (card.publicKeyBase64.isNotBlank()) {
                meshTargetPublicKeys[card.peerId] = card.publicKeyBase64
              }
              members += SwarmMember(peerId = card.peerId, displayName = card.displayName, isAdmin = false)
            }
          }
        }
      }
    }

    val convId = "swarm_${UUID.randomUUID().toString().take(8)}"
    val thread = ConversationThread(
      id = convId,
      type = ConversationType.SWARM_GROUP,
      title = cleanTitle,
      members = members,
      lastMessagePreview = if (isEnglish()) "$myName created the group (${members.size})" else "أنشأ $myName المجموعة (${members.size} أعضاء)",
      lastTimestampMillis = System.currentTimeMillis(),
    )
    val eventMsg = ChatMessage(
      id = UUID.randomUUID().toString(),
      conversationId = convId,
      senderId = myId,
      senderName = if (isEnglish()) "Swarm Log" else "سجل Swarm",
      text = if (isEnglish()) "$myName created «$cleanTitle» (${members.size} members)" else "أنشأ $myName مجموعة «$cleanTitle» (${members.size} أعضاء)",
      timestampMillis = System.currentTimeMillis(),
      isLocal = false,
      isSystem = true,
    )
    _uiState.update { state ->
      state.copy(
        conversations = listOf(thread) + state.conversations,
        messagesByConversation = state.messagesByConversation + (convId to listOf(eventMsg)),
        activeConversationId = convId,
        showCreateSwarmModal = false,
      )
    }
    persistWorkspaceAsync()
    onResult(null)
  }

  fun addMemberToActiveSwarm(rawPeerInput: String, onResult: (String?) -> Unit) {
    val convId = _uiState.value.activeConversationId ?: return
    val conv = _uiState.value.conversations.firstOrNull { it.id == convId } ?: return
    if (conv.type != ConversationType.SWARM_GROUP) return

    val decoded = DecentralizedIdentityCrypto.decodePeerCard(rawPeerInput)
    decoded.onSuccess { card ->
      if (conv.members.any { it.peerId == card.peerId }) {
        onResult(if (isEnglish()) "Member already in group" else "هذا العضو موجود بالفعل في المجموعة")
        return@onSuccess
      }
      if (card.publicKeyBase64.isNotBlank()) {
        meshTargetPublicKeys[card.peerId] = card.publicKeyBase64
      }
      val newMember = SwarmMember(peerId = card.peerId, displayName = card.displayName, isAdmin = false)
      _uiState.update { state ->
        state.copy(
          conversations = state.conversations.map {
            if (it.id == convId) it.copy(members = it.members + newMember) else it
          }
        )
      }
      appendSystemEvent(
        convId,
        if (isEnglish()) "Invited «${card.displayName}» to group" else "تمت دعوة «${card.displayName}» إلى المجموعة",
      )
      onResult(null)
    }.onFailure { err ->
      onResult(err.message ?: if (isEnglish()) "Could not add member" else "تعذر إضافة العضو")
    }
  }

  fun toggleMemberAdmin(peerId: String) {
    val convId = _uiState.value.activeConversationId ?: return
    var targetName = ""
    var promoted = false
    _uiState.update { state ->
      state.copy(
        conversations = state.conversations.map { conv ->
          if (conv.id == convId) {
            conv.copy(
              members = conv.members.map { m ->
                if (m.peerId == peerId) {
                  targetName = m.displayName
                  promoted = !m.isAdmin
                  m.copy(isAdmin = !m.isAdmin)
                } else m
              }
            )
          } else conv
        }
      )
    }
    if (targetName.isNotBlank()) {
      appendSystemEvent(
        convId,
        if (isEnglish()) {
          if (promoted) "Promoted «$targetName» to Admin" else "Removed Admin role from «$targetName»"
        } else {
          if (promoted) "تمت ترقية «$targetName» إلى مشرف (Admin)" else "تمت إزالة صلاحية الإشراف من «$targetName»"
        },
      )
    }
  }

  fun removeMemberFromSwarm(peerId: String) {
    val convId = _uiState.value.activeConversationId ?: return
    var removedName = ""
    _uiState.update { state ->
      state.copy(
        conversations = state.conversations.map { conv ->
          if (conv.id == convId) {
            val target = conv.members.firstOrNull { it.peerId == peerId }
            removedName = target?.displayName.orEmpty()
            conv.copy(members = conv.members.filterNot { it.peerId == peerId })
          } else conv
        }
      )
    }
    if (removedName.isNotBlank()) {
      appendSystemEvent(
        convId,
        if (isEnglish()) "«$removedName» left the group" else "غادر «$removedName» المجموعة",
      )
    }
  }

  fun leaveOrDeleteActiveConversation() {
    val currentState = _uiState.value
    val convId = currentState.activeConversationId ?: return
    if (currentState.voiceRecording.isRecording) {
      cancelVoiceRecording()
    }
    val deletedAttachments = currentState.messagesByConversation[convId]
      .orEmpty()
      .mapNotNull { it.attachment?.id }
      .toSet()
    val shouldStopPlayback = currentState.playingAttachmentId != null &&
      currentState.playingAttachmentId in deletedAttachments
    if (shouldStopPlayback) {
      voicePlayer.stop()
    }
    currentState.messagesByConversation[convId].orEmpty().forEach {
      pendingAttachmentBytesCache.remove(it.id)
      pendingOutgoingQueue.remove(it.id)
    }
    roomConversationsCache.remove(convId)
    engineScope.launch(Dispatchers.IO) {
      pendingMessageRepo.deleteByConversation(convId)
      conversationRepo.deleteById(convId)
    }
    _uiState.update { state ->
      val remaining = state.conversations.filterNot { it.id == convId }
      state.copy(
        conversations = remaining,
        messagesByConversation = state.messagesByConversation - convId,
        typingPeersByConversation = state.typingPeersByConversation - convId,
        activeConversationId = null,
        showDetailsDrawer = false,
        unreadAnchorMessageId = null,
        replyingToMessage = null,
        draftMessage = "",
        playingAttachmentId = if (shouldStopPlayback) null else state.playingAttachmentId,
        activeMessageBanner = state.activeMessageBanner?.takeUnless { it.conversationId == convId },
      )
    }
    persistWorkspaceAsync()
  }

  fun togglePinConversation(conversationId: String) {
    var nextPinned: Boolean? = null
    _uiState.update { state ->
      val updated = state.conversations.map { conv ->
        if (conv.id == conversationId) {
          val toggled = !conv.isPinned
          nextPinned = toggled
          conv.copy(isPinned = toggled)
        } else conv
      }
      if (nextPinned == null) return@update state
      val sorted = sortConversations(updated)
      sorted.firstOrNull { it.id == conversationId }?.let { roomConversationsCache[it.id] = it }
      state.copy(conversations = sorted)
    }
    val pinned = nextPinned ?: return
    engineScope.launch(Dispatchers.IO) {
      conversationRepo.setPinned(conversationId, pinned)
      persistWorkspaceImmediate()
    }
  }

  fun markAllConversationsAsRead() {
    val ackQueue = mutableListOf<Pair<String, ChatMessage>>()
    _uiState.update { state ->
      ackQueue.clear()
      val updatedMessages = state.messagesByConversation.mapValues { (convId, list) ->
        list.map { msg ->
          if (!msg.isLocal && !msg.isSystem && msg.deliveryState != MessageDeliveryState.READ) {
            ackQueue += (convId to msg)
            msg.copy(deliveryState = MessageDeliveryState.READ)
          } else msg
        }
      }
      val updatedConversations = state.conversations.map { conv ->
        val cleared = if (conv.unreadCount != 0) conv.copy(unreadCount = 0) else conv
        roomConversationsCache[cleared.id] = cleared
        cleared
      }
      state.copy(
        conversations = updatedConversations,
        messagesByConversation = updatedMessages,
        activeMessageBanner = null,
        unreadAnchorMessageId = null,
      )
    }
    ackQueue.forEach { (convId, msg) ->
      sendMessageAckSignals(
        conversationId = convId,
        messageId = msg.id,
        targetPeerId = msg.senderId,
        isRead = true,
      )
    }
    engineScope.launch(Dispatchers.IO) {
      conversationRepo.markAllAsRead()
      persistWorkspaceImmediate()
    }
  }

  fun toggleMuteActiveConversation() {
    val convId = _uiState.value.activeConversationId ?: return
    _uiState.update { state ->
      state.copy(
        conversations = state.conversations.map {
          if (it.id == convId) it.copy(isMuted = !it.isMuted) else it
        }
      )
    }
    persistWorkspaceAsync()
  }

  fun clearActiveConversationMessages() {
    val convId = _uiState.value.activeConversationId ?: return
    _uiState.value.messagesByConversation[convId].orEmpty().forEach {
      pendingAttachmentBytesCache.remove(it.id)
      pendingOutgoingQueue.remove(it.id)
    }
    engineScope.launch { pendingMessageRepo.deleteByConversation(convId) }
    _uiState.update { state ->
      state.copy(
        messagesByConversation = state.messagesByConversation + (convId to emptyList()),
        conversations = state.conversations.map {
          if (it.id == convId) {
            it.copy(lastMessagePreview = if (isEnglish()) "Messages cleared" else "تم مسح سجل الرسائل")
          } else it
        },
      )
    }
    persistWorkspaceAsync()
  }

  fun acceptPendingRequest(requestId: String) {
    val req = _uiState.value.pendingRequests.firstOrNull { it.id == requestId } ?: return
    upsertContactImmediateAndPersist(
      peer = DecentralizedPeer(
        peerId = req.fromPeerId,
        displayName = req.fromDisplayName,
        alias = req.fromAlias,
        publicKeyBase64 = req.fromPublicKey,
        isTrusted = true,
        presence = PresenceStatus.ONLINE,
      ),
      unblockIfBlocked = true,
      isAutoAdd = false,
    )
    if (req.fromPublicKey.isNotBlank()) {
      meshTargetPublicKeys[req.fromPeerId] = req.fromPublicKey
    }
    val swarmConv = req.conversationId.takeIf { it.isNotBlank() }?.let { cid ->
      _uiState.value.conversations.firstOrNull { it.id == cid && it.type == ConversationType.SWARM_GROUP }
    }
    val convId = swarmConv?.id ?: ensureDirectConversation(req.fromPeerId, req.fromDisplayName, PresenceStatus.ONLINE, req.fromAlias)
    _uiState.update { state ->
      val clearPrompt = if (state.incomingCallPrompt?.requestId == requestId) null else state.incomingCallPrompt
      if (clearPrompt == null && state.incomingCallPrompt?.requestId == requestId) {
        notificationAdapter.stopIncomingCallAlert()
      }
      state.copy(
        pendingRequests = state.pendingRequests.filterNot { it.id == requestId },
        activeConversationId = convId,
        incomingCallPrompt = clearPrompt,
      )
    }

    if (req.isCallRequest && req.offerSdp.isNotBlank()) {
      notificationAdapter.stopIncomingCallAlert()
      if (!_uiState.value.callState.isGroupCall) {
        resetPeerSessionQuietly()
      }
      pendingMeshTargetPeerId = req.fromPeerId
      pendingMeshTargetPublicKey = req.fromPublicKey
      peerOfferConversationMap[req.fromPeerId] = convId
      _uiState.update { state ->
        val existingParticipants = state.callState.participants
        val nextParticipants = if (existingParticipants.any { it.peerId == req.fromPeerId }) {
          existingParticipants
        } else {
          existingParticipants + CallParticipant(
            peerId = req.fromPeerId,
            displayName = req.fromDisplayName,
            connectionStatus = ConnectionStatus.CONNECTING,
          )
        }
        state.copy(
          connectionStatus = ConnectionStatus.CONNECTING,
          callState = state.callState.copy(
            remotePeerName = req.fromDisplayName,
            remotePeerId = req.fromPeerId,
            activeCallConversationId = convId,
            participants = nextParticipants,
          ),
          signaling = state.signaling.copy(
            activeRemotePeerId = req.fromPeerId,
            signalingFeedback = if (isEnglish()) "Accepted connection from ${req.fromDisplayName}" else "تم قبول طلب الاتصال من ${req.fromDisplayName}",
          ),
        )
      }
      webRtcEngine.handleRemoteOfferAndCreateAnswer(req.offerSdp, peerKey = req.fromPeerId)
    }
    persistWorkspaceAsync()
  }

  fun declinePendingRequest(requestId: String) {
    val req = _uiState.value.pendingRequests.firstOrNull { it.id == requestId } ?: return
    if (_uiState.value.incomingCallPrompt?.requestId == requestId ||
      _uiState.value.incomingCallPrompt?.peerId == req.fromPeerId
    ) {
      notificationAdapter.stopIncomingCallAlert()
    }
    if (req.isCallRequest) {
      meshSignaling.sendCallDeclined(req.fromPeerId, req.fromPublicKey)
    }
    _uiState.update { state ->
      val clearPrompt = state.incomingCallPrompt?.takeUnless {
        it.requestId == requestId || it.peerId == req.fromPeerId
      }
      state.copy(
        pendingRequests = state.pendingRequests.filterNot { it.id == requestId },
        incomingCallPrompt = clearPrompt,
      )
    }
    persistWorkspaceAsync()
  }

  fun blockPendingRequest(requestId: String) {
    val req = _uiState.value.pendingRequests.firstOrNull { it.id == requestId } ?: return
    if (_uiState.value.incomingCallPrompt?.requestId == requestId ||
      _uiState.value.incomingCallPrompt?.peerId == req.fromPeerId
    ) {
      notificationAdapter.stopIncomingCallAlert()
    }
    if (req.isCallRequest) {
      meshSignaling.sendCallDeclined(req.fromPeerId, req.fromPublicKey)
    }
    engineScope.launch {
      decentralizedRepo.blockPeer(req.fromPeerId, req.fromDisplayName)
    }
    _uiState.update { state ->
      val clearPrompt = state.incomingCallPrompt?.takeUnless {
        it.requestId == requestId || it.peerId == req.fromPeerId
      }
      state.copy(
        pendingRequests = state.pendingRequests.filterNot { it.id == requestId },
        incomingCallPrompt = clearPrompt,
      )
    }
    persistWorkspaceAsync()
  }

  // ✅ FIX #5: المستقبل لا يطلب تفاوضاً
  fun acceptIncomingCall() {
    val prompt = _uiState.value.incomingCallPrompt ?: return
    ringingTimeoutJob?.cancel()
    ringingTimeoutJob = null
    notificationAdapter.stopIncomingCallAlert()

    isCurrentCallInitiator = false

    val matchingPending = _uiState.value.pendingRequests.firstOrNull { it.id == prompt.requestId }
    if (matchingPending != null) {
      upsertContactImmediateAndPersist(
        peer = DecentralizedPeer(
          peerId = matchingPending.fromPeerId,
          displayName = matchingPending.fromDisplayName,
          alias = matchingPending.fromAlias,
          publicKeyBase64 = matchingPending.fromPublicKey,
          isTrusted = true,
          presence = PresenceStatus.ONLINE,
        ),
        unblockIfBlocked = true,
        isAutoAdd = false,
      )
      _uiState.update { state ->
        state.copy(pendingRequests = state.pendingRequests.filterNot { it.id == matchingPending.id })
      }
    }

    val convId = prompt.conversationId.ifBlank {
      _uiState.value.activeConversationId.orEmpty()
    }.ifBlank {
      ensureDirectConversation(prompt.peerId, prompt.callerName, PresenceStatus.ONLINE)
    }
    val conv = _uiState.value.conversations.firstOrNull { it.id == convId }
    if (convId.isNotBlank()) {
      _uiState.update { state ->
        val updatedConvs = state.conversations.map { item ->
          if (item.id == convId) item.copy(unreadCount = 0) else item
        }
        val nextBanner = if (state.activeMessageBanner?.conversationId == convId) null else state.activeMessageBanner
        state.copy(conversations = updatedConvs, activeMessageBanner = nextBanner)
      }
      markConversationIncomingMessagesAsRead(convId)
      persistWorkspaceAsync()
    }

    val effectivePeerId = prompt.peerId.ifBlank { WebRtcEngine.DEFAULT_PEER_KEY }
    acceptedCallPeers[effectivePeerId] = prompt.callId.ifBlank { prompt.requestId }
    if (prompt.peerId.isNotBlank()) {
      peerOfferConversationMap[prompt.peerId] = convId
    }

    webRtcEngine.upnpPortMapper.ensurePortMappedAsync()

    val defaultSpeaker = prompt.isVideoCall

    val cachedRoster = pendingCallRosters[prompt.callId].orEmpty()
    val isGroup = conv?.type == ConversationType.SWARM_GROUP ||
      prompt.groupTitle.isNotBlank() ||
      cachedRoster.size > 2
    val resolvedGroupTitle = conv?.title?.takeIf { conv.type == ConversationType.SWARM_GROUP } ?: prompt.groupTitle
    val participants = mergeRosterIntoParticipants(
      base = buildInitialParticipants(
        conv = conv,
        peerId = prompt.peerId,
        title = resolvedGroupTitle.ifBlank { prompt.callerName },
        audioActive = true,
        videoActive = prompt.isVideoCall,
      ),
      roster = cachedRoster,
      callerPeerId = prompt.peerId,
      callerName = prompt.callerName,
      videoActive = prompt.isVideoCall,
    )
    val initialSpeaker = participants.firstOrNull { !it.isLocal }?.peerId ?: participants.firstOrNull()?.peerId.orEmpty()

    _uiState.update { state ->
      state.copy(
        incomingCallPrompt = null,
        currentVideoQuality = VideoQuality.AUTO,
        callState = state.callState.copy(
          lifecycleState = CallLifecycleState.CONNECTED,
          isInCall = true,
          isGroupCall = isGroup || participants.size > 2,
          groupTitle = resolvedGroupTitle,
          pendingCallId = prompt.callId,
          requestedVideoCall = prompt.isVideoCall,
          statusText = "",
          isMicMuted = false,
          isSpeakerOn = defaultSpeaker,
          isCameraEnabled = prompt.isVideoCall,
          videoQualityMode = VideoQualityMode.AUTO,
          remotePeerName = prompt.callerName.ifBlank { state.callState.remotePeerName },
          remotePeerId = prompt.peerId.ifBlank { state.callState.remotePeerId },
          activeCallConversationId = convId,
          participants = participants,
          activeSpeakerId = initialSpeaker,
        ),
      )
    }

    if (!prompt.isSimulatedTest) {
      sendCallAcceptSignals(
        callId = prompt.callId,
        conversationId = convId,
        targetPeerId = prompt.peerId,
        isVideoCall = prompt.isVideoCall,
      )
      if (isGroup || participants.size > 2) {
        val updatedRoster = buildRosterFromCurrentCall(includeLocalAsJoined = true)
        sendCallRosterSignals(
          callId = prompt.callId,
          conversationId = convId,
          groupTitle = resolvedGroupTitle,
          isVideoCall = prompt.isVideoCall,
          participants = updatedRoster,
          explicitTargets = updatedRoster.map { it.peerId },
        )
        connectToGroupCallPeers(updatedRoster, convId)
      }
      startIncomingCallConnectTimeout(
        callId = prompt.callId,
        conversationId = convId,
        remotePeerId = prompt.peerId,
      )
    }

    val telecomConn = getTelecomConnection(prompt.callId)
    telecomConn?.markActiveFromEngine(preferSpeaker = defaultSpeaker)

    mediaActivationJob?.cancel()
    mediaActivationJob = engineScope.launch(mediaDispatcher) {
      val turnProbeDeferred = async(Dispatchers.IO) {
        runCatching { webRtcEngine.ensureFastestTurnServer() }.getOrNull()
      }
      webRtcEngine.setCallMediaAllowed(true)
      webRtcEngine.setVideoQualityMode(VideoQualityMode.AUTO)
      turnProbeDeferred.await()
      activateConnectedMedia(
        convId = convId,
        isVideo = prompt.isVideoCall,
        targetPeerId = prompt.peerId,
        conv = conv,
        isInitiator = false,
      )

      if (prompt.offerSdp.isNotBlank() &&
        _uiState.value.callState.lifecycleState == CallLifecycleState.CONNECTED
      ) {
        webRtcEngine.handleRemoteOfferAndCreateAnswer(prompt.offerSdp, peerKey = effectivePeerId)
      }
    }

    startCallTimerIfNeeded()
    if (convId.isNotBlank()) {
      val label = if (isEnglish()) {
        if (prompt.isVideoCall) "video call" else "voice call"
      } else {
        if (prompt.isVideoCall) "مكالمة الفيديو" else "المكالمة الصوتية"
      }
      appendSystemEvent(
        convId,
        if (isEnglish()) "Accepted $label and connected" else "تم قبول $label والاتصال بالطرف الآخر",
      )
    }
  }

  fun declineIncomingCall() {
    val prompt = _uiState.value.incomingCallPrompt ?: return
    ringingTimeoutJob?.cancel()
    ringingTimeoutJob = null
    notificationAdapter.stopIncomingCallAlert()

    val convId = prompt.conversationId.ifBlank {
      _uiState.value.callState.activeCallConversationId.ifBlank {
        _uiState.value.activeConversationId.orEmpty()
      }
    }

    if (!prompt.isSimulatedTest && (prompt.peerId.isNotBlank() || _uiState.value.isDataChannelOpen || _uiState.value.signaling.isWsConnected || wsTransport.isConnected)) {
      sendCallDeclineSignals(
        callId = prompt.callId,
        conversationId = convId,
        targetPeerId = prompt.peerId,
        reason = "declined",
      )
    }

    val matchingPending = _uiState.value.pendingRequests.firstOrNull { it.id == prompt.requestId }
    if (matchingPending != null) {
      _uiState.update { state ->
        state.copy(pendingRequests = state.pendingRequests.filterNot { it.id == matchingPending.id })
      }
      persistWorkspaceAsync()
    }

    disconnectTelecomConnections(DisconnectCause.REJECTED, targetCallId = prompt.callId)
    resetCallStateToIdle()
    if (convId.isNotBlank()) {
      appendSystemEvent(
        convId,
        if (isEnglish()) "Declined incoming call from «${prompt.callerName}»" else "تم رفض المكالمة الواردة من «${prompt.callerName}»",
      )
    }
  }

  fun blockIncomingCall() {
    val prompt = _uiState.value.incomingCallPrompt ?: return
    declineIncomingCall()
    if (prompt.peerId.isNotBlank()) {
      engineScope.launch {
        decentralizedRepo.blockPeer(prompt.peerId, prompt.callerName)
      }
    }
  }

  fun unblockPeer(peerId: String) {
    engineScope.launch { decentralizedRepo.unblockPeer(peerId) }
  }

  fun addSamplePendingRequestForTesting() {
    val sampleIdentity = DecentralizedIdentityCrypto.generateIdentity()
    val req = PendingRequest(
      id = UUID.randomUUID().toString(),
      fromPeerId = sampleIdentity.peerId,
      fromDisplayName = if (isEnglish()) "Tariq (Sample Request)" else "طارق (طلب تجربة)",
      fromAlias = "tariq.p2p",
      fromPublicKey = sampleIdentity.publicKeyBase64,
      isCallRequest = false,
    )
    _uiState.update { state ->
      state.copy(pendingRequests = listOf(req) + state.pendingRequests)
    }
    persistWorkspaceAsync()
  }

  fun updateDraftMessage(text: String) {
    _uiState.update { it.copy(draftMessage = text) }
    val state = _uiState.value
    val convId = state.activeConversationId
      ?: state.callState.activeCallConversationId.takeIf { state.callState.isInCall && it.isNotBlank() }
      ?: return
    if (text.isBlank()) {
      localTypingIdleJob?.cancel()
      localTypingIdleJob = null
      if (lastTypingSentAtMillis > 0L && lastTypingSentConvId.isNotBlank()) {
        sendTypingSignalForConversation(lastTypingSentConvId, isTyping = false)
        lastTypingSentAtMillis = 0L
        lastTypingSentConvId = ""
      }
      return
    }
    val now = System.currentTimeMillis()
    if (lastTypingSentConvId != convId || now - lastTypingSentAtMillis >= 2_000L) {
      lastTypingSentAtMillis = now
      lastTypingSentConvId = convId
      sendTypingSignalForConversation(convId, isTyping = true)
    }
    localTypingIdleJob?.cancel()
    localTypingIdleJob = engineScope.launch {
      delay(3_000L)
      if (lastTypingSentConvId == convId && lastTypingSentAtMillis > 0L) {
        sendTypingSignalForConversation(convId, isTyping = false)
        lastTypingSentAtMillis = 0L
        lastTypingSentConvId = ""
      }
    }
  }

  private fun sendTypingSignalForConversation(conversationId: String, isTyping: Boolean) {
    val state = _uiState.value
    val conv = state.conversations.firstOrNull { it.id == conversationId } ?: return
    val myPeerId = state.myPeerId
    if (conv.type == ConversationType.DIRECT) {
      val peerKey = conv.peerId.takeIf { it.isNotBlank() } ?: return
      webRtcEngine.sendTypingStatus(
        conversationId = conversationId,
        senderId = myPeerId,
        isTyping = isTyping,
        targetPeerKey = peerKey,
      )
    } else {
      conv.members
        .map { it.peerId }
        .filter { it.isNotBlank() && !it.equals(myPeerId, ignoreCase = true) }
        .forEach { memberId ->
          webRtcEngine.sendTypingStatus(
            conversationId = conversationId,
            senderId = myPeerId,
            isTyping = isTyping,
            targetPeerKey = memberId,
          )
        }
    }
  }

  private fun resolveExistingConversationId(
    suggestedConvId: String,
    senderKey: String,
    messageId: String? = null,
  ): String? {
    val state = _uiState.value
    if (suggestedConvId.isNotBlank() && state.conversations.any { it.id == suggestedConvId }) {
      return suggestedConvId
    }
    if (!messageId.isNullOrBlank()) {
      state.messagesByConversation.entries.firstOrNull { (_, list) ->
        list.any { it.id == messageId }
      }?.key?.let { return it }
    }
    val cleanSender = senderKey.trim().lowercase()
    if (cleanSender.isBlank()) return null
    val dmId = "dm_$cleanSender"
    return state.conversations.firstOrNull {
      it.id == dmId || (it.type == ConversationType.DIRECT && it.peerId.equals(cleanSender, ignoreCase = true))
    }?.id
  }

  private fun setRemoteTypingForPeer(conversationId: String, senderKey: String, displayName: String) {
    val key = "$conversationId:$senderKey"
    remoteTypingExpiryJobs.remove(key)?.cancel()
    _uiState.update { state ->
      val currentMap = state.typingPeersByConversation[conversationId].orEmpty()
      val updatedMap = currentMap + (senderKey to displayName)
      state.copy(typingPeersByConversation = state.typingPeersByConversation + (conversationId to updatedMap))
    }
    remoteTypingExpiryJobs[key] = engineScope.launch {
      delay(3_000L)
      clearRemoteTypingForPeer(conversationId, senderKey)
    }
  }

  private fun clearRemoteTypingForPeer(conversationId: String, senderKey: String) {
    val cleanSender = senderKey.trim().lowercase()
    if (cleanSender.isBlank()) return
    val key = "$conversationId:$cleanSender"
    remoteTypingExpiryJobs.remove(key)?.cancel()
    _uiState.update { state ->
      val currentMap = state.typingPeersByConversation[conversationId].orEmpty()
      if (!currentMap.containsKey(cleanSender)) return@update state
      val nextMap = currentMap - cleanSender
      val nextAll = if (nextMap.isEmpty()) {
        state.typingPeersByConversation - conversationId
      } else {
        state.typingPeersByConversation + (conversationId to nextMap)
      }
      state.copy(typingPeersByConversation = nextAll)
    }
  }

  fun togglePinMessage(conversationId: String, messageId: String) {
    val state = _uiState.value
    val conv = state.conversations.firstOrNull { it.id == conversationId } ?: return
    val newPinnedId = if (conv.pinnedMessageId == messageId) null else messageId
    val isPinned = newPinnedId != null
    _uiState.update { cur ->
      cur.copy(
        conversations = cur.conversations.map {
          if (it.id == conversationId) it.copy(pinnedMessageId = newPinnedId) else it
        }
      )
    }
    persistWorkspaceAsync()

    val myPeerId = state.myPeerId
    if (conv.type == ConversationType.DIRECT) {
      val peerKey = conv.peerId.takeIf { it.isNotBlank() }
      if (peerKey != null) {
        webRtcEngine.sendPinMessage(
          conversationId = conversationId,
          messageId = messageId,
          isPinned = isPinned,
          senderId = myPeerId,
          targetPeerKey = peerKey,
        )
      }
    } else {
      conv.members
        .map { it.peerId }
        .filter { it.isNotBlank() && !it.equals(myPeerId, ignoreCase = true) }
        .forEach { memberId ->
          webRtcEngine.sendPinMessage(
            conversationId = conversationId,
            messageId = messageId,
            isPinned = isPinned,
            senderId = myPeerId,
            targetPeerKey = memberId,
          )
        }
    }
  }

  fun editMessage(conversationId: String, messageId: String, rawNewText: String) {
    val newText = rawNewText.trim().take(4096)
    if (newText.isEmpty()) return
    val state = _uiState.value
    val conv = state.conversations.firstOrNull { it.id == conversationId } ?: return
    val list = state.messagesByConversation[conversationId].orEmpty()
    val target = list.firstOrNull { it.id == messageId } ?: return
    if (!target.isLocal || target.isSystem || target.text == newText) return

    val updatedList = list.map { m ->
      if (m.id == messageId) m.copy(text = newText, isEdited = true) else m
    }
    val latestMsgId = updatedList.lastOrNull()?.id
    _uiState.update { cur ->
      cur.copy(
        messagesByConversation = cur.messagesByConversation + (conversationId to updatedList),
        conversations = cur.conversations.map { c ->
          if (c.id == conversationId && latestMsgId == messageId) {
            c.copy(lastMessagePreview = newText)
          } else c
        },
      )
    }
    persistWorkspaceAsync()

    val myPeerId = state.myPeerId
    if (conv.type == ConversationType.DIRECT) {
      conv.peerId.takeIf { it.isNotBlank() }?.let { peerKey ->
        webRtcEngine.sendEditMessage(
          conversationId = conversationId,
          messageId = messageId,
          newText = newText,
          senderId = myPeerId,
          targetPeerKey = peerKey,
        )
      }
    } else {
      conv.members
        .map { it.peerId }
        .filter { it.isNotBlank() && !it.equals(myPeerId, ignoreCase = true) }
        .forEach { memberId ->
          webRtcEngine.sendEditMessage(
            conversationId = conversationId,
            messageId = messageId,
            newText = newText,
            senderId = myPeerId,
            targetPeerKey = memberId,
          )
        }
    }
  }

  fun deleteMessage(conversationId: String, messageId: String) {
    val state = _uiState.value
    val conv = state.conversations.firstOrNull { it.id == conversationId } ?: return
    val list = state.messagesByConversation[conversationId].orEmpty()
    val removed = list.firstOrNull { it.id == messageId } ?: return
    val remaining = list.filterNot { it.id == messageId }
    val nextPreview = computeLatestPreview(remaining)
    val nextTimestamp = remaining.lastOrNull()?.timestampMillis ?: conv.lastTimestampMillis

    _uiState.update { cur ->
      cur.copy(
        messagesByConversation = cur.messagesByConversation + (conversationId to remaining),
        conversations = cur.conversations.map { c ->
          if (c.id == conversationId) {
            c.copy(
              pinnedMessageId = if (c.pinnedMessageId == messageId) null else c.pinnedMessageId,
              lastMessagePreview = nextPreview,
              lastTimestampMillis = nextTimestamp,
            )
          } else c
        },
        replyingToMessage = if (cur.replyingToMessage?.id == messageId) null else cur.replyingToMessage,
      )
    }
    pendingAttachmentBytesCache.remove(messageId)
    pendingOutgoingQueue.remove(messageId)
    engineScope.launch(Dispatchers.IO) {
      pendingMessageRepo.deleteByMessageId(messageId)
    }
    removed.attachment?.localPathOrUri?.takeIf { it.isNotBlank() }?.let { path ->
      deleteAttachmentFilesAsync(listOf(path))
    }
    persistWorkspaceAsync()

    val myPeerId = state.myPeerId
    if (conv.type == ConversationType.DIRECT) {
      conv.peerId.takeIf { it.isNotBlank() }?.let { peerKey ->
        webRtcEngine.sendDeleteMessage(
          conversationId = conversationId,
          messageId = messageId,
          senderId = myPeerId,
          targetPeerKey = peerKey,
        )
      }
    } else {
      conv.members
        .map { it.peerId }
        .filter { it.isNotBlank() && !it.equals(myPeerId, ignoreCase = true) }
        .forEach { memberId ->
          webRtcEngine.sendDeleteMessage(
            conversationId = conversationId,
            messageId = messageId,
            senderId = myPeerId,
            targetPeerKey = memberId,
          )
        }
    }
  }

  fun setDisappearingMessagesDuration(conversationId: String, durationMillis: Long) {
    val sanitized = durationMillis.coerceAtLeast(0L)
    val state = _uiState.value
    val conv = state.conversations.firstOrNull { it.id == conversationId } ?: return
    if (conv.disappearingDurationMillis == sanitized) return

    _uiState.update { cur ->
      cur.copy(
        conversations = cur.conversations.map { c ->
          if (c.id == conversationId) c.copy(disappearingDurationMillis = sanitized) else c
        }
      )
    }
    val label = formatDisappearingDurationLabel(sanitized)
    val sysText = if (sanitized == 0L) {
      if (isEnglish()) "Disappearing messages turned off" else "تم إيقاف الرسائل المتلاشية"
    } else {
      if (isEnglish()) "Disappearing messages enabled ($label)" else "تم تفعيل الرسائل المتلاشية ($label)"
    }
    appendSystemEvent(conversationId, sysText)

    val myPeerId = state.myPeerId
    if (conv.type == ConversationType.DIRECT) {
      conv.peerId.takeIf { it.isNotBlank() }?.let { peerKey ->
        webRtcEngine.sendDisappearingTimer(
          conversationId = conversationId,
          durationMillis = sanitized,
          senderId = myPeerId,
          targetPeerKey = peerKey,
        )
      }
    } else {
      conv.members
        .map { it.peerId }
        .filter { it.isNotBlank() && !it.equals(myPeerId, ignoreCase = true) }
        .forEach { memberId ->
          webRtcEngine.sendDisappearingTimer(
            conversationId = conversationId,
            durationMillis = sanitized,
            senderId = myPeerId,
            targetPeerKey = memberId,
          )
        }
    }
  }

  fun setAppLockEnabled(enabled: Boolean, pin: String? = null) {
    engineScope.launch {
      decentralizedRepo.saveAppLockSettings(enabled = enabled, newPin = pin)
    }
  }

  suspend fun verifyAppLockPin(pin: String): Boolean {
    return decentralizedRepo.verifyAppLockPin(pin)
  }

  private fun applyRemoteMessageEdit(
    conversationId: String,
    messageId: String,
    newText: String,
    senderId: String,
  ) {
    val targetConvId = resolveExistingConversationId(
      suggestedConvId = conversationId,
      senderKey = senderId,
      messageId = messageId,
    ) ?: return
    var changed = false
    _uiState.update { state ->
      val list = state.messagesByConversation[targetConvId].orEmpty()
      val updatedList = list.map { msg ->
        if (msg.id == messageId && !msg.isLocal && !msg.isSystem && msg.text != newText) {
          changed = true
          msg.copy(text = newText, isEdited = true)
        } else msg
      }
      if (!changed) return@update state
      val isLatest = updatedList.lastOrNull()?.id == messageId
      state.copy(
        messagesByConversation = state.messagesByConversation + (targetConvId to updatedList),
        conversations = state.conversations.map { conv ->
          if (conv.id == targetConvId && isLatest) conv.copy(lastMessagePreview = newText) else conv
        },
      )
    }
    if (changed) {
      persistWorkspaceAsync()
    }
  }

  private fun applyRemoteMessageDelete(
    conversationId: String,
    messageId: String,
    senderId: String,
  ) {
    val targetConvId = resolveExistingConversationId(
      suggestedConvId = conversationId,
      senderKey = senderId,
      messageId = messageId,
    ) ?: return
    var removedAttachmentPath: String? = null
    var changed = false
    _uiState.update { state ->
      val list = state.messagesByConversation[targetConvId].orEmpty()
      val target = list.firstOrNull { it.id == messageId } ?: return@update state
      changed = true
      removedAttachmentPath = target.attachment?.localPathOrUri?.takeIf { it.isNotBlank() }
      val remaining = list.filterNot { it.id == messageId }
      val conv = state.conversations.firstOrNull { it.id == targetConvId }
      val nextPreview = computeLatestPreview(remaining)
      val nextTimestamp = remaining.lastOrNull()?.timestampMillis ?: conv?.lastTimestampMillis ?: System.currentTimeMillis()
      state.copy(
        messagesByConversation = state.messagesByConversation + (targetConvId to remaining),
        conversations = state.conversations.map { c ->
          if (c.id == targetConvId) {
            c.copy(
              pinnedMessageId = if (c.pinnedMessageId == messageId) null else c.pinnedMessageId,
              lastMessagePreview = nextPreview,
              lastTimestampMillis = nextTimestamp,
            )
          } else c
        },
        replyingToMessage = if (state.replyingToMessage?.id == messageId) null else state.replyingToMessage,
      )
    }
    if (changed) {
      removedAttachmentPath?.let { path -> deleteAttachmentFilesAsync(listOf(path)) }
      persistWorkspaceAsync()
    }
  }

  private fun applyRemoteDisappearingTimer(
    conversationId: String,
    durationMillis: Long,
    senderId: String,
  ) {
    val targetConvId = resolveExistingConversationId(
      suggestedConvId = conversationId,
      senderKey = senderId,
    ) ?: return
    val sanitized = durationMillis.coerceAtLeast(0L)
    var changed = false
    _uiState.update { state ->
      val updatedConvs = state.conversations.map { c ->
        if (c.id == targetConvId && c.disappearingDurationMillis != sanitized) {
          changed = true
          c.copy(disappearingDurationMillis = sanitized)
        } else c
      }
      if (!changed) return@update state
      state.copy(conversations = updatedConvs)
    }
    if (changed) {
      val label = formatDisappearingDurationLabel(sanitized)
      val sysText = if (sanitized == 0L) {
        if (isEnglish()) "Disappearing messages turned off" else "تم إيقاف الرسائل المتلاشية"
      } else {
        if (isEnglish()) "Disappearing messages enabled ($label)" else "تم تفعيل الرسائل المتلاشية ($label)"
      }
      appendSystemEvent(targetConvId, sysText)
    }
  }

  private fun computeExpiryForConversation(conversationId: String, nowMillis: Long): Long? {
    val duration = _uiState.value.conversations
      .firstOrNull { it.id == conversationId }
      ?.disappearingDurationMillis ?: 0L
    return if (duration > 0L) nowMillis + duration else null
  }

  private fun formatDisappearingDurationLabel(durationMillis: Long): String = when {
    durationMillis <= 0L -> if (isEnglish()) "Off" else "متوقف"
    durationMillis <= 60_000L -> if (isEnglish()) "1 min" else "دقيقة واحدة"
    durationMillis <= 3_600_000L -> if (isEnglish()) "1 hour" else "ساعة واحدة"
    durationMillis <= 86_400_000L -> if (isEnglish()) "24 hours" else "24 ساعة"
    else -> if (isEnglish()) "7 days" else "7 أيام"
  }

  fun markViewOnceOpened(conversationId: String, messageId: String, attachmentId: String) {
    applyViewOnceOpened(
      conversationId = conversationId,
      messageId = messageId,
      fileId = attachmentId,
      senderId = _uiState.value.myPeerId,
      sendAckToPeers = true,
    )
  }

  private fun applyViewOnceOpened(
    conversationId: String,
    messageId: String,
    fileId: String,
    senderId: String,
    sendAckToPeers: Boolean,
  ) {
    val targetConvId = resolveExistingConversationId(
      suggestedConvId = conversationId,
      senderKey = senderId,
      messageId = messageId,
    ) ?: _uiState.value.messagesByConversation.entries.firstOrNull { (_, msgs) ->
      msgs.any { it.id == messageId || (fileId.isNotBlank() && it.attachment?.id == fileId) }
    }?.key ?: return

    var fileToDelete: String? = null
    var resolvedMessageId = messageId
    var resolvedFileId = fileId
    var changed = false

    _uiState.update { state ->
      val list = state.messagesByConversation[targetConvId].orEmpty()
      val updatedList = list.map { m ->
        val att = m.attachment
        val matches = m.id == messageId || (fileId.isNotBlank() && att?.id == fileId)
        if (matches && att != null) {
          resolvedMessageId = m.id
          resolvedFileId = att.id
          if (att.localPathOrUri.isNotBlank()) {
            fileToDelete = att.localPathOrUri
          }
          if (!att.isOpened || att.localPathOrUri.isNotBlank()) {
            changed = true
            m.copy(
              text = if (isEnglish()) "Opened" else "تم فتح الصورة",
              attachment = att.copy(
                isViewOnce = true,
                isOpened = true,
                isDownloaded = false,
                isDownloading = false,
                localPathOrUri = "",
              ),
            )
          } else m
        } else m
      }
      if (!changed) return@update state
      val nextPreview = computeLatestPreview(updatedList)
      state.copy(
        messagesByConversation = state.messagesByConversation + (targetConvId to updatedList),
        conversations = state.conversations.map { c ->
          if (c.id == targetConvId) c.copy(lastMessagePreview = nextPreview) else c
        },
      )
    }

    fileToDelete?.let { path ->
      deleteAttachmentFilesAsync(listOf(path))
    }
    if (changed) {
      persistWorkspaceAsync()
    }

    if (sendAckToPeers) {
      val state = _uiState.value
      val conv = state.conversations.firstOrNull { it.id == targetConvId } ?: return
      val myPeerId = state.myPeerId
      if (conv.type == ConversationType.DIRECT) {
        conv.peerId.takeIf { it.isNotBlank() }?.let { peerKey ->
          webRtcEngine.sendViewOnceOpened(
            conversationId = targetConvId,
            messageId = resolvedMessageId,
            fileId = resolvedFileId,
            senderId = myPeerId,
            targetPeerKey = peerKey,
          )
        }
      } else {
        conv.members
          .map { it.peerId }
          .filter { it.isNotBlank() && !it.equals(myPeerId, ignoreCase = true) }
          .forEach { memberId ->
            webRtcEngine.sendViewOnceOpened(
              conversationId = targetConvId,
              messageId = resolvedMessageId,
              fileId = resolvedFileId,
              senderId = myPeerId,
              targetPeerKey = memberId,
            )
          }
      }
    }
  }

  private fun computeLatestPreview(messages: List<ChatMessage>): String {
    val latest = messages.lastOrNull() ?: return ""
    val att = latest.attachment
    return when {
      att != null && att.isViewOnce && att.isOpened -> if (isEnglish()) "Opened" else "تم فتح الصورة"
      att != null && att.isViewOnce -> if (isEnglish()) "View-once photo" else "صورة للعرض لمرة واحدة"
      att != null && att.isVoiceNote -> if (isEnglish()) "Voice message (${att.durationSeconds}s)" else "رسالة صوتية (${att.durationSeconds} ث)"
      att != null -> formatAttachmentKindLabel(
        fileName = att.fileName,
        mimeType = att.mimeType,
        isVoiceNote = false,
        isViewOnce = false,
        isArabic = !isEnglish(),
      )
      else -> latest.text
    }
  }

  private fun stripExpiredMessages(
    conversations: List<ConversationThread>,
    messagesByConversation: Map<String, List<ChatMessage>>,
    nowMillis: Long,
  ): Triple<List<ConversationThread>, Map<String, List<ChatMessage>>, List<String>> {
    val removedFiles = mutableListOf<String>()
    val updatedMessages = messagesByConversation.toMutableMap()
    val updatedPinnedByConv = mutableMapOf<String, Boolean>()
    val affectedConvs = mutableSetOf<String>()

    messagesByConversation.forEach { (convId, list) ->
      val expired = list.filter { it.expiryTimeMillis != null && it.expiryTimeMillis <= nowMillis }
      if (expired.isNotEmpty()) {
        affectedConvs.add(convId)
        expired.forEach { msg ->
          msg.attachment?.localPathOrUri?.takeIf { it.isNotBlank() }?.let(removedFiles::add)
        }
        val remaining = list.filterNot { it.expiryTimeMillis != null && it.expiryTimeMillis <= nowMillis }
        updatedMessages[convId] = remaining
        val conv = conversations.firstOrNull { it.id == convId }
        if (conv?.pinnedMessageId != null && expired.any { it.id == conv.pinnedMessageId }) {
          updatedPinnedByConv[convId] = true
        }
      }
    }

    if (affectedConvs.isEmpty()) {
      return Triple(conversations, messagesByConversation, emptyList())
    }

    val updatedConvs = conversations.map { conv ->
      if (conv.id in affectedConvs) {
        val remaining = updatedMessages[conv.id].orEmpty()
        conv.copy(
          pinnedMessageId = if (updatedPinnedByConv[conv.id] == true) null else conv.pinnedMessageId,
          lastMessagePreview = computeLatestPreview(remaining),
          lastTimestampMillis = remaining.lastOrNull()?.timestampMillis ?: conv.lastTimestampMillis,
        )
      } else conv
    }
    return Triple(updatedConvs, updatedMessages, removedFiles)
  }

  private fun startDisappearingMessagesCleanupJob() {
    disappearingCleanupJob?.cancel()
    if (!isAppInForeground && !hasActiveBackgroundWork()) {
      disappearingCleanupJob = null
      return
    }
    disappearingCleanupJob = engineScope.launch(Dispatchers.IO) {
      while (isActive && (isAppInForeground || hasActiveBackgroundWork())) {
        purgeExpiredMessagesInternal(System.currentTimeMillis())
        delay(30_000L)
      }
      disappearingCleanupJob = null
    }
  }

  fun purgeExpiredMessagesNow(nowMillis: Long = System.currentTimeMillis()) {
    engineScope.launch(Dispatchers.IO) {
      purgeExpiredMessagesInternal(nowMillis)
    }
  }

  private suspend fun purgeExpiredMessagesInternal(nowMillis: Long) {
    val removedFiles = mutableListOf<String>()
    val expiredMessageIds = mutableListOf<String>()
    var changed = false
    _uiState.update { state ->
      changed = false
      removedFiles.clear()
      expiredMessageIds.clear()
      state.messagesByConversation.values.forEach { list ->
        list.forEach { msg ->
          val exp = msg.expiryTimeMillis
          if (exp != null && exp <= nowMillis) {
            expiredMessageIds.add(msg.id)
          }
        }
      }
      val (nextConvs, nextMsgs, files) = stripExpiredMessages(
        conversations = state.conversations,
        messagesByConversation = state.messagesByConversation,
        nowMillis = nowMillis,
      )
      if (files.isEmpty() && nextMsgs == state.messagesByConversation && nextConvs == state.conversations) {
        return@update state
      }
      changed = true
      removedFiles.addAll(files)
      val activeReply = state.replyingToMessage
      val clearReply = activeReply != null &&
        activeReply.expiryTimeMillis != null &&
        activeReply.expiryTimeMillis <= nowMillis
      state.copy(
        conversations = sortConversations(nextConvs),
        messagesByConversation = nextMsgs,
        replyingToMessage = if (clearReply) null else activeReply,
      )
    }
    if (changed) {
      removedFiles.forEach { raw ->
        if (!raw.startsWith("content://") && !raw.startsWith("file://")) {
          runCatching { File(raw).delete() }
        }
      }
      expiredMessageIds.forEach { msgId ->
        pendingOutgoingQueue.remove(msgId)
        pendingMessageRepo.deleteByMessageId(msgId)
      }
      persistWorkspaceImmediate()
    }
  }

  private fun deleteAttachmentFilesAsync(paths: List<String>) {
    if (paths.isEmpty()) return
    engineScope.launch(Dispatchers.IO) {
      paths.forEach { raw ->
        if (!raw.startsWith("content://") && !raw.startsWith("file://")) {
          runCatching { File(raw).delete() }
        }
      }
    }
  }

  fun setReplyingTo(message: ChatMessage?) {
    _uiState.update { it.copy(replyingToMessage = message) }
  }

  fun sendChatMessage() {
    val state = _uiState.value
    val text = state.draftMessage.trim()
    val convId = state.activeConversationId
      ?: state.callState.activeCallConversationId.takeIf { state.callState.isInCall && it.isNotBlank() }
      ?: return
    if (text.isEmpty()) return

    val id = UUID.randomUUID().toString()
    val now = System.currentTimeMillis()
    val senderName = state.displayName
    val senderId = state.myPeerId
    val subId = state.currentSubscriberCode
    val reply = state.replyingToMessage
    val conv = state.conversations.firstOrNull { it.id == convId }
    val groupTitle = if (conv?.type == ConversationType.SWARM_GROUP) conv.title else ""
    val replyPreview = reply?.text?.take(60)

    val targetPeerKey = if (conv?.type == ConversationType.DIRECT) {
      conv.peerId.takeIf { it.isNotBlank() }
    } else null

    val sentOverDc = webRtcEngine.sendChatMessage(
      id = id,
      conversationId = convId,
      senderId = senderId,
      senderName = senderName,
      subscriberId = subId,
      text = text,
      timestampMillis = now,
      replyToId = reply?.id,
      replyToSender = reply?.senderName,
      replyToPreview = replyPreview,
      targetPeerKey = targetPeerKey,
    )

    val sentOverLan = dispatchTextOverSignaling(
      id = id,
      conversationId = convId,
      groupTitle = groupTitle,
      senderId = senderId,
      senderName = senderName,
      subscriberId = subId,
      text = text,
      timestampMillis = now,
      replyToId = reply?.id,
      replyToSender = reply?.senderName,
      replyToPreview = replyPreview,
    )
    val sentImmediately = sentOverDc || sentOverLan

    val msg = ChatMessage(
      id = id,
      conversationId = convId,
      senderId = senderId,
      senderName = senderName,
      subscriberId = subId,
      text = text,
      timestampMillis = now,
      isLocal = true,
      deliveryState = if (sentImmediately) MessageDeliveryState.SENT else MessageDeliveryState.PENDING,
      replyToId = reply?.id,
      replyToSender = reply?.senderName,
      replyToPreview = replyPreview,
      expiryTimeMillis = computeExpiryForConversation(convId, now),
    )
    localTypingIdleJob?.cancel()
    localTypingIdleJob = null
    if (lastTypingSentAtMillis > 0L && lastTypingSentConvId.isNotBlank()) {
      sendTypingSignalForConversation(lastTypingSentConvId, isTyping = false)
      lastTypingSentAtMillis = 0L
      lastTypingSentConvId = ""
    }
    _uiState.update { it.copy(draftMessage = "", replyingToMessage = null, unreadAnchorMessageId = null) }
    appendMessageToConversation(convId, msg, previewOverride = text)

    if (!sentImmediately) {
      if (isFlushingTextOutgoing.get()) {
        pendingTextFlushRequested.set(true)
      }
      val pendingEntity = PendingMessageEntity(
        messageId = id,
        conversationId = convId,
        senderId = senderId,
        senderName = senderName,
        subscriberId = subId,
        text = text,
        timestampMillis = now,
        replyToId = reply?.id,
        replyToSender = reply?.senderName,
        replyToPreview = replyPreview,
        isAttachment = false,
        status = PendingMessageEntity.STATUS_PENDING,
      )
      pendingOutgoingQueue[id] = pendingEntity
      engineScope.launch {
        pendingMessageRepo.enqueuePending(pendingEntity)
      }
    }
    if (!sentOverDc) {
      ensureAutoPairingForConversation(convId)
    }
  }

  private fun dispatchTextOverSignaling(
    id: String,
    conversationId: String,
    groupTitle: String,
    senderId: String,
    senderName: String,
    subscriberId: String,
    text: String,
    timestampMillis: Long,
    replyToId: String?,
    replyToSender: String?,
    replyToPreview: String?,
  ): Boolean {
    val state = _uiState.value
    val conv = state.conversations.firstOrNull { it.id == conversationId }
    val targetPeers = buildList {
      if (conv?.type == ConversationType.DIRECT && conv.peerId.isNotBlank()) {
        add(conv.peerId)
      } else if (conv?.type == ConversationType.SWARM_GROUP) {
        conv.members.forEach { member ->
          if (member.peerId.isNotBlank() && !member.peerId.equals(senderId, ignoreCase = true)) {
            add(member.peerId)
          }
        }
      }
      if (isEmpty() && state.signaling.activeRemotePeerId.isNotBlank()) {
        add(state.signaling.activeRemotePeerId)
      }
    }.distinct()

    var deliveredViaAny = false
    if (wsTransport.isConnected) {
      if (conv?.type == ConversationType.SWARM_GROUP && targetPeers.size > 1) {
        targetPeers.forEach { peerId ->
          if (wsTransport.sendChatMessage(
              id = id,
              conversationId = conversationId,
              groupTitle = groupTitle,
              senderId = senderId,
              senderName = senderName,
              subscriberId = subscriberId,
              text = text,
              timestampMillis = timestampMillis,
              replyToId = replyToId,
              replyToSender = replyToSender,
              replyToPreview = replyToPreview,
              targetPeerId = peerId,
            )
          ) {
            deliveredViaAny = true
          }
        }
      } else if (wsTransport.sendChatMessage(
          id = id,
          conversationId = conversationId,
          groupTitle = groupTitle,
          senderId = senderId,
          senderName = senderName,
          subscriberId = subscriberId,
          text = text,
          timestampMillis = timestampMillis,
          replyToId = replyToId,
          replyToSender = replyToSender,
          replyToPreview = replyToPreview,
          targetPeerId = targetPeers.firstOrNull().orEmpty(),
        )
      ) {
        deliveredViaAny = true
      }
    }
    if (localWsServer.hasConnectedClients()) {
      if (conv?.type == ConversationType.SWARM_GROUP && targetPeers.size > 1) {
        targetPeers.forEach { peerId ->
          if (localWsServer.sendChatMessage(
              id = id,
              conversationId = conversationId,
              groupTitle = groupTitle,
              senderId = senderId,
              senderName = senderName,
              subscriberId = subscriberId,
              text = text,
              timestampMillis = timestampMillis,
              replyToId = replyToId,
              replyToSender = replyToSender,
              replyToPreview = replyToPreview,
              targetPeerId = peerId,
            )
          ) {
            deliveredViaAny = true
          }
        }
      } else if (localWsServer.sendChatMessage(
          id = id,
          conversationId = conversationId,
          groupTitle = groupTitle,
          senderId = senderId,
          senderName = senderName,
          subscriberId = subscriberId,
          text = text,
          timestampMillis = timestampMillis,
          replyToId = replyToId,
          replyToSender = replyToSender,
          replyToPreview = replyToPreview,
          targetPeerId = targetPeers.firstOrNull().orEmpty(),
        )
      ) {
        deliveredViaAny = true
      }
    }
    if (meshSignaling.hasAnyConnectedRelay() && targetPeers.isNotEmpty()) {
      targetPeers.forEach { peerId ->
        val pubKey = meshTargetPublicKeys[peerId]
          ?: state.contacts.firstOrNull { it.peerId.equals(peerId, ignoreCase = true) }?.publicKeyBase64
          ?: ""
        if (meshSignaling.sendChatMessage(
            targetPeerId = peerId,
            targetPublicKey = pubKey,
            id = id,
            conversationId = conversationId,
            groupTitle = groupTitle,
            subscriberId = subscriberId,
            text = text,
            timestampMillis = timestampMillis,
            replyToId = replyToId,
            replyToSender = replyToSender,
            replyToPreview = replyToPreview,
          )
        ) {
          deliveredViaAny = true
        }
      }
    }
    return deliveredViaAny
  }

  private fun applyMessageAck(
    conversationId: String,
    messageId: String,
    isRead: Boolean,
  ) {
    val targetState = if (isRead) MessageDeliveryState.READ else MessageDeliveryState.DELIVERED
    var changed = false
    _uiState.update { state ->
      changed = false
      val convId = conversationId.takeIf { it.isNotBlank() && state.messagesByConversation.containsKey(it) }
        ?: state.messagesByConversation.entries.firstOrNull { (_, msgs) ->
          msgs.any { it.id == messageId }
        }?.key
        ?: return@update state
      val list = state.messagesByConversation[convId].orEmpty()
      if (list.isEmpty()) return@update state
      val updated = list.map { m ->
        if (m.id == messageId &&
          m.deliveryState != MessageDeliveryState.FAILED &&
          targetState.rank > m.deliveryState.rank
        ) {
          changed = true
          m.copy(deliveryState = targetState)
        } else m
      }
      if (!changed) state else state.copy(messagesByConversation = state.messagesByConversation + (convId to updated))
    }
    if (changed) persistWorkspaceAsync()
  }

  private fun sendMessageAckSignals(
    conversationId: String,
    messageId: String,
    targetPeerId: String,
    isRead: Boolean,
  ) {
    val state = _uiState.value
    val specificSlotKey = targetPeerId.takeIf { it.isNotBlank() && webRtcEngine.isPeerDataChannelOpen(it) }
    webRtcEngine.sendMessageAck(
      conversationId = conversationId,
      messageId = messageId,
      isRead = isRead,
      targetPeerKey = specificSlotKey,
    )
    val pubKey = meshTargetPublicKeys[targetPeerId]
      ?: state.contacts.firstOrNull { it.peerId.equals(targetPeerId, ignoreCase = true) }?.publicKeyBase64
      ?: ""
    engineScope.launch(Dispatchers.IO) {
      if (wsTransport.isConnected || state.signaling.isWsConnected || !wsTransport.currentEndpoint().isNullOrBlank()) {
        wsTransport.sendMessageAck(
          conversationId = conversationId,
          messageId = messageId,
          isRead = isRead,
          fromPeerId = state.myPeerId,
          targetPeerId = targetPeerId,
        )
      }
      if (localWsServer.hasConnectedClients()) {
        localWsServer.sendMessageAck(
          conversationId = conversationId,
          messageId = messageId,
          isRead = isRead,
          fromPeerId = state.myPeerId,
          targetPeerId = targetPeerId,
        )
      }
      if (targetPeerId.isNotBlank() && meshSignaling.hasAnyConnectedRelay()) {
        meshSignaling.sendMessageAck(
          targetPeerId = targetPeerId,
          targetPublicKey = pubKey,
          conversationId = conversationId,
          messageId = messageId,
          isRead = isRead,
        )
      }
    }
  }

  fun toggleReaction(messageId: String, emoji: String) {
    val state = _uiState.value
    val convId = state.activeConversationId
      ?: state.callState.activeCallConversationId.takeIf { state.callState.isInCall && it.isNotBlank() }
      ?: state.messagesByConversation.entries.firstOrNull { (_, msgs) -> msgs.any { it.id == messageId } }?.key
      ?: return
    val myId = state.myPeerId.ifBlank { "local" }
    val conv = state.conversations.firstOrNull { it.id == convId }
    val targetPeerKey = if (conv?.type == ConversationType.DIRECT) {
      conv.peerId.takeIf { it.isNotBlank() }
    } else null

    val isAdded = applyReactionLocally(convId, messageId, emoji, myId) ?: return
    val actionStr = if (isAdded) "add" else "remove"
    val eventId = UUID.randomUUID().toString()

    webRtcEngine.sendReaction(
      conversationId = convId,
      messageId = messageId,
      emoji = emoji,
      reactorId = myId,
      action = actionStr,
      eventId = eventId,
      targetPeerKey = targetPeerKey,
    )

    val targetPeers = buildList {
      if (conv?.type == ConversationType.DIRECT && conv.peerId.isNotBlank()) {
        add(conv.peerId)
      } else if (conv?.type == ConversationType.SWARM_GROUP) {
        conv.members.forEach { member ->
          if (member.peerId.isNotBlank() && !member.peerId.equals(myId, ignoreCase = true)) {
            add(member.peerId)
          }
        }
      }
      if (isEmpty() && state.signaling.activeRemotePeerId.isNotBlank()) {
        add(state.signaling.activeRemotePeerId)
      }
    }.distinct()

    val pubKeysSnapshot = targetPeers.associateWith { peerId ->
      meshTargetPublicKeys[peerId]
        ?: state.contacts.firstOrNull { it.peerId.equals(peerId, ignoreCase = true) }?.publicKeyBase64
        ?: ""
    }

    engineScope.launch(Dispatchers.IO) {
      if (wsTransport.isConnected) {
        if (conv?.type == ConversationType.SWARM_GROUP && targetPeers.size > 1) {
          targetPeers.forEach { peerId ->
            wsTransport.sendReaction(convId, messageId, emoji, myId, action = actionStr, eventId = eventId, targetPeerId = peerId)
          }
        } else {
          wsTransport.sendReaction(convId, messageId, emoji, myId, action = actionStr, eventId = eventId, targetPeerId = targetPeers.firstOrNull().orEmpty())
        }
      }
      if (localWsServer.hasConnectedClients()) {
        if (conv?.type == ConversationType.SWARM_GROUP && targetPeers.size > 1) {
          targetPeers.forEach { peerId ->
            localWsServer.sendReaction(convId, messageId, emoji, myId, action = actionStr, eventId = eventId, targetPeerId = peerId)
          }
        } else {
          localWsServer.sendReaction(convId, messageId, emoji, myId, action = actionStr, eventId = eventId, targetPeerId = targetPeers.firstOrNull().orEmpty())
        }
      }
      if (meshSignaling.hasAnyConnectedRelay() && targetPeers.isNotEmpty()) {
        targetPeers.forEach { peerId ->
          meshSignaling.sendReaction(
            targetPeerId = peerId,
            targetPublicKey = pubKeysSnapshot[peerId].orEmpty(),
            conversationId = convId,
            messageId = messageId,
            emoji = emoji,
            reactorId = myId,
            action = actionStr,
            eventId = eventId,
          )
        }
      }
    }
  }

  private fun applyIncomingReaction(
    conversationId: String,
    messageId: String,
    emoji: String,
    reactorId: String,
    action: String,
    eventId: String,
  ) {
    if (messageId.isBlank() || emoji.isBlank()) return
    val normalizedReactorId = reactorId.ifBlank { "remote" }
    val now = System.currentTimeMillis()
    if (processedReactionEvents.size > 512) {
      processedReactionEvents.entries.removeIf { now - it.value > 60_000L }
      if (processedReactionEvents.size > 512) processedReactionEvents.clear()
    }
    if (eventId.isNotBlank()) {
      val prev = processedReactionEvents.putIfAbsent("ev:$eventId", now)
      if (prev != null) return
    } else {
      val burstKey = "legacy:$messageId|$emoji|$normalizedReactorId"
      val prevTs = processedReactionEvents.put(burstKey, now)
      if (prevTs != null && (now - prevTs) < 4_000L) {
        return
      }
    }
    val explicitAdd = when (action.lowercase()) {
      "add" -> true
      "remove" -> false
      else -> null
    }
    applyReactionLocally(
      conversationId = conversationId,
      messageId = messageId,
      emoji = emoji,
      reactorId = normalizedReactorId,
      explicitAdd = explicitAdd,
    )
  }

  private fun applyReactionLocally(
    conversationId: String,
    messageId: String,
    emoji: String,
    reactorId: String,
    explicitAdd: Boolean? = null,
  ): Boolean? {
    if (messageId.isBlank() || emoji.isBlank()) return null
    val normalizedReactorId = reactorId.ifBlank { "remote" }
    var changed = false
    var resultAdded: Boolean? = null
    _uiState.update { state ->
      changed = false
      resultAdded = null
      val targetConvId = conversationId
        .takeIf { id -> id.isNotBlank() && state.messagesByConversation[id]?.any { it.id == messageId } == true }
        ?: state.messagesByConversation.entries.firstOrNull { (_, msgs) ->
          msgs.any { it.id == messageId }
        }?.key
        ?: return@update state
      val list = state.messagesByConversation[targetConvId].orEmpty()
      val updated = list.map { msg ->
        if (msg.id == messageId) {
          val map = msg.reactions.toMutableMap()
          val current = map[emoji].orEmpty().toMutableList()
          val alreadyExists = normalizedReactorId in current
          val shouldAdd = explicitAdd ?: !alreadyExists
          resultAdded = shouldAdd
          if (shouldAdd && !alreadyExists) {
            current.add(normalizedReactorId)
            changed = true
          } else if (!shouldAdd && alreadyExists) {
            current.remove(normalizedReactorId)
            changed = true
          }
          if (current.isEmpty()) map.remove(emoji) else map[emoji] = current.toList()
          if (changed) msg.copy(reactions = map.toMap()) else msg
        } else msg
      }
      if (!changed) state else state.copy(messagesByConversation = state.messagesByConversation + (targetConvId to updated))
    }
    if (changed) {
      persistWorkspaceAsync()
    }
    return resultAdded
  }

  private suspend fun enqueuePendingOutgoingItem(entity: PendingMessageEntity) {
    pendingOutgoingQueue[entity.messageId] = entity
    pendingMessageRepo.enqueuePending(entity)
  }

  private suspend fun updateOutgoingMessageDeliveryState(
    messageId: String,
    conversationId: String,
    newState: MessageDeliveryState,
    failureReason: String? = null,
    clearFailureReason: Boolean = false,
    updatedAttachment: AttachmentInfo? = null,
  ) {
    var updated = false
    _uiState.update { current ->
      val list = current.messagesByConversation[conversationId].orEmpty()
      if (list.isEmpty()) return@update current
      val nextList = list.map { msg ->
        if (msg.id == messageId) {
          val nextFailure = when {
            failureReason != null -> failureReason
            clearFailureReason -> null
            newState != MessageDeliveryState.FAILED -> null
            else -> msg.failureReason
          }
          val nextAttachment = updatedAttachment ?: msg.attachment
          if (msg.deliveryState != newState || msg.failureReason != nextFailure || msg.attachment != nextAttachment) {
            updated = true
            msg.copy(
              deliveryState = newState,
              failureReason = nextFailure,
              attachment = nextAttachment,
            )
          } else msg
        } else msg
      }
      if (!updated) current else current.copy(
        messagesByConversation = current.messagesByConversation + (conversationId to nextList)
      )
    }
    if (updated) {
      persistWorkspaceAsync()
    }
  }

  private suspend fun dispatchSingleFileWithOutcome(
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
    targetPeerKey: String?,
    isViewOnce: Boolean,
  ): FileTransferOutcome {
    if (!webRtcEngine.isDataChannelOpenForTarget(targetPeerKey)) {
      return FileTransferOutcome.CHANNEL_NOT_OPEN
    }
    return fileTransferSemaphore.withPermit {
      if (!webRtcEngine.isDataChannelOpenForTarget(targetPeerKey)) {
        return@withPermit FileTransferOutcome.CHANNEL_NOT_OPEN
      }
      val outcome = withTimeoutOrNull(FILE_SEND_TIMEOUT_MS) {
        if (!isVoiceNote) {
          val metaSent = webRtcEngine.sendFileMetadataOffer(
            messageId = messageId,
            conversationId = conversationId,
            senderId = senderId,
            senderName = senderName,
            fileId = fileId,
            fileName = fileName,
            mimeType = mimeType,
            sizeBytes = sizeBytes,
            isVoiceNote = false,
            durationSeconds = durationSeconds,
            timestampMillis = timestampMillis,
            targetPeerKey = targetPeerKey,
            isViewOnce = isViewOnce,
          )
          if (!metaSent) {
            return@withTimeoutOrNull if (!webRtcEngine.isDataChannelOpenForTarget(targetPeerKey)) {
              FileTransferOutcome.CHANNEL_NOT_OPEN
            } else {
              FileTransferOutcome.FAILED_INTERNAL_OR_SIZE
            }
          }
        }
        webRtcEngine.sendFileOverDataChannelWithOutcome(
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
          timeoutMs = FILE_SEND_TIMEOUT_MS,
        )
      }
      outcome ?: if (!webRtcEngine.isDataChannelOpenForTarget(targetPeerKey)) {
        FileTransferOutcome.CHANNEL_NOT_OPEN
      } else {
        FileTransferOutcome.FAILED_INTERNAL_OR_SIZE
      }
    }
  }

  private fun launchAttachmentTransfer(
    entity: PendingMessageEntity,
    targetPeerKey: String?,
  ) {
    val msgId = entity.messageId
    val convId = entity.conversationId
    val transferJob = engineScope.launch(Dispatchers.IO) {
      try {
        val outcome = dispatchSingleFileWithOutcome(
          messageId = msgId,
          conversationId = convId,
          senderId = entity.senderId,
          senderName = entity.senderName,
          fileId = entity.fileId,
          fileName = entity.fileName,
          mimeType = entity.mimeType,
          sizeBytes = entity.sizeBytes,
          localPathOrUri = entity.localPathOrUri,
          isVoiceNote = entity.isVoiceNote,
          durationSeconds = entity.durationSeconds,
          timestampMillis = entity.timestampMillis,
          targetPeerKey = targetPeerKey,
          isViewOnce = entity.isViewOnce,
        )
        when (outcome) {
          FileTransferOutcome.SENT -> {
            pendingOutgoingQueue.remove(msgId)
            pendingMessageRepo.updateStatus(msgId, PendingMessageEntity.STATUS_SENT)
            updateOutgoingMessageDeliveryState(
              messageId = msgId,
              conversationId = convId,
              newState = MessageDeliveryState.SENT,
              clearFailureReason = true,
            )
          }
          FileTransferOutcome.CHANNEL_NOT_OPEN -> {
            val queued = entity.copy(
              status = PendingMessageEntity.STATUS_PENDING,
              failureReason = null,
            )
            enqueuePendingOutgoingItem(queued)
            updateOutgoingMessageDeliveryState(
              messageId = msgId,
              conversationId = convId,
              newState = MessageDeliveryState.PENDING,
              clearFailureReason = true,
            )
            withContext(Dispatchers.Main.immediate) {
              ensureAutoPairingForConversation(convId)
            }
          }
          FileTransferOutcome.FAILED_INTERNAL_OR_SIZE -> {
            val errHint = stringsFor(_uiState.value.appLanguage).extra.fileSendFailedRetryHint
            pendingOutgoingQueue.remove(msgId)
            pendingMessageRepo.updateStatusAndFailure(
              messageId = msgId,
              status = PendingMessageEntity.STATUS_FAILED,
              retryCount = entity.retryCount + 1,
              failureReason = errHint,
            )
            updateOutgoingMessageDeliveryState(
              messageId = msgId,
              conversationId = convId,
              newState = MessageDeliveryState.FAILED,
              failureReason = errHint,
            )
            setStatusBanner(errHint)
          }
        }
      } finally {
        activeFileTransferJobs.remove(msgId)
        evaluateBackgroundPowerState()
      }
    }
    activeFileTransferJobs[msgId] = transferJob
    evaluateBackgroundPowerState()
  }

  fun sendFileAttachment(uri: Uri, isViewOnce: Boolean = false) {
    val state = _uiState.value
    val convId = state.activeConversationId
      ?: state.callState.activeCallConversationId.takeIf { state.callState.isInCall && it.isNotBlank() }
      ?: return
    val targetPeerKey = directTargetPeerKey(convId)

    engineScope.launch(Dispatchers.IO) {
      val info = workspaceRepo.copyUriToLocalAttachmentInfo(uri, isViewOnce = isViewOnce)
      if (info == null) {
        val (rawName, rawMime, rawSize) = workspaceRepo.inspectUriMetadata(uri)
        val errHint = stringsFor(_uiState.value.appLanguage).extra.fileSendFailedRetryHint
        val msgId = UUID.randomUUID().toString()
        val attId = UUID.randomUUID().toString()
        val now = System.currentTimeMillis()
        val curState = _uiState.value
        val senderId = curState.myPeerId
        val senderName = curState.displayName
        val subscriberId = curState.currentSubscriberCode
        val placeholderAtt = AttachmentInfo(
          id = attId,
          fileName = rawName,
          mimeType = rawMime,
          sizeBytes = rawSize,
          localPathOrUri = uri.toString(),
          isVoiceNote = false,
          isDownloaded = false,
          senderPeerId = senderId,
          isViewOnce = false,
          isOpened = false,
        )
        val failedMsg = ChatMessage(
          id = msgId,
          conversationId = convId,
          senderId = senderId,
          senderName = senderName,
          text = rawName,
          timestampMillis = now,
          isLocal = true,
          deliveryState = MessageDeliveryState.FAILED,
          attachment = placeholderAtt,
          expiryTimeMillis = computeExpiryForConversation(convId, now),
          failureReason = errHint,
        )
        appendMessageToConversation(
          convId,
          failedMsg,
          previewOverride = formatAttachmentKindLabel(
            fileName = rawName,
            mimeType = rawMime,
            isVoiceNote = false,
            isViewOnce = false,
            isArabic = !isEnglish(),
          ),
        )
        pendingMessageRepo.enqueuePending(
          PendingMessageEntity(
            messageId = msgId,
            conversationId = convId,
            senderId = senderId,
            senderName = senderName,
            subscriberId = subscriberId,
            text = failedMsg.text,
            timestampMillis = now,
            isAttachment = true,
            fileId = attId,
            fileName = rawName,
            mimeType = rawMime,
            sizeBytes = rawSize,
            localPathOrUri = uri.toString(),
            isVoiceNote = false,
            durationSeconds = 0L,
            isViewOnce = false,
            status = PendingMessageEntity.STATUS_FAILED,
            retryCount = 1,
            failureReason = errHint,
          )
        )
        setStatusBanner(errHint)
        return@launch
      }

      val effectiveViewOnce = isViewOnce && info.mimeType.startsWith("image/")
      val channelOpenNow = webRtcEngine.isDataChannelOpenForTarget(targetPeerKey)
      val msgId = UUID.randomUUID().toString()
      val now = System.currentTimeMillis()
      val senderId = _uiState.value.myPeerId
      val senderName = _uiState.value.displayName
      val subscriberId = _uiState.value.currentSubscriberCode
      val msg = ChatMessage(
        id = msgId,
        conversationId = convId,
        senderId = senderId,
        senderName = senderName,
        text = if (effectiveViewOnce) {
          if (isEnglish()) "View once photo" else "صورة تُعرض لمرة واحدة"
        } else info.fileName,
        timestampMillis = now,
        isLocal = true,
        deliveryState = if (channelOpenNow) MessageDeliveryState.SENDING else MessageDeliveryState.PENDING,
        attachment = info.copy(
          isDownloaded = true,
          senderPeerId = senderId,
          isViewOnce = effectiveViewOnce,
          isOpened = false,
        ),
        expiryTimeMillis = computeExpiryForConversation(convId, now),
      )
      appendMessageToConversation(
        convId,
        msg,
        previewOverride = if (effectiveViewOnce) {
          if (isEnglish()) "View-once photo" else "صورة للعرض لمرة واحدة"
        } else {
          formatAttachmentKindLabel(
            fileName = info.fileName,
            mimeType = info.mimeType,
            isVoiceNote = false,
            isViewOnce = false,
            isArabic = !isEnglish(),
          )
        },
      )
      val pendingEntity = PendingMessageEntity(
        messageId = msgId,
        conversationId = convId,
        senderId = senderId,
        senderName = senderName,
        subscriberId = subscriberId,
        text = msg.text,
        timestampMillis = now,
        isAttachment = true,
        fileId = info.id,
        fileName = info.fileName,
        mimeType = info.mimeType,
        sizeBytes = info.sizeBytes,
        localPathOrUri = info.localPathOrUri,
        isVoiceNote = false,
        durationSeconds = 0L,
        isViewOnce = effectiveViewOnce,
        status = if (channelOpenNow) PendingMessageEntity.STATUS_SENDING else PendingMessageEntity.STATUS_PENDING,
        retryCount = 0,
        failureReason = null,
      )
      enqueuePendingOutgoingItem(pendingEntity)

      if (channelOpenNow) {
        launchAttachmentTransfer(pendingEntity, targetPeerKey)
      } else {
        withContext(Dispatchers.Main.immediate) {
          ensureAutoPairingForConversation(convId)
        }
      }
    }
  }

  fun downloadAttachment(conversationId: String, attachment: AttachmentInfo) {
    if (attachment.isOpened || attachment.isDownloaded || attachment.isDownloading) return
    _uiState.update { state ->
      val updatedMsgs = state.messagesByConversation[conversationId].orEmpty().map { m ->
        if (m.attachment?.id == attachment.id) {
          m.copy(attachment = m.attachment.copy(isDownloading = true))
        } else m
      }
      state.copy(messagesByConversation = state.messagesByConversation + (conversationId to updatedMsgs))
    }
    val requested = webRtcEngine.requestFileDownload(
      fileId = attachment.id,
      senderPeerId = attachment.senderPeerId,
    )
    if (!requested) {
      ensureAutoPairingForConversation(conversationId)
      _uiState.update { state ->
        val updatedMsgs = state.messagesByConversation[conversationId].orEmpty().map { m ->
          if (m.attachment?.id == attachment.id) {
            m.copy(attachment = m.attachment.copy(isDownloading = false))
          } else m
        }
        state.copy(messagesByConversation = state.messagesByConversation + (conversationId to updatedMsgs))
      }
      setStatusBanner(
        if (isEnglish()) "Peer is offline; reconnect to download ${attachment.fileName}"
        else "الطرف الآخر غير متصل حالياً لتنزيل ${attachment.fileName}"
      )
    }
  }

  fun startVoiceRecording() {
    refreshMediaPermissions()
    if (!_uiState.value.mediaAccess.hasAudioPermission) {
      _uiState.update { state ->
        state.copy(
          mediaAccess = state.mediaAccess.copy(
            mediaNoticeArabic = if (isEnglish()) {
              "Grant microphone permission to record voice notes."
            } else {
              "يرجى منح إذن الميكروفون لتسجيل الرسائل الصوتية. الدردشة النصية وإرسال الملفات متاحان."
            }
          )
        )
      }
      return
    }
    voicePlayer.stop()
    _uiState.update { it.copy(playingAttachmentId = null) }
    if (_uiState.value.callState.isInCall) {
      webRtcEngine.pauseCallAudioForVoiceNote(true)
    }
    voiceRecorder.start().onSuccess {
      _uiState.update { it.copy(voiceRecording = VoiceRecordingState(isRecording = true, elapsedSeconds = 0L)) }
      voiceRecTimerJob?.cancel()
      voiceRecTimerJob = engineScope.launch {
        while (isActive) {
          delay(1000L)
          _uiState.update { state ->
            state.copy(
              voiceRecording = state.voiceRecording.copy(
                elapsedSeconds = state.voiceRecording.elapsedSeconds + 1L
              )
            )
          }
        }
      }
    }.onFailure { err ->
      if (_uiState.value.callState.isInCall) {
        webRtcEngine.pauseCallAudioForVoiceNote(false)
      }
      setStatusBanner(
        if (isEnglish()) "Failed to start recording: ${err.localizedMessage ?: "Unsupported"}"
        else "تعذر بدء تسجيل الصوت: ${err.localizedMessage ?: "غير مدعوم"}"
      )
    }
  }

  fun cancelVoiceRecording() {
    voiceRecTimerJob?.cancel()
    voiceRecorder.stopAndDiscard()
    if (_uiState.value.callState.isInCall) {
      webRtcEngine.pauseCallAudioForVoiceNote(false)
    }
    _uiState.update { it.copy(voiceRecording = VoiceRecordingState()) }
  }

  fun stopAndSendVoiceNote() {
    voiceRecTimerJob?.cancel()
    val convId = _uiState.value.activeConversationId
    val recorded = voiceRecorder.stopAndGetFile()
    if (_uiState.value.callState.isInCall) {
      webRtcEngine.pauseCallAudioForVoiceNote(false)
    }
    _uiState.update { it.copy(voiceRecording = VoiceRecordingState()) }
    if (convId == null) return
    if (recorded == null) {
      setStatusBanner(if (isEnglish()) "Voice recording was empty or failed" else "تعذر حفظ الرسالة الصوتية أو كان الملف فارغاً")
      return
    }

    val (file, durationSec) = recorded
    val targetPeerKey = directTargetPeerKey(convId)

    engineScope.launch(Dispatchers.IO) {
      val bytes = runCatching {
        val data = file.readBytes()
        runCatching { file.delete() }
        data
      }.getOrDefault(ByteArray(0))
      if (bytes.isEmpty()) {
        setStatusBanner(if (isEnglish()) "Recorded audio file is empty" else "الملف الصوتي المسجل فارغ")
        return@launch
      }
      val fileId = UUID.randomUUID().toString()
      val savedInfo = workspaceRepo.saveReceivedAttachmentBytes(
        id = fileId,
        fileName = file.name,
        mimeType = "audio/mp4",
        bytes = bytes,
        isVoiceNote = true,
        durationSeconds = durationSec,
      )
      val voiceSizeBytes = bytes.size.toLong()
      val channelOpenNow = webRtcEngine.isDataChannelOpenForTarget(targetPeerKey)
      val msgId = UUID.randomUUID().toString()
      val now = System.currentTimeMillis()
      val senderId = _uiState.value.myPeerId
      val senderName = _uiState.value.displayName
      val subscriberId = _uiState.value.currentSubscriberCode
      val msg = ChatMessage(
        id = msgId,
        conversationId = convId,
        senderId = senderId,
        senderName = senderName,
        text = if (isEnglish()) "Voice message" else "رسالة صوتية",
        timestampMillis = now,
        isLocal = true,
        deliveryState = if (channelOpenNow) MessageDeliveryState.SENDING else MessageDeliveryState.PENDING,
        attachment = savedInfo,
        expiryTimeMillis = computeExpiryForConversation(convId, now),
      )
      appendMessageToConversation(
        convId,
        msg,
        previewOverride = if (isEnglish()) "Voice message (${durationSec}s)" else "رسالة صوتية (${durationSec} ث)",
      )
      val pendingEntity = PendingMessageEntity(
        messageId = msgId,
        conversationId = convId,
        senderId = senderId,
        senderName = senderName,
        subscriberId = subscriberId,
        text = msg.text,
        timestampMillis = now,
        isAttachment = true,
        fileId = savedInfo.id,
        fileName = savedInfo.fileName,
        mimeType = savedInfo.mimeType,
        sizeBytes = voiceSizeBytes,
        localPathOrUri = savedInfo.localPathOrUri,
        isVoiceNote = true,
        durationSeconds = durationSec,
        isViewOnce = false,
        status = if (channelOpenNow) PendingMessageEntity.STATUS_SENDING else PendingMessageEntity.STATUS_PENDING,
        retryCount = 0,
        failureReason = null,
      )
      enqueuePendingOutgoingItem(pendingEntity)

      if (channelOpenNow) {
        launchAttachmentTransfer(pendingEntity, targetPeerKey)
      } else {
        withContext(Dispatchers.Main.immediate) {
          ensureAutoPairingForConversation(convId)
        }
      }
    }
  }

  fun retryOutgoingMessage(messageId: String, conversationId: String) {
    val state = _uiState.value
    val msg = state.messagesByConversation[conversationId].orEmpty()
      .firstOrNull { it.id == messageId && it.isLocal }
      ?: return
    if (activeFileTransferJobs.containsKey(messageId)) return

    val att = msg.attachment
    if (att == null) {
      val pendingEntity = PendingMessageEntity(
        messageId = msg.id,
        conversationId = conversationId,
        senderId = msg.senderId.ifBlank { state.myPeerId },
        senderName = msg.senderName.ifBlank { state.displayName },
        subscriberId = msg.subscriberId.ifBlank { state.currentSubscriberCode },
        text = msg.text,
        timestampMillis = msg.timestampMillis,
        replyToId = msg.replyToId,
        replyToSender = msg.replyToSender,
        replyToPreview = msg.replyToPreview,
        isAttachment = false,
        status = PendingMessageEntity.STATUS_PENDING,
        retryCount = 0,
        failureReason = null,
      )
      engineScope.launch(Dispatchers.IO) {
        updateOutgoingMessageDeliveryState(
          messageId = msg.id,
          conversationId = conversationId,
          newState = MessageDeliveryState.PENDING,
          clearFailureReason = true,
        )
        enqueuePendingOutgoingItem(pendingEntity)
        flushPendingTextMessages()
        withContext(Dispatchers.Main.immediate) {
          ensureAutoPairingForConversation(conversationId)
        }
      }
      return
    }

    val targetPeerKey = directTargetPeerKey(conversationId)
    engineScope.launch(Dispatchers.IO) {
      val errHint = stringsFor(_uiState.value.appLanguage).extra.fileSendFailedRetryHint
      val resolvedAttachment = if (att.localPathOrUri.startsWith("content://")) {
        val copied = runCatching {
          workspaceRepo.copyUriToLocalAttachmentInfo(
            Uri.parse(att.localPathOrUri),
            isViewOnce = att.isViewOnce,
          )
        }.getOrNull()
        if (copied == null) {
          updateOutgoingMessageDeliveryState(
            messageId = msg.id,
            conversationId = conversationId,
            newState = MessageDeliveryState.FAILED,
            failureReason = errHint,
          )
          pendingMessageRepo.updateStatusAndFailure(
            messageId = msg.id,
            status = PendingMessageEntity.STATUS_FAILED,
            retryCount = 1,
            failureReason = errHint,
          )
          setStatusBanner(errHint)
          return@launch
        }
        copied.copy(
          id = att.id,
          isDownloaded = true,
          senderPeerId = att.senderPeerId.ifBlank { _uiState.value.myPeerId },
          isVoiceNote = att.isVoiceNote,
          durationSeconds = att.durationSeconds,
          isViewOnce = att.isViewOnce && copied.mimeType.startsWith("image/"),
          isOpened = att.isOpened,
        )
      } else {
        att
      }

      val channelOpenNow = webRtcEngine.isDataChannelOpenForTarget(targetPeerKey)
      updateOutgoingMessageDeliveryState(
        messageId = msg.id,
        conversationId = conversationId,
        newState = if (channelOpenNow) MessageDeliveryState.SENDING else MessageDeliveryState.PENDING,
        clearFailureReason = true,
        updatedAttachment = resolvedAttachment,
      )
      val pendingEntity = PendingMessageEntity(
        messageId = msg.id,
        conversationId = conversationId,
        senderId = msg.senderId.ifBlank { _uiState.value.myPeerId },
        senderName = msg.senderName.ifBlank { _uiState.value.displayName },
        subscriberId = msg.subscriberId.ifBlank { _uiState.value.currentSubscriberCode },
        text = msg.text,
        timestampMillis = msg.timestampMillis,
        isAttachment = true,
        fileId = resolvedAttachment.id,
        fileName = resolvedAttachment.fileName,
        mimeType = resolvedAttachment.mimeType,
        sizeBytes = resolvedAttachment.sizeBytes,
        localPathOrUri = resolvedAttachment.localPathOrUri,
        isVoiceNote = resolvedAttachment.isVoiceNote,
        durationSeconds = resolvedAttachment.durationSeconds,
        isViewOnce = resolvedAttachment.isViewOnce,
        status = if (channelOpenNow) PendingMessageEntity.STATUS_SENDING else PendingMessageEntity.STATUS_PENDING,
        retryCount = 0,
        failureReason = null,
      )
      enqueuePendingOutgoingItem(pendingEntity)

      if (channelOpenNow) {
        launchAttachmentTransfer(pendingEntity, targetPeerKey)
      } else {
        withContext(Dispatchers.Main.immediate) {
          ensureAutoPairingForConversation(conversationId)
        }
      }
    }
  }

  fun togglePlayAttachment(attachment: AttachmentInfo) {
    if (_uiState.value.playingAttachmentId == attachment.id) {
      voicePlayer.stop()
      if (_uiState.value.callState.isInCall) {
        webRtcEngine.pauseCallAudioForVoiceNote(false)
      }
      _uiState.update { it.copy(playingAttachmentId = null) }
      return
    }
    val localPath = attachment.localPathOrUri.trim()
    android.util.Log.d("VoiceTest", "togglePlayAttachment id=${attachment.id} path=$localPath")
    if (localPath.isBlank()) {
      setStatusBanner(if (isEnglish()) "Voice file path is missing" else "مسار الملف الصوتي غير متاح بعد")
      return
    }
    if (_uiState.value.callState.isInCall) {
      webRtcEngine.pauseCallAudioForVoiceNote(true)
    }
    _uiState.update { it.copy(playingAttachmentId = attachment.id) }
    voicePlayer.play(
      path = localPath,
      onComplete = {
        if (_uiState.value.callState.isInCall) {
          webRtcEngine.pauseCallAudioForVoiceNote(false)
        }
        _uiState.update { it.copy(playingAttachmentId = null) }
      },
      onError = {
        if (_uiState.value.callState.isInCall) {
          webRtcEngine.pauseCallAudioForVoiceNote(false)
        }
        _uiState.update { it.copy(playingAttachmentId = null) }
        setStatusBanner(if (isEnglish()) "Could not play audio clip" else "تعذر تشغيل المقطع الصوتي")
      },
    )
  }

  private suspend fun handleInboundSignalingChatMessage(
    id: String,
    conversationId: String,
    groupTitle: String,
    senderId: String,
    senderName: String,
    senderPublicKey: String,
    subscriberId: String,
    text: String,
    timestampMillis: Long,
    replyToId: String?,
    replyToSender: String?,
    replyToPreview: String?,
  ) {
    val state = _uiState.value
    if (senderId.isNotBlank() && senderId.equals(state.myPeerId, ignoreCase = true)) return
    val isBlocked = senderId.isNotBlank() && state.blockedPeers.any {
      it.peerId.equals(senderId, ignoreCase = true)
    }
    if (isBlocked) return

    val isAuthorized = senderId.isBlank() || state.contacts.any {
      it.peerId.equals(senderId, ignoreCase = true) && it.isTrusted
    }
    if (state.strictAuthorizedOnly && !isAuthorized) {
      setStatusBanner(
        if (isEnglish()) "Blocked message from unauthorized ID: ${DecentralizedIdentityCrypto.shortPeerId(senderId)}"
        else "تم حجب رسالة واردة من معرّف غير مصرح به: ${DecentralizedIdentityCrypto.shortPeerId(senderId)}"
      )
      return
    }

    if (senderId.isNotBlank() && senderPublicKey.isNotBlank()) {
      meshTargetPublicKeys[senderId] = senderPublicKey
    }
    if (senderId.isNotBlank()) {
      upsertContactImmediateAndPersist(
        peer = DecentralizedPeer(
          peerId = senderId,
          displayName = senderName.ifBlank { if (isEnglish()) "Connected Peer" else "طرف متصل" },
          publicKeyBase64 = senderPublicKey,
          isTrusted = true,
          presence = PresenceStatus.ONLINE,
        ),
        isAutoAdd = true,
      )
    }

    val targetConvId = resolveInboundConversation(
      suggestedConvId = conversationId,
      senderId = senderId,
      senderName = senderName,
      groupTitle = groupTitle,
    )
    val msg = ChatMessage(
      id = id,
      conversationId = targetConvId,
      senderId = senderId,
      senderName = senderName.ifBlank { if (isEnglish()) "Connected Peer" else "طرف متصل" },
      subscriberId = subscriberId,
      text = text,
      timestampMillis = timestampMillis,
      isLocal = false,
      deliveryState = MessageDeliveryState.DELIVERED,
      replyToId = replyToId,
      replyToSender = replyToSender,
      replyToPreview = replyToPreview,
      expiryTimeMillis = computeExpiryForConversation(targetConvId, System.currentTimeMillis()),
    )
    appendMessageToConversation(targetConvId, msg, previewOverride = text)
    if (senderId.isNotBlank() && !webRtcEngine.isPeerDataChannelOpen(senderId)) {
      ensureAutoPairingForConversation(targetConvId)
    }
  }

  private fun mergeWorkspaceSnapshots(
    primary: WorkspaceSnapshot,
    secondary: WorkspaceSnapshot,
  ): WorkspaceSnapshot {
    val combinedConvs = primary.conversations + secondary.conversations
    val combinedMsgs = secondary.messagesByConversation.toMutableMap()
    primary.messagesByConversation.forEach { (convId, msgs) ->
      val existing = combinedMsgs[convId].orEmpty()
      val mergedList = (existing + msgs)
        .associateBy { it.id }
        .values
        .sortedBy { it.timestampMillis }
      combinedMsgs[convId] = mergedList
    }
    val combinedPending = (primary.pendingRequests + secondary.pendingRequests)
      .distinctBy { it.id }
    return workspaceRepo.deduplicateWorkspaceSnapshot(
      WorkspaceSnapshot(
        conversations = combinedConvs,
        messagesByConversation = combinedMsgs,
        pendingRequests = combinedPending,
      )
    )
  }

  private fun mergeContactLists(
    saved: List<DecentralizedPeer>,
    current: List<DecentralizedPeer>,
    directConvs: List<ConversationThread>,
    blockedPeers: List<BlockedPeer>,
    myPeerId: String,
  ): List<DecentralizedPeer> {
    val cleanMyId = myPeerId.trim().lowercase()
    val blockedSet = blockedPeers.map { it.peerId.trim().lowercase() }.toSet()
    val byPeerId = linkedMapOf<String, DecentralizedPeer>()

    fun absorb(peer: DecentralizedPeer) {
      val norm = peer.peerId.trim().lowercase()
      if (
        norm.isBlank() ||
        norm == cleanMyId ||
        norm == WebRtcEngine.DEFAULT_PEER_KEY ||
        norm.startsWith("peer_") ||
        norm in blockedSet
      ) {
        return
      }
      val old = byPeerId[norm]
      if (old == null) {
        byPeerId[norm] = peer.copy(peerId = norm)
      } else {
        val chosenName = when {
          !isGenericPeerDisplayName(peer.displayName) && peer.displayName.isNotBlank() &&
            isGenericPeerDisplayName(old.displayName) -> peer.displayName.trim()
          old.displayName.isNotBlank() -> old.displayName
          else -> peer.displayName.trim().ifBlank { if (isEnglish()) "Kaiba Peer" else "نظير Kaiba Cell" }
        }
        byPeerId[norm] = old.copy(
          displayName = chosenName,
          alias = old.alias.ifBlank { peer.alias },
          publicKeyBase64 = old.publicKeyBase64.ifBlank { peer.publicKeyBase64 },
          isTrusted = old.isTrusted || peer.isTrusted,
          presence = if (old.presence != PresenceStatus.OFFLINE) old.presence else peer.presence,
          lastKnownLanIp = old.lastKnownLanIp ?: peer.lastKnownLanIp,
          lanWsPort = if (old.lanWsPort != 8765) old.lanWsPort else peer.lanWsPort,
          avatarBase64 = old.avatarBase64?.takeIf { it.isNotBlank() } ?: peer.avatarBase64,
        )
      }
    }

    saved.forEach(::absorb)
    current.forEach(::absorb)
    directConvs.forEach { conv ->
      if (conv.type == ConversationType.DIRECT) {
        val norm = conv.peerId.trim().lowercase()
        if (norm.isNotBlank()) {
          absorb(
            DecentralizedPeer(
              peerId = norm,
              displayName = conv.title.trim().ifBlank { if (isEnglish()) "Kaiba Peer" else "نظير Kaiba Cell" },
              alias = conv.alias,
              isTrusted = true,
              presence = conv.presence,
            )
          )
        }
      }
    }
    return byPeerId.values.toList()
  }

  private fun isRealDirectPeerId(normalizedPeerId: String): Boolean {
    return normalizedPeerId.isNotBlank() &&
      normalizedPeerId != WebRtcEngine.DEFAULT_PEER_KEY &&
      !normalizedPeerId.startsWith("peer_")
  }

  private fun findDirectConversation(
    conversations: List<ConversationThread>,
    peerId: String,
    displayName: String = "",
    suggestedConvId: String = "",
  ): ConversationThread? {
    val normalized = normalizeDirectPeerId(peerId)
    val canonicalId = deterministicDirectConversationId(normalized)
    val combinedSearchPool = (conversations + roomConversationsCache.values).distinctBy { it.id }
    if (canonicalId.isNotBlank()) {
      combinedSearchPool.firstOrNull {
        it.type == ConversationType.DIRECT &&
          (it.id.equals(canonicalId, ignoreCase = true) ||
            normalizeDirectPeerId(it.peerId) == normalized)
      }?.let { return it }
    }
    val cleanSuggested = suggestedConvId.trim()
    if (cleanSuggested.isNotBlank() && !cleanSuggested.startsWith("swarm_") && !cleanSuggested.startsWith("cell_")) {
      combinedSearchPool.firstOrNull {
        it.type == ConversationType.DIRECT && it.id.equals(cleanSuggested, ignoreCase = true)
      }?.let { return it }
    }
    val cleanName = displayName.trim()
    val isFallbackPeer = !isRealDirectPeerId(normalized)
    if (isFallbackPeer && cleanName.isNotBlank() && !isGenericPeerDisplayName(cleanName)) {
      return combinedSearchPool.firstOrNull {
        it.type == ConversationType.DIRECT && it.title.equals(cleanName, ignoreCase = true)
      }
    }
    return null
  }

  private suspend fun findDirectConversationWithRoomFallback(
    peerId: String,
    displayName: String = "",
    suggestedConvId: String = "",
  ): ConversationThread? {
    val inMemory = findDirectConversation(
      conversations = _uiState.value.conversations,
      peerId = peerId,
      displayName = displayName,
      suggestedConvId = suggestedConvId,
    )
    if (inMemory != null) return inMemory

    val normalized = normalizeDirectPeerId(peerId)
    val fromRoom = (if (normalized.isNotBlank()) conversationRepo.findDirectConversationByPeerId(normalized) else null)
      ?: suggestedConvId.trim()
        .takeIf { it.isNotBlank() && !it.startsWith("swarm_") && !it.startsWith("cell_") }
        ?.let { conversationRepo.findById(it) }
        ?.takeIf { it.type == ConversationType.DIRECT }

    if (fromRoom != null) {
      roomConversationsCache[fromRoom.id] = fromRoom
      _uiState.update { state ->
        if (state.conversations.any { it.id == fromRoom.id }) state
        else state.copy(conversations = (state.conversations + fromRoom).distinctBy { it.id })
      }
    }
    return fromRoom
  }

  private suspend fun resolveInboundConversation(
    suggestedConvId: String,
    senderId: String,
    senderName: String,
    groupTitle: String = "",
  ): String {
    val existingSwarm = _uiState.value.conversations.firstOrNull {
      it.id == suggestedConvId && it.type == ConversationType.SWARM_GROUP
    } ?: suggestedConvId.takeIf { it.startsWith("swarm_") || it.startsWith("cell_") }?.let { cid ->
      conversationRepo.findById(cid)?.takeIf { it.type == ConversationType.SWARM_GROUP }
    }
    if (existingSwarm != null) {
      if (senderId.isNotBlank() && existingSwarm.members.none { it.peerId.equals(senderId, ignoreCase = true) }) {
        var updatedSwarm: ConversationThread? = null
        _uiState.update { state ->
          val nextConvs = state.conversations.map { conv ->
            if (conv.id == existingSwarm.id) {
              conv.copy(
                members = conv.members + SwarmMember(
                  peerId = senderId,
                  displayName = senderName.ifBlank { "Swarm Member" },
                  presence = PresenceStatus.ONLINE,
                )
              ).also { updatedSwarm = it }
            } else conv
          }
          state.copy(conversations = nextConvs)
        }
        updatedSwarm?.let { conv ->
          roomConversationsCache[conv.id] = conv
          conversationRepo.upsertConversation(conv)
        }
      }
      return existingSwarm.id
    }
    if (suggestedConvId.startsWith("swarm_") || suggestedConvId.startsWith("cell_")) {
      val myId = _uiState.value.myPeerId
      val myName = _uiState.value.displayName.ifBlank { if (isEnglish()) "Me" else "أنا" }
      val members = buildList {
        if (myId.isNotBlank()) {
          add(SwarmMember(peerId = myId, displayName = myName, isAdmin = true, presence = _uiState.value.presence))
        }
        if (senderId.isNotBlank() && !senderId.equals(myId, ignoreCase = true)) {
          add(SwarmMember(peerId = senderId, displayName = senderName.ifBlank { "Member" }, presence = PresenceStatus.ONLINE))
        }
      }
      val newSwarm = ConversationThread(
        id = suggestedConvId,
        type = ConversationType.SWARM_GROUP,
        title = groupTitle.ifBlank {
          if (suggestedConvId.startsWith("cell_")) "خلية: ${suggestedConvId.removePrefix("cell_")}" else "مجموعة Swarm"
        },
        cellKey = if (suggestedConvId.startsWith("cell_")) suggestedConvId.removePrefix("cell_") else "",
        members = members,
        lastMessagePreview = "",
        lastTimestampMillis = System.currentTimeMillis(),
      )
      _uiState.update { state ->
        if (state.conversations.any { it.id == suggestedConvId }) state
        else state.copy(conversations = (listOf(newSwarm) + state.conversations).distinctBy { it.id })
      }
      roomConversationsCache[newSwarm.id] = newSwarm
      conversationRepo.upsertConversation(newSwarm)
      return suggestedConvId
    }
    val existingDirect = findDirectConversationWithRoomFallback(
      peerId = senderId,
      displayName = senderName,
      suggestedConvId = suggestedConvId,
    )
    if (existingDirect != null) {
      val effectivePeer = normalizeDirectPeerId(existingDirect.peerId).ifBlank { normalizeDirectPeerId(senderId) }
      if (effectivePeer.isNotBlank()) {
        updatePeerPresence(effectivePeer, PresenceStatus.ONLINE)
      }
      return existingDirect.id
    }
    val resolvedPeerKey = normalizeDirectPeerId(senderId).takeIf { it.isNotBlank() }
      ?: "peer_${senderName.hashCode()}"
    val resolvedDisplayName = senderName.ifBlank { "Connected Peer" }
    return ensureDirectConversationInDb(resolvedPeerKey, resolvedDisplayName, PresenceStatus.ONLINE)
  }

  private suspend fun ensureDirectConversationInDb(
    peerId: String,
    displayName: String,
    presence: PresenceStatus,
    alias: String = "",
    avatarBase64: String? = null,
  ): String {
    val normalized = normalizeDirectPeerId(peerId)
    val preloadedFromDb = if (normalized.isNotBlank()) {
      conversationRepo.findDirectConversationByPeerId(normalized)
    } else null
    return ensureDirectConversationInternal(
      peerId = normalized.ifBlank { peerId },
      displayName = displayName,
      presence = presence,
      alias = alias,
      avatarBase64 = avatarBase64,
      preloadedFromDb = preloadedFromDb,
    )
  }

  private fun ensureDirectConversation(
    peerId: String,
    displayName: String,
    presence: PresenceStatus,
    alias: String = "",
    avatarBase64: String? = null,
  ): String {
    return ensureDirectConversationInternal(
      peerId = peerId,
      displayName = displayName,
      presence = presence,
      alias = alias,
      avatarBase64 = avatarBase64,
      preloadedFromDb = null,
    )
  }

  private fun ensureDirectConversationInternal(
    peerId: String,
    displayName: String,
    presence: PresenceStatus,
    alias: String = "",
    avatarBase64: String? = null,
    preloadedFromDb: ConversationThread? = null,
  ): String {
    val normalized = normalizeDirectPeerId(peerId)
    val canonicalConvId = deterministicDirectConversationId(normalized).ifBlank { "dm_$normalized" }
    var resolvedConvId = canonicalConvId
    var convToPersist: ConversationThread? = null

    _uiState.update { state ->
      val searchPool = if (preloadedFromDb != null) {
        (state.conversations + preloadedFromDb).distinctBy { it.id }
      } else {
        state.conversations
      }
      val existing = findDirectConversation(
        conversations = searchPool,
        peerId = normalized,
        displayName = displayName,
      )
      if (existing == null) {
        resolvedConvId = canonicalConvId
        val thread = ConversationThread(
          id = canonicalConvId,
          type = ConversationType.DIRECT,
          title = displayName.ifBlank { if (isEnglish()) "Kaiba Peer" else "نظير Kaiba Cell" },
          peerId = normalized,
          alias = alias,
          presence = presence,
          lastMessagePreview = if (isEnglish()) "Encrypted P2P chat" else "محادثة مباشرة مشفرة P2P",
          lastTimestampMillis = System.currentTimeMillis(),
        )
        convToPersist = thread
        roomConversationsCache[thread.id] = thread
        state.copy(conversations = (listOf(thread) + state.conversations).distinctBy { it.id })
      } else {
        resolvedConvId = existing.id
        val isRealIncomingPeerId = isRealDirectPeerId(normalized)
        val isExistingFallbackPeerId = !isRealDirectPeerId(normalizeDirectPeerId(existing.peerId))
        val nextPeerId = if (isRealIncomingPeerId && isExistingFallbackPeerId) {
          normalized
        } else {
          normalizeDirectPeerId(existing.peerId).ifBlank { normalized }
        }
        val nextTitle = if (
          displayName.isNotBlank() &&
          (!isGenericPeerDisplayName(displayName) || isGenericPeerDisplayName(existing.title) || existing.title.isBlank())
        ) {
          displayName.trim()
        } else {
          existing.title
        }
        val updatedExisting = existing.copy(
          title = nextTitle,
          peerId = nextPeerId,
          presence = presence,
          alias = alias.ifBlank { existing.alias },
        )
        convToPersist = updatedExisting
        roomConversationsCache[updatedExisting.id] = updatedExisting
        val nextList = if (state.conversations.any { it.id == existing.id }) {
          state.conversations.map { conv ->
            if (conv.id == existing.id) updatedExisting else conv
          }
        } else {
          listOf(updatedExisting) + state.conversations
        }
        state.copy(conversations = nextList.distinctBy { it.id })
      }
    }

    convToPersist?.let { conv ->
      engineScope.launch(Dispatchers.IO) {
        conversationRepo.upsertConversation(conv)
      }
    }

    val curState = _uiState.value
    val effectivePeerId = curState.conversations
      .firstOrNull { it.id == resolvedConvId }
      ?.peerId
      ?.let(::normalizeDirectPeerId)
      ?.ifBlank { normalized }
      ?: normalized
    val isBlocked = curState.blockedPeers.any { it.peerId.equals(effectivePeerId, ignoreCase = true) }
    val isTrusted = curState.contacts.any { it.peerId.equals(effectivePeerId, ignoreCase = true) && it.isTrusted }
    if (isRealDirectPeerId(effectivePeerId) && !isBlocked && (!curState.strictAuthorizedOnly || isTrusted)) {
      upsertContactImmediateAndPersist(
        peer = DecentralizedPeer(
          peerId = effectivePeerId,
          displayName = displayName,
          alias = alias,
          isTrusted = true,
          presence = presence,
          avatarBase64 = avatarBase64,
        ),
        isAutoAdd = true,
      )
    }
    return resolvedConvId
  }

  private fun resetTransientPresenceToOfflineIfNotLive(
    conversations: List<ConversationThread>,
  ): List<ConversationThread> {
    val state = _uiState.value
    val lanIds = state.lanDiscoveredPeers.map { it.peerId.lowercase() }.toSet()
    return conversations.map { conv ->
      when (conv.type) {
        ConversationType.DIRECT -> {
          val normPeer = normalizeDirectPeerId(conv.peerId)
          val isLive = normPeer.isNotBlank() && (
            normPeer in lanIds || webRtcEngine.isPeerDataChannelOpen(conv.peerId)
            )
          if (!isLive && conv.presence != PresenceStatus.OFFLINE) {
            conv.copy(presence = PresenceStatus.OFFLINE)
          } else if (isLive && conv.presence != PresenceStatus.ONLINE) {
            conv.copy(presence = PresenceStatus.ONLINE)
          } else conv
        }
        ConversationType.SWARM_GROUP -> {
          val nextMembers = conv.members.map { member ->
            val normMember = normalizeDirectPeerId(member.peerId)
            val isMe = member.peerId.equals(state.myPeerId, ignoreCase = true)
            val isLive = isMe || (normMember.isNotBlank() && (normMember in lanIds || webRtcEngine.isPeerDataChannelOpen(member.peerId)))
            if (!isLive && member.presence != PresenceStatus.OFFLINE) {
              member.copy(presence = PresenceStatus.OFFLINE)
            } else member
          }
          if (nextMembers != conv.members) conv.copy(members = nextMembers) else conv
        }
      }
    }
  }

  private fun startPresenceWatchdogIfNeeded() {
    if (presenceWatchdogJob?.isActive == true) return
    presenceWatchdogJob = engineScope.launch {
      while (isActive && _uiState.value.isUnlocked && isAppInForeground) {
        delay(10_000L)
        reconcileAllPeerPresences()
      }
      presenceWatchdogJob = null
    }
  }

  private fun reconcileAllPeerPresences() {
    val state = _uiState.value
    if (!state.isUnlocked) return
    val now = System.currentTimeMillis()
    val lanIds = state.lanDiscoveredPeers.map { it.peerId.lowercase() }.toSet()
    val hasActiveSignaling = meshSignaling.hasAnyConnectedRelay() ||
      wsTransport.isConnected ||
      localWsServer.hasConnectedClients()
    val updatedDirectConvs = mutableListOf<ConversationThread>()
    _uiState.update { current ->
      updatedDirectConvs.clear()
      val nextConversations = current.conversations.map { conv ->
        when (conv.type) {
          ConversationType.DIRECT -> {
            val normPeer = normalizeDirectPeerId(conv.peerId)
            if (normPeer.isBlank()) {
              conv
            } else {
              val isLan = normPeer in lanIds
              val isDcOpen = webRtcEngine.isPeerDataChannelOpen(conv.peerId)
              val lastActivity = lastPeerActivityMillis[normPeer] ?: 0L
              val effectivePresence = PresenceLivenessPolicy.evaluateEffectivePresence(
                currentPresence = conv.presence,
                isDataChannelOpen = isDcOpen,
                isOnLan = isLan,
                hasActiveSignalingTransport = hasActiveSignaling,
                lastActivityAtMs = lastActivity,
                nowMs = now,
              )
              if (effectivePresence != conv.presence) {
                conv.copy(presence = effectivePresence).also { updatedDirectConvs += it }
              } else conv
            }
          }
          ConversationType.SWARM_GROUP -> {
            var membersChanged = false
            val nextMembers = conv.members.map { member ->
              if (member.peerId.equals(current.myPeerId, ignoreCase = true)) {
                member
              } else {
                val normMember = normalizeDirectPeerId(member.peerId)
                val isLan = normMember in lanIds
                val isDcOpen = webRtcEngine.isPeerDataChannelOpen(member.peerId)
                val lastActivity = lastPeerActivityMillis[normMember] ?: 0L
                val effectivePresence = PresenceLivenessPolicy.evaluateEffectivePresence(
                  currentPresence = member.presence,
                  isDataChannelOpen = isDcOpen,
                  isOnLan = isLan,
                  hasActiveSignalingTransport = hasActiveSignaling,
                  lastActivityAtMs = lastActivity,
                  nowMs = now,
                )
                if (effectivePresence != member.presence) {
                  membersChanged = true
                  member.copy(presence = effectivePresence)
                } else member
              }
            }
            if (membersChanged) conv.copy(members = nextMembers) else conv
          }
        }
      }
      val nextContacts = current.contacts.map { contact ->
        val normContact = normalizeDirectPeerId(contact.peerId)
        val isLan = normContact in lanIds
        val isDcOpen = webRtcEngine.isPeerDataChannelOpen(contact.peerId)
        val lastActivity = lastPeerActivityMillis[normContact] ?: 0L
        val effectivePresence = PresenceLivenessPolicy.evaluateEffectivePresence(
          currentPresence = contact.presence,
          isDataChannelOpen = isDcOpen,
          isOnLan = isLan,
          hasActiveSignalingTransport = hasActiveSignaling,
          lastActivityAtMs = lastActivity,
          nowMs = now,
        )
        if (effectivePresence != contact.presence) {
          contact.copy(presence = effectivePresence)
        } else contact
      }
      if (nextConversations == current.conversations && nextContacts == current.contacts) {
        current
      } else {
        current.copy(conversations = nextConversations, contacts = nextContacts)
      }
    }
    if (updatedDirectConvs.isNotEmpty()) {
      updatedDirectConvs.forEach { roomConversationsCache[it.id] = it }
      engineScope.launch(Dispatchers.IO) {
        conversationRepo.upsertConversations(updatedDirectConvs)
      }
    }
  }

  private fun updatePeerPresence(peerKeyOrId: String, presence: PresenceStatus) {
    val normalized = normalizeDirectPeerId(peerKeyOrId)
    if (normalized.isBlank() || normalized == WebRtcEngine.DEFAULT_PEER_KEY) return
    if (presence == PresenceStatus.ONLINE) {
      lastPeerActivityMillis[normalized] = System.currentTimeMillis()
    } else if (presence == PresenceStatus.OFFLINE) {
      lastPeerActivityMillis.remove(normalized)
    }
    val updatedDirectConvs = mutableListOf<ConversationThread>()
    _uiState.update { state ->
      updatedDirectConvs.clear()
      val updatedConversations = state.conversations.map { conv ->
        when {
          conv.type == ConversationType.DIRECT &&
            (normalizeDirectPeerId(conv.peerId) == normalized || conv.id.equals("dm_$normalized", ignoreCase = true)) -> {
            if (conv.presence != presence) {
              conv.copy(presence = presence).also { updatedDirectConvs += it }
            } else conv
          }
          conv.type == ConversationType.SWARM_GROUP &&
            conv.members.any { it.peerId.equals(normalized, ignoreCase = true) } -> {
            conv.copy(
              members = conv.members.map { m ->
                if (m.peerId.equals(normalized, ignoreCase = true) && m.presence != presence) {
                  m.copy(presence = presence)
                } else m
              }
            )
          }
          else -> conv
        }
      }
      val updatedContacts = state.contacts.map { c ->
        if (c.peerId.equals(normalized, ignoreCase = true) && c.presence != presence) {
          c.copy(presence = presence)
        } else c
      }
      state.copy(conversations = updatedConversations, contacts = updatedContacts)
    }
    if (updatedDirectConvs.isNotEmpty()) {
      updatedDirectConvs.forEach { roomConversationsCache[it.id] = it }
      engineScope.launch(Dispatchers.IO) {
        conversationRepo.upsertConversations(updatedDirectConvs)
      }
    }
  }

  private fun appendMessageToConversation(
    conversationId: String,
    message: ChatMessage,
    previewOverride: String? = null,
  ) {
    var wasAdded = false
    var shouldAlertStatusBar = false
    var shouldShowInAppBanner = false
    var isVisibleInChatNow = false
    var targetConvTitle = ""
    var isGroupConv = false
    var isConvMuted = false
    val previewText = previewOverride ?: message.text
    val foregroundNow = isAppInForeground

    _uiState.update { state ->
      wasAdded = false
      val currentList = state.messagesByConversation[conversationId].orEmpty()
      if (currentList.any { it.id == message.id }) {
        return@update state
      }
      wasAdded = true
      val isVisibleInChat = foregroundNow &&
        state.activeConversationId == conversationId &&
        !state.callState.isInCall &&
        !state.showSettingsModal &&
        !state.showConnectionSheet
      isVisibleInChatNow = isVisibleInChat

      val storedMessage = if (!message.isLocal && !message.isSystem) {
        message.copy(
          deliveryState = if (isVisibleInChat) MessageDeliveryState.READ else MessageDeliveryState.DELIVERED
        )
      } else {
        message
      }
      val updatedList = currentList + storedMessage

      val targetConv = state.conversations.firstOrNull { it.id == conversationId }
      targetConvTitle = if (targetConv?.type == ConversationType.SWARM_GROUP) targetConv.title else message.senderName
      isGroupConv = targetConv?.type == ConversationType.SWARM_GROUP
      isConvMuted = targetConv?.isMuted == true
      val isNotifiable = state.isUnlocked && !message.isLocal && !message.isSystem && !isConvMuted
      shouldAlertStatusBar = isNotifiable && !isVisibleInChat
      shouldShowInAppBanner = isNotifiable && foregroundNow && !isVisibleInChat

      val updatedConvs = sortConversations(
        state.conversations.map { conv ->
          if (conv.id == conversationId) {
            conv.copy(
              lastMessagePreview = previewText,
              lastTimestampMillis = message.timestampMillis,
              unreadCount = if (isVisibleInChat || message.isLocal) conv.unreadCount else conv.unreadCount + 1,
            )
          } else conv
        }
      )

      val nextBanner = if (shouldShowInAppBanner) {
        InAppMessageBanner(
          id = message.id,
          conversationId = conversationId,
          title = targetConvTitle.ifBlank { message.senderName },
          senderName = message.senderName,
          preview = previewText,
          isGroup = isGroupConv,
          timestampMillis = message.timestampMillis,
        )
      } else state.activeMessageBanner

      state.copy(
        conversations = updatedConvs,
        messagesByConversation = state.messagesByConversation + (conversationId to updatedList),
        activeMessageBanner = nextBanner,
      )
    }

    if (!wasAdded) return

    if (!message.isLocal && !message.isSystem) {
      sendMessageAckSignals(
        conversationId = conversationId,
        messageId = message.id,
        targetPeerId = message.senderId,
        isRead = isVisibleInChatNow,
      )
    }

    if (shouldAlertStatusBar) {
      val stateSnapshot = _uiState.value
      notificationAdapter.notifyIncomingMessage(
        senderName = message.senderName,
        groupTitle = if (isGroupConv) targetConvTitle else null,
        preview = previewText,
        conversationId = conversationId,
        settings = stateSnapshot.notificationSettings,
        isAppInForeground = foregroundNow,
        language = stateSnapshot.appLanguage,
      )
    }
    if (shouldShowInAppBanner) {
      bannerDismissJob?.cancel()
      bannerDismissJob = engineScope.launch {
        delay(6000L)
        _uiState.update { state ->
          if (state.activeMessageBanner?.id == message.id) state.copy(activeMessageBanner = null) else state
        }
      }
    }
    persistWorkspaceAsync()
  }

  private fun appendSystemEvent(conversationId: String, text: String) {
    val msg = ChatMessage(
      id = UUID.randomUUID().toString(),
      conversationId = conversationId,
      senderId = _uiState.value.myPeerId,
      senderName = if (isEnglish()) "Swarm Log" else "سجل Swarm",
      text = text,
      timestampMillis = System.currentTimeMillis(),
      isLocal = false,
      isSystem = true,
    )
    appendMessageToConversation(conversationId, msg, previewOverride = text)
  }

  fun startAudioCallForActiveConversation() {
    initiateOutgoingCall(isVideo = false)
  }

  fun startVideoCallForActiveConversation() {
    initiateOutgoingCall(isVideo = true)
  }

  // ✅ FIX #6: المتصل هو المبادر
  private fun initiateOutgoingCall(isVideo: Boolean) {
    val state = _uiState.value
    if (state.callState.lifecycleState != CallLifecycleState.IDLE) {
      setStatusBanner(if (isEnglish()) "A call is already active" else "يوجد اتصال أو رنين جارٍ بالفعل")
      return
    }
    val convId = state.activeConversationId ?: return
    val conv = state.conversations.firstOrNull { it.id == convId }
    val isGroup = conv?.type == ConversationType.SWARM_GROUP
    val title = conv?.title.orEmpty().ifBlank { state.callState.remotePeerName.ifBlank { if (isEnglish()) "Peer" else "الطرف الآخر" } }
    val primaryPeerId = if (isGroup) "" else conv?.peerId.orEmpty().ifBlank { state.callState.remotePeerId }
    val callId = UUID.randomUUID().toString()

    isCurrentCallInitiator = true

    val hasExternalSignaling = meshSignaling.hasAnyConnectedRelay() ||
      wsTransport.isConnected ||
      localWsServer.hasConnectedClients() ||
      (primaryPeerId.isNotBlank() && (
        state.lanDiscoveredPeers.any { it.peerId.equals(primaryPeerId, ignoreCase = true) } ||
          !state.contacts.firstOrNull { it.peerId.equals(primaryPeerId, ignoreCase = true) }?.lastKnownLanIp.isNullOrBlank()
        ))
    val targetResetKey = if (isGroup) null else primaryPeerId.takeIf { it.isNotBlank() && it != WebRtcEngine.DEFAULT_PEER_KEY }
    val dcOpenForTarget = !isGroup && primaryPeerId.isNotBlank() && webRtcEngine.isPeerDataChannelOpen(primaryPeerId)
    if (hasExternalSignaling || !dcOpenForTarget) {
      if (targetResetKey != null) {
        autoPairingInFlight.remove(targetResetKey)
      } else {
        autoPairingInFlight.clear()
      }
    }
    webRtcEngine.upnpPortMapper.ensurePortMappedAsync()
    outgoingCallTargets.clear()
    acceptedCallPeers.clear()

    val defaultSpeaker = isVideo

    val participants = buildInitialParticipants(
      conv = conv,
      peerId = primaryPeerId,
      title = title,
      audioActive = false,
      videoActive = false,
    )

    _uiState.update { current ->
      current.copy(
        currentVideoQuality = VideoQuality.AUTO,
        callState = CallState(
          lifecycleState = CallLifecycleState.CALLING,
          isInCall = true,
          isGroupCall = isGroup,
          groupTitle = if (isGroup) title else "",
          pendingCallId = callId,
          requestedVideoCall = isVideo,
          statusText = if (isEnglish()) "Calling... waiting for answer" else "جاري الاتصال... في انتظار الرد",
          isAudioActive = false,
          isVideoActive = false,
          isMicMuted = false,
          isCameraEnabled = isVideo,
          isSpeakerOn = defaultSpeaker,
          videoQualityMode = VideoQualityMode.AUTO,
          remotePeerName = title,
          remotePeerId = primaryPeerId,
          activeCallConversationId = convId,
          callDurationSeconds = 0L,
          participants = participants,
          activeSpeakerId = participants.firstOrNull { !it.isLocal }?.peerId.orEmpty(),
        ),
        incomingCallPrompt = null,
      )
    }

    val myId = state.myPeerId
    val myName = state.displayName.ifBlank { "Kaiba Cell" }
    val groupTitle = if (isGroup) title else ""
    val initialRoster = buildRosterFromCurrentCall(includeLocalAsJoined = true)

    if (isGroup && conv != null) {
      val remoteMembers = conv.members.filter { it.peerId.isNotBlank() && !it.peerId.equals(myId, ignoreCase = true) }
      remoteMembers.forEach { member ->
        outgoingCallTargets[member.peerId] = isVideo
        peerOfferConversationMap[member.peerId] = convId
        val contact = state.contacts.firstOrNull { it.peerId.equals(member.peerId, ignoreCase = true) }
        contact?.publicKeyBase64?.takeIf { it.isNotBlank() }?.let { pubKey ->
          meshTargetPublicKeys[member.peerId] = pubKey
        }
      }
    } else if (primaryPeerId.isNotBlank()) {
      outgoingCallTargets[primaryPeerId] = isVideo
      peerOfferConversationMap[primaryPeerId] = convId
    }

    placeTelecomOutgoingCall(
      callId = callId,
      peerId = primaryPeerId,
      peerName = title,
      conversationId = convId,
      isVideo = isVideo,
    )

    engineScope.launch(mediaDispatcher) {
      val turnProbeDeferred = async(Dispatchers.IO) {
        runCatching { webRtcEngine.findFastestTurnServer() }.getOrNull()
      }
      if (hasExternalSignaling || !dcOpenForTarget) {
        webRtcEngine.resetForNewCall(targetResetKey)
      } else {
        webRtcEngine.resetUnhealthyPeerSessions()
        webRtcEngine.stopVideo()
        webRtcEngine.stopAudio()
        webRtcEngine.setCallMediaAllowed(false)
      }
      val stillCalling = _uiState.value.callState.let {
        it.lifecycleState == CallLifecycleState.CALLING && it.pendingCallId == callId
      }
      if (!stillCalling) {
        turnProbeDeferred.cancel()
        return@launch
      }
      webRtcEngine.isCallActive = true
      webRtcEngine.prepareOutgoingCallSpeakerRouting()
      webRtcEngine.startOutgoingRingbackTone()
      webRtcEngine.setVideoQualityMode(VideoQualityMode.AUTO)
      turnProbeDeferred.await()
      // المتصل يقوم بتفعيل الفيديو قبل إنشاء الـ Offer لضمان تفاوض SDP صحيح مع الطرف الآخر
      if (isVideo) {
        refreshMediaPermissions()
        val media = _uiState.value.mediaAccess
        if (media.hasCameraPermission && media.hasCameraHardware) {
          val started = webRtcEngine.startVideo(
            renegotiate = false,
            quality = _uiState.value.currentVideoQuality,
          )
          if (started) {
            _uiState.update { current ->
              if (current.callState.pendingCallId != callId) current else {
                val updatedParticipants = current.callState.participants.map { p ->
                  if (p.isLocal) p.copy(isVideoActive = true) else p
                }
                current.copy(
                  callState = current.callState.copy(
                    isVideoActive = true,
                    isCameraEnabled = true,
                    participants = updatedParticipants,
                  )
                )
              }
            }
          }
        }
      }
      ensureAutoPairingForConversation(convId)
      if (isGroup && conv != null) {
        val remoteMembers = conv.members.filter { it.peerId.isNotBlank() && !it.peerId.equals(myId, ignoreCase = true) }
        remoteMembers.forEach { member ->
          sendCallInviteSignals(
            callId = callId,
            conversationId = convId,
            callerId = myId,
            callerName = myName,
            groupTitle = groupTitle,
            targetPeerId = member.peerId,
            isVideoCall = isVideo,
            isGroupCall = true,
            participants = initialRoster,
          )
        }
        if (remoteMembers.isEmpty() && (_uiState.value.isDataChannelOpen || _uiState.value.signaling.isWsConnected || wsTransport.isConnected)) {
          sendCallInviteSignals(
            callId = callId,
            conversationId = convId,
            callerId = myId,
            callerName = myName,
            groupTitle = groupTitle,
            targetPeerId = "",
            isVideoCall = isVideo,
            isGroupCall = true,
            participants = initialRoster,
          )
        }
      } else if (primaryPeerId.isNotBlank()) {
        sendCallInviteSignals(
          callId = callId,
          conversationId = convId,
          callerId = myId,
          callerName = myName,
          groupTitle = "",
          targetPeerId = primaryPeerId,
          isVideoCall = isVideo,
          isGroupCall = false,
        )
      }
    }

    appendSystemEvent(
      convId,
      if (isEnglish()) {
        if (isVideo) "Calling (video)... waiting for answer" else "Calling (voice)... waiting for answer"
      } else {
        if (isVideo) "جاري الاتصال (مكالمة فيديو)... في انتظار الرد" else "جاري الاتصال (مكالمة صوتية)... في انتظار الرد"
      },
    )
    startOutgoingCallTimeout(callId = callId, conversationId = convId)
  }

  private fun sendCallInviteSignals(
    callId: String,
    conversationId: String,
    callerId: String,
    callerName: String,
    groupTitle: String,
    targetPeerId: String,
    isVideoCall: Boolean,
    isGroupCall: Boolean = false,
    participants: List<CallRosterMember> = emptyList(),
  ) {
    val cleanTarget = targetPeerId.trim()
    if (!isGroupCall && cleanTarget.isBlank()) {
      return
    }
    if (cleanTarget.isNotBlank() && webRtcEngine.isPeerDataChannelOpen(cleanTarget)) {
      webRtcEngine.sendCallInvite(
        callId = callId,
        conversationId = conversationId,
        callerId = callerId,
        callerName = callerName,
        groupTitle = groupTitle,
        isVideoCall = isVideoCall,
        targetPeerKey = cleanTarget,
        participants = participants,
        allowBroadcast = false,
      )
    } else if (isGroupCall && cleanTarget.isBlank()) {
      webRtcEngine.sendCallInvite(
        callId = callId,
        conversationId = conversationId,
        callerId = callerId,
        callerName = callerName,
        groupTitle = groupTitle,
        isVideoCall = isVideoCall,
        targetPeerKey = null,
        participants = participants,
        allowBroadcast = true,
      )
    }
    if (!wsTransport.isConnected && cleanTarget.isNotBlank()) {
      val lanPeer = _uiState.value.lanDiscoveredPeers.firstOrNull {
        it.peerId.equals(cleanTarget, ignoreCase = true)
      } ?: _uiState.value.contacts.firstOrNull {
        it.peerId.equals(cleanTarget, ignoreCase = true) && !it.lastKnownLanIp.isNullOrBlank()
      }
      val ip = lanPeer?.lastKnownLanIp
      if (!ip.isNullOrBlank()) {
        wsTransport.connect("ws://$ip:${lanPeer.lanWsPort}")
      }
    }
    val stateSnapshot = _uiState.value
    val wsEndpointActive = wsTransport.isConnected || stateSnapshot.signaling.isWsConnected || !wsTransport.currentEndpoint().isNullOrBlank()
    val pubKey = meshTargetPublicKeys[cleanTarget].orEmpty()
    engineScope.launch(Dispatchers.IO) {
      if (wsEndpointActive) {
        wsTransport.sendCallControl(
          type = "call_invite",
          callId = callId,
          peerName = callerName,
          fromPeerId = callerId,
          targetPeerId = cleanTarget,
          conversationId = conversationId,
          groupTitle = groupTitle,
          isVideoCall = isVideoCall,
          participants = participants,
        )
      }
      if (localWsServer.hasConnectedClients()) {
        localWsServer.sendCallControl(
          type = "call_invite",
          callId = callId,
          peerName = callerName,
          fromPeerId = callerId,
          targetPeerId = cleanTarget,
          conversationId = conversationId,
          groupTitle = groupTitle,
          isVideoCall = isVideoCall,
          participants = participants,
        )
      }
      if (cleanTarget.isNotBlank() && meshSignaling.hasAnyConnectedRelay()) {
        meshSignaling.sendCallInvite(
          targetPeerId = cleanTarget,
          targetPublicKey = pubKey,
          callId = callId,
          isVideoCall = isVideoCall,
          conversationId = conversationId,
          groupTitle = groupTitle,
          participants = participants,
        )
      }
    }
  }

  private fun sendCallAcceptSignals(
    callId: String,
    conversationId: String,
    targetPeerId: String,
    isVideoCall: Boolean,
  ) {
    val state = _uiState.value
    val specificSlotKey = targetPeerId.takeIf { it.isNotBlank() && webRtcEngine.isPeerDataChannelOpen(it) }
    webRtcEngine.sendCallAccept(
      callId = callId,
      conversationId = conversationId,
      isVideoCall = isVideoCall,
      targetPeerKey = specificSlotKey,
    )
    val pubKey = meshTargetPublicKeys[targetPeerId].orEmpty()
    engineScope.launch(Dispatchers.IO) {
      if (wsTransport.isConnected || state.signaling.isWsConnected || !wsTransport.currentEndpoint().isNullOrBlank()) {
        wsTransport.sendCallControl(
          type = "call_accept",
          callId = callId,
          peerName = state.displayName,
          fromPeerId = state.myPeerId,
          targetPeerId = targetPeerId,
          conversationId = conversationId,
          isVideoCall = isVideoCall,
        )
      }
      if (localWsServer.hasConnectedClients()) {
        localWsServer.sendCallControl(
          type = "call_accept",
          callId = callId,
          peerName = state.displayName,
          fromPeerId = state.myPeerId,
          targetPeerId = targetPeerId,
          conversationId = conversationId,
          isVideoCall = isVideoCall,
        )
      }
      if (targetPeerId.isNotBlank() && meshSignaling.hasAnyConnectedRelay()) {
        meshSignaling.sendCallAccept(
          targetPeerId = targetPeerId,
          targetPublicKey = pubKey,
          callId = callId,
          isVideoCall = isVideoCall,
          conversationId = conversationId,
        )
      }
    }
  }

  private fun sendCallDeclineSignals(
    callId: String,
    conversationId: String,
    targetPeerId: String,
    reason: String,
  ) {
    val state = _uiState.value
    val specificSlotKey = targetPeerId.takeIf { it.isNotBlank() && webRtcEngine.isPeerDataChannelOpen(it) }
    webRtcEngine.sendCallDecline(
      callId = callId,
      conversationId = conversationId,
      reason = reason,
      targetPeerKey = specificSlotKey,
    )
    val pubKey = meshTargetPublicKeys[targetPeerId].orEmpty()
    engineScope.launch(Dispatchers.IO) {
      if (wsTransport.isConnected || state.signaling.isWsConnected || !wsTransport.currentEndpoint().isNullOrBlank()) {
        wsTransport.sendCallControl(
          type = "call_decline",
          callId = callId,
          peerName = state.displayName,
          fromPeerId = state.myPeerId,
          targetPeerId = targetPeerId,
          conversationId = conversationId,
          reason = reason,
        )
      }
      if (localWsServer.hasConnectedClients()) {
        localWsServer.sendCallControl(
          type = "call_decline",
          callId = callId,
          peerName = state.displayName,
          fromPeerId = state.myPeerId,
          targetPeerId = targetPeerId,
          conversationId = conversationId,
          reason = reason,
        )
      }
      if (targetPeerId.isNotBlank() && meshSignaling.hasAnyConnectedRelay()) {
        meshSignaling.sendCallDeclined(
          targetPeerId = targetPeerId,
          targetPublicKey = pubKey,
          callId = callId,
          reason = reason,
          conversationId = conversationId,
        )
      }
    }
  }

  private fun sendCallCancelSignals(
    callId: String,
    conversationId: String,
    targetPeerId: String,
    reason: String,
  ) {
    val state = _uiState.value
    val specificSlotKey = targetPeerId.takeIf { it.isNotBlank() && webRtcEngine.isPeerDataChannelOpen(it) }
    webRtcEngine.sendCallCancel(
      callId = callId,
      conversationId = conversationId,
      reason = reason,
      targetPeerKey = specificSlotKey,
    )
    val pubKey = meshTargetPublicKeys[targetPeerId].orEmpty()
    engineScope.launch(Dispatchers.IO) {
      if (wsTransport.isConnected || state.signaling.isWsConnected || !wsTransport.currentEndpoint().isNullOrBlank()) {
        wsTransport.sendCallControl(
          type = "call_cancel",
          callId = callId,
          peerName = state.displayName,
          fromPeerId = state.myPeerId,
          targetPeerId = targetPeerId,
          conversationId = conversationId,
          reason = reason,
        )
      }
      if (localWsServer.hasConnectedClients()) {
        localWsServer.sendCallControl(
          type = "call_cancel",
          callId = callId,
          peerName = state.displayName,
          fromPeerId = state.myPeerId,
          targetPeerId = targetPeerId,
          conversationId = conversationId,
          reason = reason,
        )
      }
      if (targetPeerId.isNotBlank() && meshSignaling.hasAnyConnectedRelay()) {
        meshSignaling.sendCallCancelled(
          targetPeerId = targetPeerId,
          targetPublicKey = pubKey,
          callId = callId,
          reason = reason,
          conversationId = conversationId,
        )
      }
    }
  }

  private fun sendCallRosterSignals(
    callId: String,
    conversationId: String,
    groupTitle: String,
    isVideoCall: Boolean,
    participants: List<CallRosterMember>,
    explicitTargets: List<String> = emptyList(),
  ) {
    if (participants.isEmpty()) return
    val state = _uiState.value
    val myId = state.myPeerId
    val targets = (explicitTargets + participants.map { it.peerId })
      .map { it.trim() }
      .filter { it.isNotBlank() && !it.equals(myId, ignoreCase = true) && it != WebRtcEngine.DEFAULT_PEER_KEY }
      .distinctBy { it.lowercase() }

    if (targets.isEmpty()) {
      if (webRtcEngine.activePeerCount() > 0) {
        webRtcEngine.sendCallRoster(
          callId = callId,
          conversationId = conversationId,
          fromPeerId = myId,
          peerName = state.displayName,
          groupTitle = groupTitle,
          isVideoCall = isVideoCall,
          participants = participants,
          targetPeerKey = null,
        )
      }
      return
    }

    val pubKeysSnapshot = targets.associateWith { targetId ->
      meshTargetPublicKeys[targetId]
        ?: state.contacts.firstOrNull { it.peerId.equals(targetId, ignoreCase = true) }?.publicKeyBase64.orEmpty()
    }
    targets.forEach { targetId ->
      if (webRtcEngine.isPeerDataChannelOpen(targetId)) {
        webRtcEngine.sendCallRoster(
          callId = callId,
          conversationId = conversationId,
          fromPeerId = myId,
          peerName = state.displayName,
          groupTitle = groupTitle,
          isVideoCall = isVideoCall,
          participants = participants,
          targetPeerKey = targetId,
        )
      }
    }
    engineScope.launch(Dispatchers.IO) {
      targets.forEach { targetId ->
        if (wsTransport.isConnected || state.signaling.isWsConnected || !wsTransport.currentEndpoint().isNullOrBlank()) {
          wsTransport.sendCallControl(
            type = "call_roster",
            callId = callId,
            peerName = state.displayName,
            fromPeerId = myId,
            targetPeerId = targetId,
            conversationId = conversationId,
            groupTitle = groupTitle,
            isVideoCall = isVideoCall,
            participants = participants,
          )
        }
        if (localWsServer.hasConnectedClients()) {
          localWsServer.sendCallControl(
            type = "call_roster",
            callId = callId,
            peerName = state.displayName,
            fromPeerId = myId,
            targetPeerId = targetId,
            conversationId = conversationId,
            groupTitle = groupTitle,
            isVideoCall = isVideoCall,
            participants = participants,
          )
        }
        if (meshSignaling.hasAnyConnectedRelay()) {
          meshSignaling.sendCallRoster(
            targetPeerId = targetId,
            targetPublicKey = pubKeysSnapshot[targetId].orEmpty(),
            callId = callId,
            conversationId = conversationId,
            groupTitle = groupTitle,
            isVideoCall = isVideoCall,
            participants = participants,
          )
        }
      }
    }
  }

  private fun handleIncomingCallInvite(
    callId: String,
    fromPeerId: String,
    callerName: String,
    fromPublicKey: String,
    conversationId: String,
    groupTitle: String,
    isVideoCall: Boolean,
    wasEncrypted: Boolean = false,
    targetPeerId: String = "",
    rosterParticipants: List<CallRosterMember> = emptyList(),
  ) {
    val state = _uiState.value
    val myId = state.myPeerId.trim()
    if (targetPeerId.isNotBlank() && myId.isNotBlank() && !targetPeerId.equals(myId, ignoreCase = true)) {
      return
    }
    if (fromPeerId.isNotBlank() && myId.isNotBlank() && fromPeerId.equals(myId, ignoreCase = true)) {
      return
    }

    val isBlocked = fromPeerId.isNotBlank() &&
      state.blockedPeers.any { it.peerId.equals(fromPeerId, ignoreCase = true) }
    if (isBlocked) {
      sendCallDeclineSignals(callId, conversationId, fromPeerId, reason = "blocked")
      return
    }
    val isAuthorized = fromPeerId.isBlank() ||
      fromPeerId == WebRtcEngine.DEFAULT_PEER_KEY ||
      state.contacts.any { it.peerId.equals(fromPeerId, ignoreCase = true) && it.isTrusted }
    if (state.strictAuthorizedOnly && !isAuthorized) {
      sendCallDeclineSignals(callId, conversationId, fromPeerId, reason = "unauthorized")
      setStatusBanner(
        if (isEnglish()) "Blocked call from unauthorized ID: ${DecentralizedIdentityCrypto.shortPeerId(fromPeerId)}"
        else "تم حجب مكالمة واردة من معرّف غير مصرح به: ${DecentralizedIdentityCrypto.shortPeerId(fromPeerId)}"
      )
      return
    }

    if (fromPublicKey.isNotBlank() && fromPeerId.isNotBlank()) {
      meshTargetPublicKeys[fromPeerId] = fromPublicKey
    }
    rosterParticipants.forEach { member ->
      if (member.publicKey.isNotBlank() && !member.peerId.equals(myId, ignoreCase = true)) {
        meshTargetPublicKeys[member.peerId] = member.publicKey
      }
    }

    if (callId.isNotBlank()) {
      if (state.incomingCallPrompt?.callId == callId || state.callState.pendingCallId == callId) {
        return
      }
      if (!inFlightInviteCallIds.add(callId)) {
        return
      }
    }

    engineScope.launch(Dispatchers.IO) {
      try {
        val cleanPeer = fromPeerId.trim()
        val normalizedPeer = normalizeDirectPeerId(cleanPeer)
        val roomConv = when {
          normalizedPeer.isNotBlank() && !normalizedPeer.equals(WebRtcEngine.DEFAULT_PEER_KEY, ignoreCase = true) ->
            conversationRepo.findDirectConversationByPeerId(normalizedPeer)
          conversationId.isNotBlank() -> conversationRepo.findById(conversationId)
          else -> null
        }

        val latestState = _uiState.value
        val memDirectConv = latestState.conversations.firstOrNull {
          it.type == ConversationType.DIRECT &&
            normalizedPeer.isNotBlank() &&
            normalizeDirectPeerId(it.peerId).equals(normalizedPeer, ignoreCase = true)
        }
        val memTargetConv = conversationId.takeIf { it.isNotBlank() }?.let { id ->
          latestState.conversations.firstOrNull { it.id == id }
        }
        val roomSavedTitle = roomConv?.takeIf { it.type == ConversationType.DIRECT }?.title
          ?: memDirectConv?.title
          ?: memTargetConv?.takeIf { it.type == ConversationType.DIRECT }?.title
        val contactSavedName = latestState.contacts.firstOrNull {
          it.peerId.equals(cleanPeer, ignoreCase = true)
        }?.displayName

        val resolvedCallerName = CallerDisplayNameResolver.selectBestCallerName(
          roomSavedTitle = roomSavedTitle,
          contactSavedName = contactSavedName,
          signalingCallerName = callerName,
          peerId = cleanPeer,
        )

        if (cleanPeer.isNotBlank() && cleanPeer != WebRtcEngine.DEFAULT_PEER_KEY) {
          upsertContactImmediateAndPersist(
            peer = DecentralizedPeer(
              peerId = cleanPeer,
              displayName = resolvedCallerName,
              publicKeyBase64 = fromPublicKey,
              isTrusted = true,
              presence = PresenceStatus.ONLINE,
            ),
            isAutoAdd = true,
          )
        }

        val resolvedConvId = conversationId.takeIf { it.isNotBlank() }
          ?: if (cleanPeer.isNotBlank() && cleanPeer != WebRtcEngine.DEFAULT_PEER_KEY) {
            ensureDirectConversationInDb(cleanPeer, resolvedCallerName, PresenceStatus.ONLINE)
          } else {
            latestState.activeConversationId.orEmpty()
          }
        if (cleanPeer.isNotBlank() && resolvedConvId.isNotBlank()) {
          peerOfferConversationMap[cleanPeer] = resolvedConvId
        }

        val postLookupState = _uiState.value
        if (callId.isNotBlank() &&
          (postLookupState.incomingCallPrompt?.callId == callId || postLookupState.callState.pendingCallId == callId)
        ) {
          return@launch
        }

        if (postLookupState.callState.lifecycleState != CallLifecycleState.IDLE) {
          sendCallDeclineSignals(callId, resolvedConvId, cleanPeer, reason = "busy")
          if (resolvedConvId.isNotBlank()) {
            appendSystemEvent(
              resolvedConvId,
              if (isEnglish()) "Missed call while busy from «$resolvedCallerName»" else "مكالمة فائتة أثناء الانشغال من «$resolvedCallerName»",
            )
          }
          return@launch
        }

        mediaActivationJob?.cancel()
        mediaActivationJob = null
        val hasExternalSignaling = meshSignaling.hasAnyConnectedRelay() ||
          wsTransport.isConnected ||
          localWsServer.hasConnectedClients() ||
          (cleanPeer.isNotBlank() && postLookupState.lanDiscoveredPeers.any { it.peerId.equals(cleanPeer, ignoreCase = true) })
        val dcOpenForCaller = cleanPeer.isNotBlank() && webRtcEngine.isPeerDataChannelOpen(cleanPeer)
        if (hasExternalSignaling || !dcOpenForCaller) {
          webRtcEngine.resetForNewCall(
            peerKey = cleanPeer.takeIf { it.isNotBlank() && it != WebRtcEngine.DEFAULT_PEER_KEY },
            forIncomingRing = true,
          )
        } else {
          webRtcEngine.resetUnhealthyPeerSessions()
          webRtcEngine.stopVideo()
          webRtcEngine.stopAudio(resetRouting = false)
          webRtcEngine.prepareAudioForRinging()
        }

        val conv = _uiState.value.conversations.firstOrNull { it.id == resolvedConvId } ?: roomConv
        val resolvedGroupTitle = groupTitle.ifBlank {
          if (conv?.type == ConversationType.SWARM_GROUP) conv.title else ""
        }
        val resolvedCallId = callId.ifBlank { UUID.randomUUID().toString() }
        if (rosterParticipants.isNotEmpty()) {
          pendingCallRosters[resolvedCallId] = rosterParticipants
        }
        val isGroup = resolvedGroupTitle.isNotBlank() ||
          conv?.type == ConversationType.SWARM_GROUP ||
          rosterParticipants.size > 2

        val prompt = IncomingCallPrompt(
          requestId = "call_$resolvedCallId",
          callId = resolvedCallId,
          peerId = cleanPeer,
          callerName = resolvedCallerName,
          groupTitle = resolvedGroupTitle,
          isVideoCall = isVideoCall,
          offerSdp = "",
          conversationId = resolvedConvId,
          isEncrypted = wasEncrypted,
        )

        _uiState.update { current ->
          current.copy(
            incomingCallPrompt = prompt,
            callState = current.callState.copy(
              lifecycleState = CallLifecycleState.RINGING,
              isInCall = false,
              pendingCallId = resolvedCallId,
              requestedVideoCall = isVideoCall,
              remotePeerId = cleanPeer,
              remotePeerName = resolvedCallerName,
              activeCallConversationId = resolvedConvId,
              isGroupCall = isGroup,
              groupTitle = resolvedGroupTitle,
            ),
          )
        }

        addTelecomIncomingCall(
          callId = resolvedCallId,
          peerId = cleanPeer,
          callerName = resolvedCallerName,
          conversationId = resolvedConvId,
          isVideo = isVideoCall,
        )

        notificationAdapter.startIncomingCallAlert(
          callerName = resolvedCallerName,
          groupTitle = resolvedGroupTitle,
          isVideoCall = isVideoCall,
          settings = _uiState.value.notificationSettings,
          conversationId = resolvedConvId,
          callId = resolvedCallId,
          launchFullScreenIfBackground = !isAppInForeground,
          language = _uiState.value.appLanguage,
          peerId = cleanPeer,
        )
        startIncomingRingingTimeout(
          callId = resolvedCallId,
          conversationId = resolvedConvId,
          callerName = resolvedCallerName,
        )
      } finally {
        if (callId.isNotBlank()) {
          inFlightInviteCallIds.remove(callId)
        }
      }
    }
  }

  private fun handleRemoteCallRoster(
    callId: String,
    fromPeerId: String,
    fromName: String,
    conversationId: String,
    groupTitle: String,
    isVideoCall: Boolean,
    roster: List<CallRosterMember>,
  ) {
    if (roster.isEmpty()) return
    val state = _uiState.value
    val myId = state.myPeerId.trim()
    roster.forEach { member ->
      if (member.publicKey.isNotBlank() && !member.peerId.equals(myId, ignoreCase = true)) {
        meshTargetPublicKeys[member.peerId] = member.publicKey
      }
      if (!member.peerId.equals(myId, ignoreCase = true) && member.peerId != WebRtcEngine.DEFAULT_PEER_KEY) {
        val convRef = state.callState.activeCallConversationId.ifBlank { conversationId }
        if (convRef.isNotBlank()) {
          peerOfferConversationMap[member.peerId] = convRef
        }
      }
    }
    val call = state.callState
    if (callId.isNotBlank()) {
      pendingCallRosters[callId] = roster
    }
    val matchesPrompt = state.incomingCallPrompt != null &&
      (callId.isBlank() || state.incomingCallPrompt.callId == callId)
    val matchesActiveCall = call.lifecycleState != CallLifecycleState.IDLE &&
      (callId.isBlank() || call.pendingCallId.isBlank() || call.pendingCallId == callId)

    if (!matchesPrompt && !matchesActiveCall) return

    if (matchesActiveCall) {
      val resolvedGroupTitle = call.groupTitle.ifBlank { groupTitle }
      _uiState.update { current ->
        val merged = mergeRosterIntoParticipants(
          base = current.callState.participants,
          roster = roster,
          callerPeerId = fromPeerId,
          callerName = fromName,
          videoActive = isVideoCall || current.callState.requestedVideoCall || current.callState.isVideoActive,
        )
        current.copy(
          callState = current.callState.copy(
            isGroupCall = current.callState.isGroupCall || merged.size > 2 || resolvedGroupTitle.isNotBlank(),
            groupTitle = resolvedGroupTitle,
            participants = merged,
          )
        )
      }
      if (call.lifecycleState == CallLifecycleState.CONNECTED) {
        val fullRoster = buildRosterFromCurrentCall(includeLocalAsJoined = true)
        connectToGroupCallPeers(
          roster = fullRoster,
          conversationId = call.activeCallConversationId.ifBlank { conversationId },
        )
      }
    }
  }

  // ✅ FIX #4: المتصل يبدأ التفاوض
  private fun handleRemoteCallAccepted(
    callId: String,
    fromPeerId: String,
    fromName: String,
    conversationId: String,
    isVideoCall: Boolean,
  ) {
    val state = _uiState.value
    val call = state.callState
    if (call.lifecycleState != CallLifecycleState.CALLING && call.lifecycleState != CallLifecycleState.CONNECTED) {
      return
    }
    if (callId.isNotBlank() && call.pendingCallId.isNotBlank() && callId != call.pendingCallId) {
      return
    }

    callTimeoutJob?.cancel()
    callTimeoutJob = null

    val effectivePeerId = fromPeerId.ifBlank { call.remotePeerId.ifBlank { WebRtcEngine.DEFAULT_PEER_KEY } }
    acceptedCallPeers[effectivePeerId] = callId.ifBlank { call.pendingCallId }

    val convId = call.activeCallConversationId.ifBlank {
      conversationId.ifBlank { state.activeConversationId.orEmpty() }
    }
    val conv = state.conversations.firstOrNull { it.id == convId }
    val wantVideo = isVideoCall || call.requestedVideoCall || call.isVideoActive

    webRtcEngine.stopOutgoingRingbackTone()
    webRtcEngine.setCallMediaAllowed(true)

    val wasCalling = call.lifecycleState == CallLifecycleState.CALLING
    _uiState.update { current ->
      val hasTarget = current.callState.participants.any {
        it.peerId.equals(effectivePeerId, ignoreCase = true) || (!current.callState.isGroupCall && !it.isLocal)
      }
      val mapped = current.callState.participants.map { p ->
        if (p.peerId.equals(effectivePeerId, ignoreCase = true) || (!current.callState.isGroupCall && !p.isLocal)) {
          p.copy(
            peerId = if (p.peerId == WebRtcEngine.DEFAULT_PEER_KEY) effectivePeerId else p.peerId,
            displayName = fromName.ifBlank { p.displayName },
            isAudioActive = true,
            isVideoActive = wantVideo,
            connectionStatus = ConnectionStatus.CONNECTING,
          )
        } else p
      }
      val updatedParticipants = if (hasTarget || effectivePeerId == WebRtcEngine.DEFAULT_PEER_KEY) {
        mapped
      } else {
        mapped + CallParticipant(
          peerId = effectivePeerId,
          displayName = fromName.ifBlank { effectivePeerId.take(8) },
          isLocal = false,
          isAudioActive = true,
          isVideoActive = wantVideo,
          connectionStatus = ConnectionStatus.CONNECTING,
        )
      }
      current.copy(
        callState = current.callState.copy(
          lifecycleState = CallLifecycleState.CONNECTED,
          isInCall = true,
          isGroupCall = current.callState.isGroupCall || updatedParticipants.size > 2,
          statusText = "",
          remotePeerName = fromName.ifBlank { current.callState.remotePeerName },
          participants = updatedParticipants,
        )
      )
    }

    if (wasCalling) {
      isCurrentCallInitiator = true
      getTelecomConnection(callId.ifBlank { call.pendingCallId })?.markActiveFromEngine(preferSpeaker = wantVideo)
      mediaActivationJob?.cancel()
      mediaActivationJob = engineScope.launch(mediaDispatcher) {
        activateConnectedMedia(
          convId = convId,
          isVideo = wantVideo,
          targetPeerId = effectivePeerId,
          conv = conv,
          isInitiator = true,
        )
      }
      startCallTimerIfNeeded()
      if (convId.isNotBlank()) {
        val peerLabel = fromName.ifBlank { call.remotePeerName }
        appendSystemEvent(
          convId,
          if (isEnglish()) "«$peerLabel» answered — starting media" else "قبل «$peerLabel» المكالمة — جاري فتح الوسائط",
        )
      }
    } else {
      if (isCurrentCallInitiator || !webRtcEngine.hasSessionForPeer(effectivePeerId)) {
        if (!webRtcEngine.isPeerDataChannelOpen(effectivePeerId)) {
          webRtcEngine.createOffer(isRenegotiation = false, peerKey = effectivePeerId)
        } else {
          webRtcEngine.triggerAutoRenegotiationIfReady()
        }
      }
    }

    val updatedCall = _uiState.value.callState
    if (updatedCall.isGroupCall || updatedCall.participants.size > 2) {
      val roster = buildRosterFromCurrentCall(includeLocalAsJoined = true)
      sendCallRosterSignals(
        callId = callId.ifBlank { updatedCall.pendingCallId },
        conversationId = convId,
        groupTitle = updatedCall.groupTitle,
        isVideoCall = wantVideo,
        participants = roster,
        explicitTargets = roster.map { it.peerId },
      )
    }
  }

  private fun handleRemoteCallDeclined(
    callId: String,
    fromPeerId: String,
    fromName: String,
    reason: String,
    conversationId: String,
  ) {
    val state = _uiState.value
    val call = state.callState
    if (callId.isNotBlank() && call.pendingCallId.isNotBlank() && callId != call.pendingCallId) {
      return
    }
    if (call.lifecycleState == CallLifecycleState.IDLE) return

    val convId = call.activeCallConversationId.ifBlank {
      conversationId.ifBlank { state.activeConversationId.orEmpty() }
    }
    outgoingCallTargets.remove(fromPeerId)
    val shouldReset = !call.isGroupCall || (call.lifecycleState == CallLifecycleState.CALLING && outgoingCallTargets.isEmpty())
    if (shouldReset) {
      resetCallStateToIdle()
    }
    val displayName = fromName.ifBlank { call.remotePeerName.ifBlank { if (isEnglish()) "Peer" else "الطرف الآخر" } }
    val notice = if (isEnglish()) {
      when (reason) {
        "busy" -> "«$displayName» is busy on another call"
        "unauthorized" -> "«$displayName» rejected the call (Authorized Only)"
        else -> "«$displayName» declined the call"
      }
    } else {
      when (reason) {
        "busy" -> "«$displayName» مشغول بمكالمة أخرى"
        "unauthorized" -> "رفض «$displayName» المكالمة (وضع المصرح لهم فقط)"
        else -> "رفض «$displayName» المكالمة"
      }
    }
    if (convId.isNotBlank()) {
      appendSystemEvent(convId, notice)
    }
    setStatusBanner(notice)
  }

  private fun handleRemoteCallCancelled(
    callId: String,
    fromPeerId: String,
    fromName: String,
    reason: String,
    conversationId: String,
  ) {
    val state = _uiState.value
    val prompt = state.incomingCallPrompt
    val matchesPrompt = prompt != null && (callId.isBlank() || prompt.callId.isBlank() || prompt.callId == callId)
    val matchesPendingCall = callId.isNotBlank() && state.callState.pendingCallId == callId

    if (!matchesPrompt && !matchesPendingCall && state.callState.lifecycleState != CallLifecycleState.CONNECTED) {
      return
    }

    if (state.callState.isGroupCall && state.callState.lifecycleState == CallLifecycleState.CONNECTED) {
      if (callId.isNotBlank() && state.callState.pendingCallId.isNotBlank() && callId != state.callState.pendingCallId) {
        return
      }
      if (fromPeerId.isNotBlank() && fromPeerId != WebRtcEngine.DEFAULT_PEER_KEY) {
        webRtcEngine.resetPeerSession(fromPeerId)
        handleRemotePeerLeftGroupCall(fromPeerId, fromName)
      }
      return
    }

    val convId = prompt?.conversationId?.ifBlank { null }
      ?: state.callState.activeCallConversationId.ifBlank {
        conversationId.ifBlank { state.activeConversationId.orEmpty() }
      }
    val callerName = prompt?.callerName ?: fromName.ifBlank { if (isEnglish()) "Peer" else "الطرف الآخر" }

    resetCallStateToIdle()
    if (convId.isNotBlank()) {
      val msg = if (isEnglish()) {
        when (reason) {
          "timeout" -> "Missed call from «$callerName»"
          "ended" -> "Call ended by «$callerName»"
          else -> "«$callerName» cancelled the call"
        }
      } else {
        when (reason) {
          "timeout" -> "مكالمة فائتة من «$callerName»"
          "ended" -> "أنهى «$callerName» المكالمة"
          else -> "ألغى «$callerName» المكالمة"
        }
      }
      appendSystemEvent(convId, msg)
    }
  }

  private fun startOutgoingCallTimeout(callId: String, conversationId: String) {
    callTimeoutJob?.cancel()
    callTimeoutJob = engineScope.launch {
      delay(CALL_RING_TIMEOUT_MS)
      val current = _uiState.value.callState
      if (current.lifecycleState == CallLifecycleState.CALLING && current.pendingCallId == callId) {
        val targets = outgoingCallTargets.keys.toList().ifEmpty {
          listOf(current.remotePeerId)
        }
        targets.forEach { peerId ->
          sendCallCancelSignals(
            callId = callId,
            conversationId = conversationId,
            targetPeerId = if (peerId == WebRtcEngine.DEFAULT_PEER_KEY) "" else peerId,
            reason = "timeout",
          )
        }
        resetCallStateToIdle()
        if (conversationId.isNotBlank()) {
          appendSystemEvent(
            conversationId,
            if (isEnglish()) "No answer (missed call)" else "لم يتم الرد على المكالمة (انتهت المهلة - مكالمة فائتة)",
          )
        }
        setStatusBanner(if (isEnglish()) "No answer within 30 seconds" else "لم يتم الرد على المكالمة خلال 30 ثانية")
      }
    }
  }

  private fun startIncomingRingingTimeout(callId: String, conversationId: String, callerName: String) {
    ringingTimeoutJob?.cancel()
    ringingTimeoutJob = engineScope.launch {
      delay(INCOMING_RING_BACKUP_TIMEOUT_MS)
      val current = _uiState.value
      if (current.callState.lifecycleState == CallLifecycleState.RINGING &&
        current.incomingCallPrompt?.callId == callId
      ) {
        resetCallStateToIdle()
        if (conversationId.isNotBlank()) {
          appendSystemEvent(
            conversationId,
            if (isEnglish()) "Missed call from «$callerName»" else "مكالمة فائتة من «$callerName»",
          )
        }
      }
    }
  }

  private fun startIncomingCallConnectTimeout(
    callId: String,
    conversationId: String,
    remotePeerId: String,
  ) {
    incomingConnectTimeoutJob?.cancel()
    incomingConnectTimeoutJob = engineScope.launch {
      delay(INCOMING_CONNECT_TIMEOUT_MS)
      val current = _uiState.value.callState
      if (current.lifecycleState == CallLifecycleState.CONNECTED &&
        (callId.isBlank() || current.pendingCallId == callId) &&
        !webRtcEngine.isAnyPeerIceConnected()
      ) {
        val cleanTarget = if (remotePeerId == WebRtcEngine.DEFAULT_PEER_KEY) "" else remotePeerId
        if (cleanTarget.isNotBlank()) {
          sendCallCancelSignals(
            callId = current.pendingCallId,
            conversationId = conversationId,
            targetPeerId = cleanTarget,
            reason = "timeout",
          )
        }
        resetCallStateToIdle()
        val msg = if (isEnglish()) {
          "Call connection timed out (15s)"
        } else {
          "انتهت مهلة الاتصال (15 ثانية) ولم يكتمل ربط المكالمة"
        }
        if (conversationId.isNotBlank()) {
          appendSystemEvent(conversationId, msg)
        }
        setStatusBanner(msg)
      }
    }
  }

  // ✅ FIX #7: المستقبل لا يطلب تفاوضاً
  private fun activateConnectedMedia(
    convId: String,
    isVideo: Boolean,
    targetPeerId: String,
    conv: ConversationThread?,
    isInitiator: Boolean,
  ) {
    if (_uiState.value.callState.lifecycleState != CallLifecycleState.CONNECTED) return
    webRtcEngine.stopOutgoingRingbackTone()
    refreshMediaPermissions()
    val media = _uiState.value.mediaAccess
    webRtcEngine.setCallMediaAllowed(true)

    val speakerOn = if (isVideo) true else _uiState.value.callState.isSpeakerOn
    if (isVideo && !_uiState.value.callState.isSpeakerOn) {
      _uiState.update { state ->
        state.copy(callState = state.callState.copy(isSpeakerOn = true))
      }
    }
    var audioOk = false
    if (media.hasAudioPermission) {
      audioOk = webRtcEngine.startAudio(
        speakerOn = speakerOn,
        renegotiate = false,
      )
    } else {
      webRtcEngine.setSpeakerphoneOn(speakerOn)
      _uiState.update { state ->
        state.copy(
          mediaAccess = state.mediaAccess.copy(
            mediaNoticeArabic = if (isEnglish()) {
              "Grant microphone permission to enable call audio."
            } else {
              "يرجى منح إذن الميكروفون لتفعيل الصوت في المكالمة."
            }
          )
        )
      }
    }

    if (_uiState.value.callState.lifecycleState != CallLifecycleState.CONNECTED) {
      webRtcEngine.stopAudio()
      return
    }

    var videoOk = false
    if (isVideo) {
      if (!media.hasCameraPermission) {
        _uiState.update { state ->
          state.copy(
            mediaAccess = state.mediaAccess.copy(
              mediaNoticeArabic = if (isEnglish()) {
                "Grant camera permission to enable video. Audio continues."
              } else {
                "يلزم منح إذن الكاميرا لتفعيل الفيديو. الصوت والدردشة مستمران."
              }
            )
          )
        }
      } else if (!media.hasCameraHardware) {
        _uiState.update { state ->
          state.copy(
            mediaAccess = state.mediaAccess.copy(
              mediaNoticeArabic = if (isEnglish()) "No camera hardware found." else "لم يتم العثور على كاميرا متصلة بهذا الجهاز."
            )
          )
        }
      } else {
        videoOk = webRtcEngine.startVideo(
          renegotiate = false,
          quality = _uiState.value.currentVideoQuality,
        )
      }
    }

    if (_uiState.value.callState.lifecycleState != CallLifecycleState.CONNECTED) {
      webRtcEngine.stopVideo()
      webRtcEngine.stopAudio()
      return
    }

    _uiState.update { state ->
      val updatedParticipants = state.callState.participants.map { p ->
        if (p.isLocal) {
          p.copy(isAudioActive = audioOk, isVideoActive = videoOk, isMicMuted = !audioOk)
        } else p
      }
      state.copy(
        callState = state.callState.copy(
          lifecycleState = CallLifecycleState.CONNECTED,
          isInCall = true,
          isAudioActive = audioOk,
          isVideoActive = videoOk,
          isCameraEnabled = videoOk,
          isMicMuted = !audioOk,
          participants = updatedParticipants,
        )
      )
    }

    webRtcEngine.sendCallStateNotice(audioActive = audioOk, videoActive = videoOk)

    if (isInitiator) {
      val peerKey = targetPeerId.ifBlank { WebRtcEngine.DEFAULT_PEER_KEY }
      if (webRtcEngine.isPeerDataChannelOpen(peerKey) || _uiState.value.isDataChannelOpen) {
        webRtcEngine.triggerAutoRenegotiationIfReady()
      } else if (meshSignaling.hasAnyConnectedRelay() ||
        _uiState.value.signaling.isWsConnected ||
        wsTransport.isConnected ||
        localWsServer.hasConnectedClients()
      ) {
        if (peerKey != WebRtcEngine.DEFAULT_PEER_KEY) {
          peerOfferConversationMap[peerKey] = convId
        }
        webRtcEngine.createOffer(isRenegotiation = false, peerKey = peerKey)
      }
    } else {
      android.util.Log.d("KaibaEngine", "Receiver ready. Waiting for offer from caller.")
    }
  }

  // ✅ FIX #1: المتصل فقط يطلب التفاوض
  private fun activatePendingMediaAfterPermission() {
    val call = _uiState.value.callState
    if (call.lifecycleState != CallLifecycleState.CONNECTED) return
    mediaActivationJob?.cancel()
    mediaActivationJob = engineScope.launch(mediaDispatcher) {
      val currentCall = _uiState.value.callState
      if (currentCall.lifecycleState != CallLifecycleState.CONNECTED) return@launch
      webRtcEngine.setCallMediaAllowed(true)
      val media = _uiState.value.mediaAccess
      var changed = false
      var audioOk = currentCall.isAudioActive
      var videoOk = currentCall.isVideoActive
      if (media.hasAudioPermission && !currentCall.isAudioActive) {
        if (webRtcEngine.startAudio(speakerOn = currentCall.isSpeakerOn, renegotiate = false)) {
          audioOk = true
          changed = true
        }
      }
      if (_uiState.value.callState.lifecycleState != CallLifecycleState.CONNECTED) {
        webRtcEngine.stopAudio()
        return@launch
      }
      if (currentCall.requestedVideoCall && media.hasCameraPermission && media.hasCameraHardware && !currentCall.isVideoActive) {
        if (webRtcEngine.startVideo(renegotiate = false, quality = _uiState.value.currentVideoQuality)) {
          videoOk = true
          changed = true
        }
      }
      if (_uiState.value.callState.lifecycleState != CallLifecycleState.CONNECTED) {
        webRtcEngine.stopVideo()
        webRtcEngine.stopAudio()
        return@launch
      }
      if (changed) {
        _uiState.update { state ->
          val updatedParticipants = state.callState.participants.map { p ->
            if (p.isLocal) p.copy(isAudioActive = audioOk, isVideoActive = videoOk, isMicMuted = !audioOk) else p
          }
          state.copy(
            callState = state.callState.copy(
              isAudioActive = audioOk,
              isVideoActive = videoOk,
              isCameraEnabled = videoOk,
              isMicMuted = !audioOk,
              participants = updatedParticipants,
            )
          )
        }
        if (isCurrentCallInitiator) {
          webRtcEngine.triggerAutoRenegotiationIfReady()
        }
        webRtcEngine.sendCallStateNotice(audioActive = audioOk, videoActive = videoOk)
      }
    }
  }

  // ✅ FIX #3: إعادة تصفير المتغير عند إنهاء المكالمة
  private fun resetCallStateToIdle(disconnectCauseCode: Int = DisconnectCause.LOCAL) {
    disconnectTelecomConnections(disconnectCauseCode)
    mediaActivationJob?.cancel()
    mediaActivationJob = null
    callTimeoutJob?.cancel()
    callTimeoutJob = null
    ringingTimeoutJob?.cancel()
    ringingTimeoutJob = null
    incomingConnectTimeoutJob?.cancel()
    incomingConnectTimeoutJob = null
    groupCallNoticeJob?.cancel()
    groupCallNoticeJob = null
    notificationAdapter.stopIncomingCallAlert()
    webRtcEngine.stopOutgoingRingbackTone()
    stopCallTimer()
    acceptedCallPeers.clear()
    outgoingCallTargets.clear()
    pendingCallRosters.clear()
    isCurrentCallInitiator = false
    _uiState.update { state ->
      state.copy(
        currentVideoQuality = VideoQuality.AUTO,
        callState = CallState(
          lifecycleState = CallLifecycleState.IDLE,
          remotePeerName = state.callState.remotePeerName,
          remotePeerId = state.callState.remotePeerId,
          activeCallConversationId = state.callState.activeCallConversationId,
        ),
        incomingCallPrompt = null,
      )
    }
    webRtcEngine.enforceSpeakerMode(force = true)
    engineScope.launch(mediaDispatcher) {
      webRtcEngine.stopVideo()
      webRtcEngine.stopAudio()
      webRtcEngine.setCallMediaAllowed(false)
      webRtcEngine.resetAudioRouting()
      webRtcEngine.resetConnection()
      webRtcEngine.forceReleaseAudio()
      webRtcEngine.forceDestroyAudioSession()
      webRtcEngine.enforceSpeakerMode(force = true)
      evaluateBackgroundPowerState()
    }
    engineScope.launch {
      delay(1_000L)
      if (!isCallInProgress() && !webRtcEngine.isCallActive) {
        webRtcEngine.enforceSpeakerMode()
      }
      evaluateBackgroundPowerState()
    }
  }

  private fun forceResetAudioToNormal() {
    webRtcEngine.enforceSpeakerMode(force = true)
  }

  fun releaseAudioIfIdle() {
    val state = _uiState.value
    if (!state.callState.isInCall && state.incomingCallPrompt == null) {
      engineScope.launch(mediaDispatcher) {
        if (!webRtcEngine.isCallMediaActive()) {
          webRtcEngine.forceReleaseAudio()
        }
      }
    }
  }

  // ===================== In-Call Controls & Participant Actions =====================

  fun selectActiveSpeaker(peerId: String) {
    _uiState.update { state ->
      state.copy(callState = state.callState.copy(activeSpeakerId = peerId))
    }
  }

  fun endCall() {
    val state = _uiState.value
    val call = state.callState
    if (call.lifecycleState == CallLifecycleState.RINGING && state.incomingCallPrompt != null) {
      declineIncomingCall()
      return
    }
    val convId = call.activeCallConversationId.ifBlank { state.activeConversationId.orEmpty() }
    when (call.lifecycleState) {
      CallLifecycleState.CALLING -> {
        val targets = outgoingCallTargets.keys.toList().ifEmpty { listOf(call.remotePeerId) }
        targets.forEach { targetId ->
          sendCallCancelSignals(
            callId = call.pendingCallId,
            conversationId = convId,
            targetPeerId = if (targetId == WebRtcEngine.DEFAULT_PEER_KEY) "" else targetId,
            reason = "cancelled",
          )
        }
        resetCallStateToIdle()
        if (convId.isNotBlank()) {
          appendSystemEvent(convId, if (isEnglish()) "Call cancelled" else "تم إلغاء المكالمة")
        }
      }
      CallLifecycleState.CONNECTED -> {
        val duration = call.callDurationSeconds
        if (call.isGroupCall) {
          val targets = (
            call.participants
              .filter { !it.isLocal && it.peerId.isNotBlank() && it.peerId != WebRtcEngine.DEFAULT_PEER_KEY }
              .map { it.peerId } +
              webRtcEngine.openPeerKeys()
            ).distinctBy { it.lowercase() }
          targets.forEach { targetKey ->
            webRtcEngine.sendPeerLeftGroupCall(targetKey)
          }
          resetCallStateToIdle()
          if (convId.isNotBlank()) {
            appendSystemEvent(
              convId,
              if (isEnglish()) "Left group call (${duration}s)" else "غادرت المكالمة الجماعية (${duration} ث)",
            )
          }
        } else {
          webRtcEngine.sendCallStateNotice(audioActive = false, videoActive = false)
          val targets = call.participants
            .filter { !it.isLocal && it.peerId.isNotBlank() }
            .map { it.peerId }
            .ifEmpty { listOf(call.remotePeerId) }
          targets.distinct().forEach { targetId ->
            sendCallCancelSignals(
              callId = call.pendingCallId,
              conversationId = convId,
              targetPeerId = if (targetId == WebRtcEngine.DEFAULT_PEER_KEY) "" else targetId,
              reason = "ended",
            )
          }
          resetCallStateToIdle()
          if (convId.isNotBlank()) {
            appendSystemEvent(
              convId,
              if (isEnglish()) "Call ended (${duration}s)" else "انتهت المكالمة (${duration} ث)",
            )
          }
        }
      }
      else -> {
        resetCallStateToIdle()
      }
    }
    forceDisconnectAllTelecomConnections(DisconnectCause.LOCAL)
    clearAllCallNotificationsAndOverlays()
    webRtcEngine.enforceSpeakerMode(force = true)
  }

  private fun handleRemotePeerLeftGroupCall(peerKey: String, explicitName: String = "") {
    val cleanPeerKey = peerKey.trim()
    if (cleanPeerKey.isBlank()) return
    val currentState = _uiState.value
    val currentCall = currentState.callState
    if (currentCall.lifecycleState == CallLifecycleState.IDLE) return
    if (!currentCall.isGroupCall && currentCall.participants.size <= 2) return

    val leavingParticipant = currentCall.participants.firstOrNull {
      !it.isLocal && it.peerId.equals(cleanPeerKey, ignoreCase = true)
    }
    val peerName = explicitName.trim().ifBlank {
      leavingParticipant?.displayName?.trim().orEmpty().ifBlank {
        currentState.contacts.firstOrNull { it.peerId.equals(cleanPeerKey, ignoreCase = true) }?.displayName.orEmpty()
      }
    }.ifBlank {
      if (isEnglish()) "Participant" else "أحد المشاركين"
    }

    val noticeText = if (isEnglish()) {
      "$peerName left the call"
    } else {
      "غادر $peerName المكالمة"
    }

    acceptedCallPeers.keys
      .filter { it.equals(cleanPeerKey, ignoreCase = true) }
      .forEach { acceptedCallPeers.remove(it) }
    outgoingCallTargets.keys
      .filter { it.equals(cleanPeerKey, ignoreCase = true) }
      .forEach { outgoingCallTargets.remove(it) }
    val activeCallId = currentCall.pendingCallId
    if (activeCallId.isNotBlank()) {
      val roster = pendingCallRosters[activeCallId]
      if (roster != null) {
        pendingCallRosters[activeCallId] = roster.filterNot { it.peerId.equals(cleanPeerKey, ignoreCase = true) }
      }
    }

    _uiState.update { state ->
      val call = state.callState
      val remaining = call.participants.filterNot { !it.isLocal && it.peerId.equals(cleanPeerKey, ignoreCase = true) }
      val nextActiveSpeaker = if (call.activeSpeakerId.equals(cleanPeerKey, ignoreCase = true)) {
        remaining.firstOrNull { !it.isLocal }?.peerId ?: remaining.firstOrNull()?.peerId.orEmpty()
      } else {
        call.activeSpeakerId
      }
      val nextRemoteName = if (call.remotePeerId.equals(cleanPeerKey, ignoreCase = true)) {
        remaining.firstOrNull { !it.isLocal }?.displayName ?: call.groupTitle.ifBlank { call.remotePeerName }
      } else {
        call.remotePeerName
      }
      val nextRemoteId = if (call.remotePeerId.equals(cleanPeerKey, ignoreCase = true)) {
        remaining.firstOrNull { !it.isLocal }?.peerId.orEmpty()
      } else {
        call.remotePeerId
      }
      state.copy(
        callState = call.copy(
          participants = remaining,
          activeSpeakerId = nextActiveSpeaker,
          remotePeerName = nextRemoteName,
          remotePeerId = nextRemoteId,
          groupCallNotice = noticeText,
        )
      )
    }

    groupCallNoticeJob?.cancel()
    groupCallNoticeJob = engineScope.launch {
      delay(4500L)
      _uiState.update { state ->
        if (state.callState.groupCallNotice == noticeText) {
          state.copy(callState = state.callState.copy(groupCallNotice = null))
        } else {
          state
        }
      }
    }

    val convId = currentCall.activeCallConversationId.ifBlank { currentState.activeConversationId.orEmpty() }
    if (convId.isNotBlank()) {
      appendSystemEvent(convId, noticeText)
    }
  }

  fun toggleMicMute() {
    val state = _uiState.value
    val call = state.callState
    val nextMuted = !call.isMicMuted
    _uiState.update { current ->
      val updatedParticipants = current.callState.participants.map { p ->
        if (p.isLocal) {
          p.copy(isMicMuted = nextMuted, isAudioActive = !nextMuted && current.callState.isAudioActive)
        } else p
      }
      current.copy(
        callState = current.callState.copy(
          isMicMuted = nextMuted,
          participants = updatedParticipants,
        )
      )
    }
    engineScope.launch(mediaDispatcher) {
      val latestCallState = _uiState.value.callState
      var audioActiveNow = latestCallState.isAudioActive
      if (!nextMuted &&
        !audioActiveNow &&
        latestCallState.lifecycleState == CallLifecycleState.CONNECTED &&
        _uiState.value.mediaAccess.hasAudioPermission
      ) {
        audioActiveNow = webRtcEngine.startAudio(
          speakerOn = latestCallState.isSpeakerOn,
          renegotiate = true,
        )
      }
      webRtcEngine.setMicMuted(nextMuted)
      _uiState.update { current ->
        val updatedParticipants = current.callState.participants.map { p ->
          if (p.isLocal) {
            p.copy(isMicMuted = nextMuted, isAudioActive = !nextMuted && audioActiveNow)
          } else p
        }
        current.copy(
          callState = current.callState.copy(
            isMicMuted = nextMuted,
            isAudioActive = audioActiveNow,
            participants = updatedParticipants,
          )
        )
      }
      val latestCall = _uiState.value.callState
      webRtcEngine.sendCallStateNotice(
        audioActive = !nextMuted,
        videoActive = latestCall.isVideoActive && latestCall.isCameraEnabled,
      )
    }
  }

  fun toggleSpeakerphone() {
    val nextSpeaker = !_uiState.value.callState.isSpeakerOn
    _uiState.update { state ->
      state.copy(callState = state.callState.copy(isSpeakerOn = nextSpeaker))
    }
    getTelecomConnection(_uiState.value.callState.pendingCallId)?.updateAudioRoute(nextSpeaker)
    if (_uiState.value.callState.lifecycleState == CallLifecycleState.CONNECTED) {
      engineScope.launch(mediaDispatcher) {
        webRtcEngine.setSpeakerphoneOn(nextSpeaker)
      }
    }
  }

  fun toggleCameraEnabled() {
    val call = _uiState.value.callState
    val wantEnable = !(call.isCameraEnabled && call.isVideoActive)
    if (wantEnable) {
      refreshMediaPermissions()
      val media = _uiState.value.mediaAccess
      if (!media.hasCameraPermission) {
        _uiState.update { state ->
          state.copy(
            callState = state.callState.copy(requestedVideoCall = true),
            mediaAccess = state.mediaAccess.copy(
              mediaNoticeArabic = if (isEnglish()) {
                "Grant camera permission to enable video."
              } else {
                "يرجى منح إذن الكاميرا لتشغيل الفيديو أثناء المكالمة."
              }
            ),
          )
        }
        return
      }
      if (!media.hasCameraHardware) {
        _uiState.update { state ->
          state.copy(
            mediaAccess = state.mediaAccess.copy(
              mediaNoticeArabic = if (isEnglish()) "No camera hardware found." else "لم يتم العثور على كاميرا متصلة بهذا الجهاز."
            )
          )
        }
        return
      }
      engineScope.launch(mediaDispatcher) {
        val videoStarted = webRtcEngine.startVideo(
          renegotiate = true,
          quality = _uiState.value.currentVideoQuality,
        )
        webRtcEngine.setCameraEnabled(videoStarted)
        if (videoStarted) {
          getTelecomConnection(_uiState.value.callState.pendingCallId)?.updateAudioRoute(true)
        }
        _uiState.update { state ->
          val updatedParticipants = state.callState.participants.map { p ->
            if (p.isLocal) p.copy(isVideoActive = videoStarted) else p
          }
          state.copy(
            callState = state.callState.copy(
              requestedVideoCall = true,
              isVideoActive = videoStarted,
              isCameraEnabled = videoStarted,
              isSpeakerOn = if (videoStarted) true else state.callState.isSpeakerOn,
              participants = updatedParticipants,
            )
          )
        }
        webRtcEngine.sendCallStateNotice(
          audioActive = !_uiState.value.callState.isMicMuted,
          videoActive = videoStarted,
        )
      }
    } else {
      _uiState.update { state ->
        val updatedParticipants = state.callState.participants.map { p ->
          if (p.isLocal) p.copy(isVideoActive = false) else p
        }
        state.copy(
          callState = state.callState.copy(
            isVideoActive = false,
            isCameraEnabled = false,
            participants = updatedParticipants,
          )
        )
      }
      engineScope.launch(mediaDispatcher) {
        webRtcEngine.setCameraEnabled(false)
        webRtcEngine.sendCallStateNotice(
          audioActive = !_uiState.value.callState.isMicMuted,
          videoActive = false,
        )
      }
    }
  }

  fun setVideoQuality(quality: VideoQuality) {
    val mappedMode = when (quality) {
      VideoQuality.AUTO -> VideoQualityMode.AUTO
      VideoQuality.HIGH_360P -> VideoQualityMode.P360
      VideoQuality.HIGH_480P -> VideoQualityMode.P480
    }
    _uiState.update { state ->
      state.copy(
        currentVideoQuality = quality,
        callState = state.callState.copy(
          videoQualityMode = mappedMode,
        ),
      )
    }
    webRtcEngine.updateVideoQuality(quality)
  }

  fun switchCamera() {
    webRtcEngine.switchCamera { isFront ->
      _uiState.update { state ->
        state.copy(callState = state.callState.copy(isFrontCamera = isFront))
      }
    }
  }

  fun toggleScreenShare() {
    val next = !_uiState.value.callState.isScreenSharing
    val notice = if (next) {
      if (isEnglish()) {
        "Screen capture preview enabled in session state (system MediaProjection requires user prompt)."
      } else {
        "تم تفعيل وضع مشاركة الشاشة في الجلسة (يتطلب البث الفعلي إذن التقاط الشاشة من النظام)."
      }
    } else {
      null
    }
    _uiState.update { state ->
      state.copy(
        callState = state.callState.copy(
          isScreenSharing = next,
          screenShareNotice = notice,
        )
      )
    }
  }

  fun toggleInCallChat() {
    _uiState.update { state ->
      state.copy(callState = state.callState.copy(showInCallChat = !state.callState.showInCallChat))
    }
  }

  fun setShowAddParticipantInCall(show: Boolean) {
    _uiState.update { state ->
      state.copy(callState = state.callState.copy(showAddParticipantSheet = show))
    }
  }

  fun inviteParticipantToCall(peer: DecentralizedPeer) {
    val state = _uiState.value
    val call = state.callState
    if (peer.peerId.isBlank() || peer.peerId.equals(state.myPeerId, ignoreCase = true)) {
      setShowAddParticipantInCall(false)
      return
    }
    if (peer.publicKeyBase64.isNotBlank()) {
      meshTargetPublicKeys[peer.peerId] = peer.publicKeyBase64
    }
    val convId = call.activeCallConversationId.ifBlank { state.activeConversationId.orEmpty() }
    val callId = call.pendingCallId.ifBlank { UUID.randomUUID().toString() }
    val wantVideo = call.isVideoActive || call.requestedVideoCall
    outgoingCallTargets[peer.peerId] = wantVideo
    if (convId.isNotBlank()) {
      peerOfferConversationMap[peer.peerId] = convId
    }

    _uiState.update { current ->
      val exists = current.callState.participants.any { it.peerId.equals(peer.peerId, ignoreCase = true) }
      val nextParticipants = if (exists) {
        current.callState.participants
      } else {
        current.callState.participants + CallParticipant(
          peerId = peer.peerId,
          displayName = peer.displayName,
          isLocal = false,
          isAudioActive = true,
          isVideoActive = wantVideo,
          connectionStatus = ConnectionStatus.CONNECTING,
        )
      }
      current.copy(
        callState = current.callState.copy(
          isGroupCall = true,
          pendingCallId = callId,
          showAddParticipantSheet = false,
          participants = nextParticipants,
        )
      )
    }

    val fullRoster = buildRosterFromCurrentCall(includeLocalAsJoined = true)
    pendingCallRosters[callId] = fullRoster

    sendCallInviteSignals(
      callId = callId,
      conversationId = convId,
      callerId = state.myPeerId,
      callerName = state.displayName.ifBlank { "Kaiba Cell" },
      groupTitle = call.groupTitle,
      targetPeerId = peer.peerId,
      isVideoCall = wantVideo,
      isGroupCall = true,
      participants = fullRoster,
    )
    // Broadcast updated roster to existing participants so everyone sees each other and links P2P
    val existingTargets = fullRoster
      .map { it.peerId }
      .filterNot { it.equals(peer.peerId, ignoreCase = true) || it.equals(state.myPeerId, ignoreCase = true) }
    if (existingTargets.isNotEmpty()) {
      sendCallRosterSignals(
        callId = callId,
        conversationId = convId,
        groupTitle = call.groupTitle,
        isVideoCall = wantVideo,
        participants = fullRoster,
        explicitTargets = existingTargets,
      )
    }
    if (!webRtcEngine.isPeerDataChannelOpen(peer.peerId)) {
      if (meshSignaling.hasAnyConnectedRelay() || wsTransport.isConnected || localWsServer.hasConnectedClients()) {
        webRtcEngine.createOffer(isRenegotiation = false, peerKey = peer.peerId)
      } else if (!peer.lastKnownLanIp.isNullOrBlank()) {
        pendingAutoOfferPeers.add(peer.peerId)
        wsTransport.connect("ws://${peer.lastKnownLanIp}:${peer.lanWsPort}")
      }
    }
    if (convId.isNotBlank()) {
      appendSystemEvent(
        convId,
        if (isEnglish()) "Invited «${peer.displayName}» to the call" else "تمت دعوة «${peer.displayName}» إلى المكالمة",
      )
    }
  }

  // ===================== Signaling, LAN & Mesh Controls =====================

  fun callDecentralizedPeer(peer: DecentralizedPeer) {
    if (peer.peerId.equals(_uiState.value.myPeerId, ignoreCase = true)) {
      setSignalingFeedback(if (isEnglish()) "Cannot call your own Peer ID" else "لا يمكنك الاتصال بمعرّفك الشخصي")
      return
    }
    if (peer.publicKeyBase64.isNotBlank()) {
      meshTargetPublicKeys[peer.peerId] = peer.publicKeyBase64
      pendingMeshTargetPublicKey = peer.publicKeyBase64
    }
    pendingMeshTargetPeerId = peer.peerId
    upsertContactImmediateAndPersist(peer.copy(isTrusted = true), isAutoAdd = false)
    val convId = ensureDirectConversation(peer.peerId, peer.displayName, peer.presence, peer.alias)
    _uiState.update { state ->
      state.copy(
        activeConversationId = convId,
        showConnectionSheet = false,
        signaling = state.signaling.copy(activeRemotePeerId = peer.peerId),
      )
    }
    startAudioCallForActiveConversation()
  }

  fun callLanPeerDirectly(peer: DecentralizedPeer) {
    if (peer.peerId.equals(_uiState.value.myPeerId, ignoreCase = true)) return
    if (peer.publicKeyBase64.isNotBlank()) {
      meshTargetPublicKeys[peer.peerId] = peer.publicKeyBase64
      pendingMeshTargetPublicKey = peer.publicKeyBase64
    }
    pendingMeshTargetPeerId = peer.peerId
    val convId = ensureDirectConversation(peer.peerId, peer.displayName, PresenceStatus.ONLINE, peer.alias)
    peerOfferConversationMap[peer.peerId] = convId

    val ip = peer.lastKnownLanIp.orEmpty()
    val endpoint = if (ip.isNotBlank()) "ws://$ip:${peer.lanWsPort}" else ""
    _uiState.update { state ->
      state.copy(
        activeConversationId = convId,
        showConnectionSheet = false,
        signaling = state.signaling.copy(
          activeRemotePeerId = peer.peerId,
          wsServerUrlInput = endpoint.ifBlank { state.signaling.wsServerUrlInput },
          signalingFeedback = if (isEnglish()) {
            "Opening direct LAN chat with ${peer.displayName}..."
          } else {
            "جاري فتح محادثة محلية مباشرة مع ${peer.displayName}..."
          },
        ),
      )
    }
    markConversationIncomingMessagesAsRead(convId)
    persistWorkspaceAsync()
    if (endpoint.isNotBlank()) {
      if (wsTransport.isConnected && wsTransport.currentEndpoint() == endpoint) {
        if (!webRtcEngine.isPeerDataChannelOpen(peer.peerId)) {
          webRtcEngine.createOffer(isRenegotiation = false, peerKey = peer.peerId)
        }
      } else {
        if (peer.peerId !in pendingAutoOfferPeers) {
          pendingAutoOfferPeers.add(peer.peerId)
        }
        wsTransport.connect(endpoint)
      }
    } else {
      ensureAutoPairingForConversation(convId)
    }
  }

  fun setSignalingTransportMode(mode: SignalingTransportMode) {
    _uiState.update { state ->
      state.copy(signaling = state.signaling.copy(transportMode = mode))
    }
  }

  fun updateTargetPeerIdInput(value: String) {
    _uiState.update { state ->
      state.copy(signaling = state.signaling.copy(targetPeerIdInput = value))
    }
  }

  fun callDecentralizedPeerByInput() {
    val raw = _uiState.value.signaling.targetPeerIdInput.trim()
    val decoded = DecentralizedIdentityCrypto.decodePeerCard(raw)
    decoded.onFailure { err ->
      setSignalingFeedback(err.message ?: if (isEnglish()) "Invalid Peer ID" else "تعذر قراءة المعرّف")
      return
    }
    val card = decoded.getOrThrow()
    if (card.peerId.equals(_uiState.value.myPeerId, ignoreCase = true)) {
      setSignalingFeedback(if (isEnglish()) "Cannot connect to your own Peer ID" else "لا يمكنك الاتصال بمعرّفك الشخصي")
      return
    }
    val peer = DecentralizedPeer(
      peerId = card.peerId,
      displayName = card.displayName,
      alias = card.alias,
      publicKeyBase64 = card.publicKeyBase64,
      isTrusted = true,
      presence = PresenceStatus.ONLINE,
    )
    _uiState.update { state ->
      state.copy(signaling = state.signaling.copy(targetPeerIdInput = ""))
    }
    callDecentralizedPeer(peer)
  }

  fun triggerAutomaticPairingNow() {
    val convId = _uiState.value.activeConversationId
    if (convId != null) {
      autoPairingInFlight.clear()
      ensureAutoPairingForConversation(convId)
    }
    val peerKey = _uiState.value.signaling.activeRemotePeerId.ifBlank { WebRtcEngine.DEFAULT_PEER_KEY }
    if (wsTransport.isConnected || localWsServer.hasConnectedClients() || meshSignaling.hasAnyConnectedRelay()) {
      webRtcEngine.createOffer(isRenegotiation = false, peerKey = peerKey)
      setSignalingFeedback(if (isEnglish()) "Sent automatic pairing offer" else "تم إرسال عرض الاقتران التلقائي")
    } else {
      pendingAutoOfferForWs = true
      connectWebSocket()
    }
  }

  fun resetPeerSession() {
    resetPeerSessionQuietly()
    setSignalingFeedback(if (isEnglish()) "Peer session reset" else "تمت إعادة تهيئة جلسة WebRTC بنجاح")
  }

  private fun resetPeerSessionQuietly() {
    webRtcEngine.resetConnection()
    autoPairingInFlight.clear()
    _uiState.update { state ->
      state.copy(
        isDataChannelOpen = false,
        connectionStatus = if (state.isUnlocked) ConnectionStatus.DISCONNECTED else ConnectionStatus.LOCKED,
        signaling = state.signaling.copy(
          activePeerSessionCount = 0,
          networkPathType = NetworkPathType.UNKNOWN,
        ),
      )
    }
  }

  fun updateWsUrlInput(url: String) {
    _uiState.update { state ->
      state.copy(signaling = state.signaling.copy(wsServerUrlInput = url))
    }
  }

  fun toggleLocalLanServer() {
    if (localWsServer.isRunning) {
      localWsServer.stop()
      _uiState.update { state ->
        state.copy(
          signaling = state.signaling.copy(
            isLocalServerRunning = false,
            signalingFeedback = if (isEnglish()) "Local signaling server stopped" else "تم إيقاف خادم الإشارة المحلي",
          )
        )
      }
      updateListenerDiagnostics()
    } else {
      startLocalLanServerInternal(quiet = false)
    }
  }

  private fun startLocalLanServerInternal(quiet: Boolean = false) {
    val port = _uiState.value.signaling.localServerPort
    localWsServer.start(port) { err ->
      _uiState.update { state ->
        state.copy(
          signaling = state.signaling.copy(
            isLocalServerRunning = false,
            signalingFeedback = if (!quiet) err else state.signaling.signalingFeedback,
          )
        )
      }
      updateListenerDiagnostics()
    }
    _uiState.update { state ->
      state.copy(
        signaling = state.signaling.copy(
          isLocalServerRunning = true,
          signalingFeedback = if (!quiet) {
            if (isEnglish()) "Local LAN server active on port $port" else "خادم الإشارة المحلي يعمل على المنفذ $port"
          } else state.signaling.signalingFeedback,
        )
      )
    }
    updateListenerDiagnostics()
  }

  fun saveCustomBootstrapUrl(rawUrl: String) {
    val trimmed = rawUrl.trim()
    val normalized = if (trimmed.isNotEmpty() && !trimmed.contains("://")) {
      "ws://$trimmed"
    } else {
      trimmed
    }
    if (
      normalized.isNotEmpty() &&
      !normalized.startsWith("ws://", ignoreCase = true) &&
      !normalized.startsWith("wss://", ignoreCase = true)
    ) {
      setSignalingFeedback(
        if (isEnglish()) "Invalid Bootstrap URL (must start with ws:// or wss://)"
        else "عنوان خادم الإشارة غير صالح (يجب أن يبدأ بـ ws:// أو wss://)"
      )
      return
    }
    _uiState.update { state ->
      state.copy(
        signaling = state.signaling.copy(
          customBootstrapUrl = normalized,
          wsServerUrlInput = normalized.ifBlank { state.signaling.wsServerUrlInput },
        )
      )
    }
    engineScope.launch {
      decentralizedRepo.saveCustomBootstrapUrl(normalized)
      if (normalized.isEmpty()) {
        setSignalingFeedback(
          if (isEnglish()) "Cleared custom Bootstrap node"
          else "تم مسح عنوان خادم الإشارة المخصص"
        )
      } else {
        setSignalingFeedback(
          if (isEnglish()) "Saved custom Bootstrap node: $normalized"
          else "تم حفظ خادم الإشارة المخصص: $normalized"
        )
        if (_uiState.value.isUnlocked) {
          connectWebSocket()
        }
      }
    }
  }

  fun connectWebSocket() {
    val signalingState = _uiState.value.signaling
    val bootstrapUrl = signalingState.customBootstrapUrl.trim()
    val url = bootstrapUrl.ifBlank { signalingState.wsServerUrlInput.trim() }
    if (url.isEmpty()) {
      setSignalingFeedback(if (isEnglish()) "Enter a valid ws:// address" else "يرجى إدخال عنوان ws:// صحيح")
      return
    }
    _uiState.update { state ->
      state.copy(
        signaling = state.signaling.copy(
          wsServerUrlInput = url,
          wsStatusText = if (isEnglish()) "Connecting to $url..." else "جاري الاتصال بـ $url...",
        )
      )
    }
    wsTransport.connect(url)
    updateListenerDiagnostics()
  }

  fun disconnectWebSocket() {
    wsTransport.disconnect()
    _uiState.update { state ->
      state.copy(
        signaling = state.signaling.copy(
          isWsConnected = false,
          isWsReconnecting = false,
          wsStatusText = if (isEnglish()) "Signaling disconnected" else "تم قطع الاتصال بخادم الإشارة",
        )
      )
    }
    updateListenerDiagnostics()
  }

  private fun isWifiOrHotspotConnected(): Boolean {
    val cm = runCatching {
      appContext.getSystemService(Context.CONNECTIVITY_SERVICE) as? ConnectivityManager
    }.getOrNull()
    val hasWifiOrEthNetwork = runCatching {
      @Suppress("DEPRECATION")
      val networks = cm?.allNetworks.orEmpty()
      networks.any { net ->
        val caps = cm?.getNetworkCapabilities(net) ?: return@any false
        !caps.hasTransport(NetworkCapabilities.TRANSPORT_BLUETOOTH) &&
          (caps.hasTransport(NetworkCapabilities.TRANSPORT_WIFI) ||
            caps.hasTransport(NetworkCapabilities.TRANSPORT_ETHERNET))
      }
    }.getOrDefault(false)
    if (hasWifiOrEthNetwork) return true

    return runCatching {
      val interfaces = NetworkInterface.getNetworkInterfaces()?.toList().orEmpty()
      interfaces.any { iface ->
        if (!iface.isUp || iface.isLoopback) return@any false
        val name = iface.name.lowercase()
        val isLocalRadioOrLan = name.startsWith("wlan") ||
          name.startsWith("ap") ||
          name.startsWith("swlan") ||
          name.startsWith("softap") ||
          name.startsWith("eth") ||
          name.startsWith("rndis")
        isLocalRadioOrLan && iface.inetAddresses.toList()
          .filterIsInstance<Inet4Address>()
          .any { !it.isLoopbackAddress && it.isSiteLocalAddress }
      }
    }.getOrDefault(false)
  }

  fun refreshLanIp() {
    engineScope.launch(Dispatchers.IO) {
      val ip = SignalingCodec.getLocalWifiIpAddress()
      val localConnected = isWifiOrHotspotConnected() || ip != "127.0.0.1"
      _uiState.update { state ->
        state.copy(
          signaling = state.signaling.copy(
            localLanIp = ip,
            isLocalNetworkConnected = localConnected,
          )
        )
      }
    }
  }

  fun reconnectSignalingNow(quiet: Boolean = false) {
    refreshLanIp()
    val state = _uiState.value
    if (!state.isUnlocked) {
      updateListenerDiagnostics()
      return
    }
    engineScope.launch(Dispatchers.IO) {
      val identity = localIdentity
      if (identity != null) {
        val enabledRelayUrls = state.signaling.relayNodes.filter { it.isEnabled }.map { it.url }
        meshSignaling.start(identity, state.displayName, enabledRelayUrls)
        if (isAppInForeground || hasActiveBackgroundWork()) {
          lanDiscovery.setBackgroundIdle(false)
          lanDiscovery.start(
            myPeerId = identity.peerId,
            displayName = state.displayName,
            publicKeyBase64 = identity.publicKeyBase64,
            wsPort = state.signaling.localServerPort,
          )
        } else {
          lanDiscovery.setBackgroundIdle(true)
        }
      }
      if (!localWsServer.isRunning) {
        startLocalLanServerInternal(quiet = true)
      }
      NativeBackgroundBridge.startKeepAlive(appContext, state.displayName)
      evaluateBackgroundPowerState()
      val bootstrapUrl = state.signaling.customBootstrapUrl.trim()
      val targetEndpoint = bootstrapUrl.ifBlank { wsTransport.currentEndpoint().orEmpty() }
      if (targetEndpoint.isNotBlank() && !wsTransport.isConnected && !wsTransport.isReconnecting) {
        wsTransport.connect(targetEndpoint)
      }
      if (!quiet) {
        setSignalingFeedback(if (isEnglish()) "Reconnecting signaling channels..." else "جاري تحديث وإعادة ربط قنوات الإشارة...")
      }
      updateListenerDiagnostics()
    }
  }

  fun addRelayNode(url: String, label: String, onDone: (Boolean) -> Unit) {
    engineScope.launch {
      val ok = decentralizedRepo.addRelayNode(url, label)
      if (!ok) {
        setSignalingFeedback(if (isEnglish()) "Invalid relay URL (must start with ws:// or wss://)" else "رابط العقدة غير صالح (يجب أن يبدأ بـ wss:// أو ws://)")
      } else {
        setSignalingFeedback(if (isEnglish()) "Relay node added" else "تمت إضافة عقدة الترحيل بنجاح")
      }
      onDone(ok)
    }
  }

  fun toggleRelayNode(url: String) {
    engineScope.launch { decentralizedRepo.toggleRelayNode(url) }
  }

  fun removeRelayNode(url: String) {
    engineScope.launch { decentralizedRepo.removeRelayNode(url) }
  }

  fun saveIceSettings(settings: IceServerSettings) {
    webRtcEngine.updateIceSettings(settings)
    _uiState.update { state ->
      state.copy(
        customTurnUrl = settings.customTurnUrl.trim(),
        customTurnUsername = settings.customTurnUsername.trim(),
        customTurnPassword = settings.customTurnCredential.trim(),
        signaling = state.signaling.copy(iceSettings = settings),
      )
    }
    engineScope.launch { decentralizedRepo.saveIceSettings(settings) }
    setSignalingFeedback(if (isEnglish()) "Saved STUN / TURN settings" else "تم حفظ إعدادات STUN / TURN")
  }

  fun saveTurnSettings(url: String, username: String, password: String) {
    val cleanUrl = url.trim()
    val cleanUser = username.trim()
    val cleanPass = password.trim()
    val updated = _uiState.value.signaling.iceSettings.copy(
      customTurnUrl = cleanUrl,
      customTurnUsername = cleanUser,
      customTurnCredential = cleanPass,
    )
    webRtcEngine.updateIceSettings(updated)
    _uiState.update { state ->
      state.copy(
        customTurnUrl = cleanUrl,
        customTurnUsername = cleanUser,
        customTurnPassword = cleanPass,
        signaling = state.signaling.copy(iceSettings = updated),
      )
    }
    engineScope.launch { decentralizedRepo.saveIceSettings(updated) }
    val msg = if (cleanUrl.isNotBlank()) {
      if (isEnglish()) "Custom TURN settings saved" else "تم حفظ إعدادات TURN المخصصة"
    } else {
      if (isEnglish()) "Cleared custom TURN; using default TURN servers" else "تمت العودة إلى خوادم TURN الافتراضية"
    }
    setSignalingFeedback(msg)
    setStatusBanner(msg)
  }

  // ===================== Subscribers & Backup =====================

  fun addSubscriberCode(code: String, label: String, isVip: Boolean, onResult: (Boolean) -> Unit) {
    engineScope.launch {
      val added = subscriberRepo.addSubscriber(code, label, isVip)
      onResult(added)
    }
  }

  fun toggleSubscriberEnabled(code: String) {
    engineScope.launch { subscriberRepo.toggleSubscriberEnabled(code) }
  }

  fun removeSubscriberCode(code: String) {
    engineScope.launch { subscriberRepo.removeSubscriber(code) }
  }

  fun resetDefaultSubscribers() {
    engineScope.launch { subscriberRepo.resetDefaults() }
  }

  suspend fun exportFullBackupJson(): String = withContext(Dispatchers.IO) {
    val state = _uiState.value
    val profileObj = decentralizedRepo.exportProfileSnapshotJson(state.displayName)
    val workspaceObj = workspaceRepo.encodeWorkspace(
      WorkspaceSnapshot(
        conversations = state.conversations,
        messagesByConversation = state.messagesByConversation,
        pendingRequests = state.pendingRequests,
      )
    )
    val subsArr = JSONArray().apply {
      state.authorizedSubscribers.forEach { sub ->
        put(
          JSONObject().apply {
            put("code", sub.code)
            put("label", sub.label)
            put("isVip", sub.isVip)
            put("isEnabled", sub.isEnabled)
            if (sub.cellKey.isNotBlank()) put("cellKey", sub.cellKey)
          }
        )
      }
    }
    JSONObject().apply {
      put("app", "Kaiba Cell")
      put("version", 1)
      put("exportedAtMillis", System.currentTimeMillis())
      put("profile", profileObj)
      put("workspace", workspaceObj)
      put("subscribers", subsArr)
    }.toString(2)
  }

  fun importFullBackupJson(rawJson: String, onComplete: (Boolean, String) -> Unit) {
    engineScope.launch(Dispatchers.IO) {
      val parsed = runCatching { JSONObject(rawJson) }.getOrNull()
      if (parsed == null) {
        val msg = if (isEnglish()) "Invalid JSON backup file" else "ملف النسخ الاحتياطي غير صالح"
        setStatusBanner(msg)
        withContext(Dispatchers.Main.immediate) { onComplete(false, msg) }
        return@launch
      }
      val profileObj = parsed.optJSONObject("profile") ?: parsed
      val importedIdentity = decentralizedRepo.importProfileSnapshotJson(profileObj)
      if (importedIdentity == null) {
        val msg = if (isEnglish()) "Backup is missing identity keys" else "النسخة الاحتياطية لا تحتوي على مفاتيح الهوية"
        setStatusBanner(msg)
        withContext(Dispatchers.Main.immediate) { onComplete(false, msg) }
        return@launch
      }
      localIdentity = importedIdentity
      val restoredName = profileObj.safeString("displayName", _uiState.value.displayName).ifBlank { "Kaiba Cell" }
      val restoredAlias = profileObj.safeString("alias", "")
      updateShareableCard(importedIdentity, restoredName, restoredAlias)

      parsed.optJSONArray("subscribers")?.let { arr ->
        for (i in 0 until arr.length()) {
          val o = arr.optJSONObject(i) ?: continue
          val code = o.safeString("code", "")
          if (code.isNotBlank()) {
            subscriberRepo.addSubscriber(
              codeInput = code,
              labelInput = o.safeString("label", ""),
              isVip = o.optBoolean("isVip", false),
              cellKeyInput = o.safeString("cellKey", ""),
            )
          }
        }
      }

      val workspaceObj = parsed.optJSONObject("workspace")
      val restoredWorkspace = if (workspaceObj != null) {
        workspaceRepo.decodeWorkspace(workspaceObj).also { snap ->
          workspaceRepo.saveWorkspace(snap)
        }
      } else null

      _uiState.update { state ->
        state.copy(
          displayName = restoredName,
          alias = restoredAlias,
          conversations = restoredWorkspace?.conversations ?: state.conversations,
          messagesByConversation = restoredWorkspace?.messagesByConversation ?: state.messagesByConversation,
          pendingRequests = restoredWorkspace?.pendingRequests ?: state.pendingRequests,
        )
      }
      if (_uiState.value.isUnlocked) {
        reconnectSignalingNow(quiet = true)
      }
      val successMsg = if (isEnglish()) "Backup imported successfully" else "تم استيراد النسخة الاحتياطية بنجاح"
      setStatusBanner(successMsg)
      withContext(Dispatchers.Main.immediate) { onComplete(true, successMsg) }
    }
  }

  // ===================== Media, Permissions & Notifications =====================

  fun refreshMediaDevices() {
    engineScope.launch(Dispatchers.IO) {
      val current = _uiState.value.mediaDevices
      val enumerated = MediaDeviceEnumerator.enumerate(
        context = appContext,
        selectedAudioInputId = current.selectedAudioInputId,
        selectedAudioOutputId = current.selectedAudioOutputId,
        selectedVideoInputId = current.selectedVideoInputId,
      )
      _uiState.update { it.copy(mediaDevices = enumerated) }
    }
  }

  fun selectAudioInputDevice(id: String) {
    _uiState.update { state ->
      state.copy(mediaDevices = state.mediaDevices.copy(selectedAudioInputId = id))
    }
  }

  fun selectAudioOutputDevice(id: String) {
    _uiState.update { state ->
      state.copy(mediaDevices = state.mediaDevices.copy(selectedAudioOutputId = id))
    }
    val selectedItem = _uiState.value.mediaDevices.audioOutputs.firstOrNull { it.id == id }
    if (selectedItem != null) {
      val useSpeaker = selectedItem.id == "speaker" ||
        selectedItem.kindLabel.contains("مكبر") ||
        selectedItem.name.contains("Speaker", ignoreCase = true)
      getTelecomConnection(_uiState.value.callState.pendingCallId)?.updateAudioRoute(useSpeaker)
      webRtcEngine.setSpeakerphoneOn(useSpeaker)
      if (_uiState.value.callState.isInCall) {
        _uiState.update { state ->
          state.copy(callState = state.callState.copy(isSpeakerOn = useSpeaker))
        }
      }
    }
  }

  fun selectVideoInputDevice(id: String) {
    webRtcEngine.setPreferredCameraDevice(id)
    _uiState.update { state ->
      state.copy(mediaDevices = state.mediaDevices.copy(selectedVideoInputId = id))
    }
  }

  fun refreshMediaPermissions() {
    val hasAudio = ContextCompat.checkSelfPermission(
      appContext,
      Manifest.permission.RECORD_AUDIO,
    ) == PackageManager.PERMISSION_GRANTED
    val hasCamera = ContextCompat.checkSelfPermission(
      appContext,
      Manifest.permission.CAMERA,
    ) == PackageManager.PERMISSION_GRANTED
    val hasCamHw = appContext.packageManager.hasSystemFeature(PackageManager.FEATURE_CAMERA_ANY) ||
      webRtcEngine.hasCameraHardware()
    _uiState.update { state ->
      state.copy(
        mediaAccess = state.mediaAccess.copy(
          hasAudioPermission = hasAudio,
          hasCameraPermission = hasCamera,
          hasCameraHardware = hasCamHw,
        )
      )
    }
  }

  fun onPermissionsResult(results: Map<String, Boolean>) {
    refreshMediaPermissions()
    refreshMediaDevices()
    activatePendingMediaAfterPermission()
    val media = _uiState.value.mediaAccess
    if (media.hasAudioPermission && (!_uiState.value.callState.requestedVideoCall || media.hasCameraPermission)) {
      dismissMediaNotice()
    } else if (results.values.any { !it }) {
      _uiState.update { state ->
        state.copy(
          mediaAccess = state.mediaAccess.copy(
            mediaNoticeArabic = if (isEnglish()) {
              "Some media permissions were denied. Text chat remains available."
            } else {
              "بعض أذونات الوسائط غير ممنوحة؛ يمكنك مواصلة الدردشة النصية أو منح الإذن من الإعدادات."
            }
          )
        )
      }
    }
  }

  fun dismissMediaNotice() {
    _uiState.update { state ->
      state.copy(mediaAccess = state.mediaAccess.copy(mediaNoticeArabic = null))
    }
  }

  fun refreshNotificationPermission() {
    val granted = notificationAdapter.hasNotificationPermission()
    val overlayGranted = notificationAdapter.hasOverlayPermission()
    val fullScreenGranted = notificationAdapter.hasFullScreenIntentPermission()
    _uiState.update { state ->
      state.copy(
        notificationSettings = state.notificationSettings.copy(
          hasNotificationPermission = granted,
          hasOverlayPermission = overlayGranted,
          hasFullScreenIntentPermission = fullScreenGranted,
        )
      )
    }
  }

  fun onNotificationPermissionResult(granted: Boolean) {
    refreshNotificationPermission()
    if (!granted) {
      setStatusBanner(
        if (isEnglish()) "Notification permission denied. Enable alerts in system settings."
        else "تم رفض إذن الإشعارات. فعّله من إعدادات النظام لاستقبال التنبيهات."
      )
    }
  }

  fun updateNotificationSettings(
    messageAlerts: Boolean,
    callAlerts: Boolean,
    vibration: Boolean,
  ) {
    _uiState.update { state ->
      state.copy(
        notificationSettings = state.notificationSettings.copy(
          messageAlertsEnabled = messageAlerts,
          callAlertsEnabled = callAlerts,
          vibrationEnabled = vibration,
        )
      )
    }
    engineScope.launch {
      decentralizedRepo.saveNotificationSettings(messageAlerts, callAlerts, vibration)
    }
  }

  fun openSystemNotificationSettings() {
    notificationAdapter.openSystemNotificationSettings()
  }

  fun openOverlayPermissionSettings() {
    notificationAdapter.openOverlayPermissionSettings()
  }

  fun openFullScreenIntentSettings() {
    notificationAdapter.openFullScreenIntentSettings()
  }

  fun sendTestNotification() {
    val snapshot = _uiState.value
    val posted = notificationAdapter.notifyTestAlert(
      displayName = snapshot.displayName,
      settings = snapshot.notificationSettings,
      language = snapshot.appLanguage,
    )
    setStatusBanner(
      if (posted) {
        if (isEnglish()) "Test notification sent" else "تم إرسال إشعار تجريبي إلى شريط الحالة"
      } else {
        if (isEnglish()) "Grant notification permission to display system alerts"
        else "يرجى منح إذن الإشعارات لعرض تنبيهات النظام"
      }
    )
  }

  // ===================== Modal & Drawer Visibility Controls =====================

  fun setShowDetailsDrawer(show: Boolean) {
    _uiState.update { it.copy(showDetailsDrawer = show) }
  }

  fun setShowSettingsModal(show: Boolean, tab: SettingsTab = _uiState.value.activeSettingsTab) {
    _uiState.update { it.copy(showSettingsModal = show, activeSettingsTab = tab) }
    if (show) {
      refreshNotificationPermission()
      if (tab == SettingsTab.MEDIA) {
        refreshMediaDevices()
      }
    }
  }

  fun setActiveSettingsTab(tab: SettingsTab) {
    _uiState.update { it.copy(activeSettingsTab = tab) }
    when (tab) {
      SettingsTab.NOTIFICATIONS -> refreshNotificationPermission()
      SettingsTab.MEDIA -> refreshMediaDevices()
      else -> Unit
    }
  }

  fun setShowQrModal(show: Boolean) {
    _uiState.update { it.copy(showQrModal = show) }
  }

  fun setShowAddContactModal(show: Boolean) {
    _uiState.update { it.copy(showAddContactModal = show) }
  }

  fun setShowCreateSwarmModal(show: Boolean) {
    _uiState.update { it.copy(showCreateSwarmModal = show) }
  }

  fun setShowSubscribersModal(show: Boolean) {
    _uiState.update { it.copy(showSubscribersModal = show) }
  }

  fun setShowConnectionSheet(show: Boolean) {
    _uiState.update { it.copy(showConnectionSheet = show) }
  }

  fun setShowContactsSheet(show: Boolean) {
    _uiState.update { it.copy(showContactsSheet = show) }
  }

  fun dismissStatusBanner() {
    statusBannerDismissJob?.cancel()
    _uiState.update { it.copy(statusBannerMessage = null) }
  }

  // ===================== Internal Helpers =====================

  private fun buildInitialParticipants(
    conv: ConversationThread?,
    peerId: String,
    title: String,
    audioActive: Boolean,
    videoActive: Boolean,
  ): List<CallParticipant> {
    val state = _uiState.value
    val myId = state.myPeerId.ifBlank { "local" }
    val myName = state.displayName.ifBlank { if (isEnglish()) "Me" else "أنا" }
    val localParticipant = CallParticipant(
      peerId = myId,
      displayName = myName,
      isLocal = true,
      isAudioActive = audioActive,
      isVideoActive = videoActive,
      isMicMuted = !audioActive,
      connectionStatus = ConnectionStatus.CONNECTED_LAN,
    )
    if (conv != null && conv.type == ConversationType.SWARM_GROUP) {
      val remotes = conv.members
        .filter { it.peerId.isNotBlank() && !it.peerId.equals(state.myPeerId, ignoreCase = true) }
        .map { member ->
          CallParticipant(
            peerId = member.peerId,
            displayName = member.displayName,
            isLocal = false,
            isAudioActive = audioActive,
            isVideoActive = videoActive,
            connectionStatus = if (webRtcEngine.isPeerDataChannelOpen(member.peerId)) {
              connectedStatusForPath(state.signaling.networkPathType)
            } else {
              ConnectionStatus.WAITING_FOR_PEER
            },
          )
        }
      return listOf(localParticipant) + remotes
    }
    val remotePeerKey = peerId.ifBlank { WebRtcEngine.DEFAULT_PEER_KEY }
    val remoteParticipant = CallParticipant(
      peerId = remotePeerKey,
      displayName = title.ifBlank { if (isEnglish()) "Peer" else "الطرف الآخر" },
      isLocal = false,
      isAudioActive = audioActive,
      isVideoActive = videoActive,
      connectionStatus = if (webRtcEngine.isPeerDataChannelOpen(remotePeerKey)) {
        connectedStatusForPath(state.signaling.networkPathType)
      } else {
        ConnectionStatus.CONNECTING
      },
    )
    return listOf(localParticipant, remoteParticipant)
  }

  private fun buildRosterFromCurrentCall(includeLocalAsJoined: Boolean = true): List<CallRosterMember> {
    val state = _uiState.value
    val myId = state.myPeerId.trim()
    val result = mutableListOf<CallRosterMember>()
    val seen = HashSet<String>()

    if (myId.isNotBlank()) {
      seen.add(myId.lowercase())
      result += CallRosterMember(
        peerId = myId,
        displayName = state.displayName.ifBlank { "Kaiba Cell" },
        publicKey = state.myPublicKeyBase64,
        isJoined = includeLocalAsJoined,
      )
    }

    state.callState.participants.forEach { p ->
      val cleanId = p.peerId.trim()
      if (cleanId.isBlank() || cleanId == WebRtcEngine.DEFAULT_PEER_KEY) return@forEach
      val key = cleanId.lowercase()
      if (!seen.add(key)) return@forEach
      val pubKey = meshTargetPublicKeys[cleanId]
        ?: state.contacts.firstOrNull { it.peerId.equals(cleanId, ignoreCase = true) }?.publicKeyBase64.orEmpty()
      val isJoined = p.isLocal ||
        acceptedCallPeers.keys.any { it.equals(cleanId, ignoreCase = true) } ||
        webRtcEngine.isPeerDataChannelOpen(cleanId) ||
        isConnectedStatus(p.connectionStatus)
      result += CallRosterMember(
        peerId = cleanId,
        displayName = p.displayName,
        publicKey = pubKey,
        isJoined = isJoined,
      )
    }
    return result
  }

  private fun mergeRosterIntoParticipants(
    base: List<CallParticipant>,
    roster: List<CallRosterMember>,
    callerPeerId: String,
    callerName: String,
    videoActive: Boolean,
  ): List<CallParticipant> {
    val state = _uiState.value
    val myId = state.myPeerId.trim()
    val mutable = base.toMutableList()

    if (callerPeerId.isNotBlank() && callerPeerId != WebRtcEngine.DEFAULT_PEER_KEY) {
      val idx = mutable.indexOfFirst { it.peerId.equals(callerPeerId, ignoreCase = true) }
      if (idx >= 0) {
        val existing = mutable[idx]
        if (existing.displayName.isBlank() && callerName.isNotBlank()) {
          mutable[idx] = existing.copy(displayName = callerName)
        }
      } else {
        mutable += CallParticipant(
          peerId = callerPeerId,
          displayName = callerName.ifBlank { callerPeerId.take(8) },
          isLocal = false,
          isAudioActive = true,
          isVideoActive = videoActive,
          connectionStatus = if (webRtcEngine.isPeerDataChannelOpen(callerPeerId)) {
            connectedStatusForPath(state.signaling.networkPathType)
          } else {
            ConnectionStatus.CONNECTING
          },
        )
      }
    }

    roster.forEach { member ->
      val cleanId = member.peerId.trim()
      if (cleanId.isBlank() || cleanId.equals(myId, ignoreCase = true)) return@forEach
      val idx = mutable.indexOfFirst { it.peerId.equals(cleanId, ignoreCase = true) }
      if (idx >= 0) {
        val existing = mutable[idx]
        mutable[idx] = existing.copy(
          displayName = existing.displayName.ifBlank { member.displayName },
          connectionStatus = when {
            webRtcEngine.isPeerDataChannelOpen(cleanId) -> connectedStatusForPath(state.signaling.networkPathType)
            member.isJoined && existing.connectionStatus == ConnectionStatus.WAITING_FOR_PEER -> ConnectionStatus.CONNECTING
            else -> existing.connectionStatus
          },
        )
      } else {
        mutable += CallParticipant(
          peerId = cleanId,
          displayName = member.displayName.ifBlank { cleanId.take(8) },
          isLocal = false,
          isAudioActive = member.isJoined,
          isVideoActive = member.isJoined && videoActive,
          connectionStatus = when {
            webRtcEngine.isPeerDataChannelOpen(cleanId) -> connectedStatusForPath(state.signaling.networkPathType)
            member.isJoined -> ConnectionStatus.CONNECTING
            else -> ConnectionStatus.WAITING_FOR_PEER
          },
        )
      }
    }
    return mutable
  }

  private fun connectToGroupCallPeers(roster: List<CallRosterMember>, conversationId: String) {
    val state = _uiState.value
    val myId = state.myPeerId.trim()
    if (myId.isBlank()) return
    val hasSignaling = meshSignaling.hasAnyConnectedRelay() ||
      wsTransport.isConnected ||
      localWsServer.hasConnectedClients()

    roster.forEach { member ->
      val otherId = member.peerId.trim()
      if (otherId.isBlank() ||
        otherId.equals(myId, ignoreCase = true) ||
        otherId == WebRtcEngine.DEFAULT_PEER_KEY
      ) {
        return@forEach
      }
      if (member.publicKey.isNotBlank()) {
        meshTargetPublicKeys[otherId] = member.publicKey
      }
      if (conversationId.isNotBlank()) {
        peerOfferConversationMap[otherId] = conversationId
      }
      if (webRtcEngine.hasSessionForPeer(otherId) || webRtcEngine.isPeerDataChannelOpen(otherId)) {
        return@forEach
      }
      // Deterministic offerer selection prevents glare between two peers in a group mesh
      if (myId.lowercase() < otherId.lowercase()) {
        if (hasSignaling) {
          webRtcEngine.createOffer(isRenegotiation = false, peerKey = otherId)
        } else {
          val lanPeer = state.lanDiscoveredPeers.firstOrNull { it.peerId.equals(otherId, ignoreCase = true) }
            ?: state.contacts.firstOrNull { it.peerId.equals(otherId, ignoreCase = true) && !it.lastKnownLanIp.isNullOrBlank() }
          val ip = lanPeer?.lastKnownLanIp
          if (!ip.isNullOrBlank()) {
            if (otherId !in pendingAutoOfferPeers) {
              pendingAutoOfferPeers.add(otherId)
            }
            wsTransport.connect("ws://$ip:${lanPeer.lanWsPort}")
          }
        }
      }
    }
  }

  private fun startCallTimerIfNeeded() {
    if (callTimerJob?.isActive == true) return
    callTimerJob = engineScope.launch {
      while (isActive && _uiState.value.callState.lifecycleState == CallLifecycleState.CONNECTED) {
        delay(1000L)
        _uiState.update { state ->
          if (state.callState.lifecycleState == CallLifecycleState.CONNECTED) {
            state.copy(
              callState = state.callState.copy(
                callDurationSeconds = state.callState.callDurationSeconds + 1L
              )
            )
          } else state
        }
      }
    }
  }

  private fun stopCallTimer() {
    callTimerJob?.cancel()
    callTimerJob = null
  }

  private fun updateListenerDiagnostics() {
    val state = _uiState.value
    val relayConnected = meshSignaling.hasAnyConnectedRelay()
    val relayReconnecting = meshSignaling.isAnyRelayReconnecting()
    val wsConnected = wsTransport.isConnected
    val wsReconnecting = wsTransport.isReconnecting
    val localRunning = localWsServer.isRunning
    val bgActive = NativeBackgroundBridge.isKeepAliveActive.value

    val status = when {
      !state.isUnlocked -> SignalingListenerStatus.DISCONNECTED
      relayConnected || wsConnected || localRunning -> SignalingListenerStatus.CONNECTED
      relayReconnecting || wsReconnecting -> SignalingListenerStatus.RECONNECTING
      else -> SignalingListenerStatus.DISCONNECTED
    }

    val relayCount = state.signaling.relayNodes.count { it.isConnected }
    val enabledRelays = state.signaling.relayNodes.count { it.isEnabled }
    val detail = if (isEnglish()) {
      when {
        !state.isUnlocked -> "Session locked — unlock to activate signaling"
        status == SignalingListenerStatus.CONNECTED ->
          "Relays: $relayCount/$enabledRelays • LAN server: ${if (localRunning) "On" else "Off"} • Background: ${if (bgActive) "Active" else "Idle"}"
        status == SignalingListenerStatus.RECONNECTING ->
          "Reconnecting to relays ($relayCount/$enabledRelays) / WebSocket..."
        else ->
          "Signaling offline — tap reconnect to re-establish relays and LAN listener"
      }
    } else {
      when {
        !state.isUnlocked -> "الجلسة مقفلة — افتح الغرفة لتفعيل مستمع الإشارة"
        status == SignalingListenerStatus.CONNECTED ->
          "العُقد: $relayCount/$enabledRelays • خادم LAN: ${if (localRunning) "يعمل" else "متوقف"} • الخلفية: ${if (bgActive) "نشط" else "خامل"}"
        status == SignalingListenerStatus.RECONNECTING ->
          "جاري إعادة الاتصال بالعُقد ($relayCount/$enabledRelays) وخادم الإشارة..."
        else ->
          "مستمع الإشارة غير متصل — اضغط إعادة الربط لإحياء الاتصال"
      }
    }

    _uiState.update { current ->
      current.copy(
        signaling = current.signaling.copy(
          isLocalServerRunning = localRunning,
          isWsConnected = wsConnected,
          isWsReconnecting = wsReconnecting,
          isNativeBridgeActive = bgActive,
          listenerStatus = status,
          listenerDetailText = detail,
        )
      )
    }
  }

  private fun handleAutoLanPeerDiscovery(peers: List<DecentralizedPeer>) {
    val state = _uiState.value
    peers.forEach { lanPeer ->
      if (lanPeer.publicKeyBase64.isNotBlank()) {
        meshTargetPublicKeys[lanPeer.peerId] = lanPeer.publicKeyBase64
      }
      updatePeerPresence(lanPeer.peerId, PresenceStatus.ONLINE)
      val knownContact = state.contacts.firstOrNull { it.peerId.equals(lanPeer.peerId, ignoreCase = true) }
      if (knownContact != null &&
        (knownContact.lastKnownLanIp != lanPeer.lastKnownLanIp ||
          knownContact.lanWsPort != lanPeer.lanWsPort ||
          knownContact.presence != PresenceStatus.ONLINE)
      ) {
        engineScope.launch(Dispatchers.IO) {
          decentralizedRepo.upsertContact(
            knownContact.copy(
              lastKnownLanIp = lanPeer.lastKnownLanIp,
              lanWsPort = lanPeer.lanWsPort,
              presence = PresenceStatus.ONLINE,
              isOnlineOnLan = true,
            )
          )
        }
      }
    }
    engineScope.launch(Dispatchers.IO) {
      val queuedConvIds = pendingMessageRepo.getPendingMessages().map { it.conversationId }.distinct()
      val convIdsToPair = buildSet {
        state.activeConversationId?.takeIf { it.isNotBlank() }?.let(::add)
        addAll(queuedConvIds)
      }
      if (convIdsToPair.isNotEmpty()) {
        withContext(Dispatchers.Main.immediate) {
          convIdsToPair.forEach { convId ->
            ensureAutoPairingForConversation(convId)
          }
        }
      }
      flushPendingOutgoingMessages()
    }
  }

  private fun setSignalingFeedback(message: String?) {
    _uiState.update { state ->
      state.copy(signaling = state.signaling.copy(signalingFeedback = message))
    }
  }

  private fun setStatusBanner(message: String) {
    _uiState.update { it.copy(statusBannerMessage = message) }
    statusBannerDismissJob?.cancel()
    statusBannerDismissJob = engineScope.launch {
      delay(5000L)
      _uiState.update { current ->
        if (current.statusBannerMessage == message) current.copy(statusBannerMessage = null) else current
      }
    }
  }

  private suspend fun hydratePendingOutgoingQueue(messagesByConversation: Map<String, List<ChatMessage>>) {
    pendingMessageRepo.resetStuckSendingToPending()
    val existingRecords = pendingMessageRepo.getAllRecords().associateBy { it.messageId }
    val legacyPendingEntities = mutableListOf<PendingMessageEntity>()
    val sentIdsInDb = mutableSetOf<String>()
    val failedReasonByIdInDb = mutableMapOf<String, String?>()

    pendingOutgoingQueue.clear()
    existingRecords.values.forEach { record ->
      when (record.status) {
        PendingMessageEntity.STATUS_SENT -> sentIdsInDb.add(record.messageId)
        PendingMessageEntity.STATUS_FAILED -> failedReasonByIdInDb[record.messageId] = record.failureReason
        PendingMessageEntity.STATUS_PENDING,
        PendingMessageEntity.STATUS_SENDING -> {
          pendingOutgoingQueue[record.messageId] = record
        }
      }
    }

    messagesByConversation.values
      .asSequence()
      .flatten()
      .filter {
        it.isLocal && !it.isSystem &&
          (it.deliveryState == MessageDeliveryState.PENDING || it.deliveryState == MessageDeliveryState.SENDING)
      }
      .sortedBy { it.timestampMillis }
      .forEach { msg ->
        if (msg.id !in existingRecords) {
          val att = msg.attachment
          val entity = PendingMessageEntity(
            messageId = msg.id,
            conversationId = msg.conversationId,
            senderId = msg.senderId,
            senderName = msg.senderName,
            subscriberId = msg.subscriberId,
            text = msg.text,
            timestampMillis = msg.timestampMillis,
            replyToId = msg.replyToId,
            replyToSender = msg.replyToSender,
            replyToPreview = msg.replyToPreview,
            isAttachment = att != null,
            fileId = att?.id.orEmpty(),
            fileName = att?.fileName.orEmpty(),
            mimeType = att?.mimeType.orEmpty(),
            sizeBytes = att?.sizeBytes ?: 0L,
            localPathOrUri = att?.localPathOrUri.orEmpty(),
            isVoiceNote = att?.isVoiceNote ?: false,
            durationSeconds = att?.durationSeconds ?: 0L,
            isViewOnce = att?.isViewOnce ?: false,
            status = PendingMessageEntity.STATUS_PENDING,
            retryCount = 0,
            failureReason = null,
          )
          legacyPendingEntities += entity
          pendingOutgoingQueue[entity.messageId] = entity
        }
      }

    if (legacyPendingEntities.isNotEmpty()) {
      pendingMessageRepo.enqueuePendingBatch(legacyPendingEntities)
    }

    if (sentIdsInDb.isNotEmpty() || failedReasonByIdInDb.isNotEmpty()) {
      val fallbackReason = stringsFor(_uiState.value.appLanguage).extra.fileSendFailedRetryHint
      _uiState.update { state ->
        var changed = false
        val reconciled = state.messagesByConversation.mapValues { (_, list) ->
          list.map { msg ->
            val isPendingOrSending = msg.deliveryState == MessageDeliveryState.PENDING ||
              msg.deliveryState == MessageDeliveryState.SENDING
            when {
              msg.id in sentIdsInDb && isPendingOrSending -> {
                changed = true
                msg.copy(deliveryState = MessageDeliveryState.SENT, failureReason = null)
              }
              msg.id in failedReasonByIdInDb && isPendingOrSending -> {
                changed = true
                msg.copy(
                  deliveryState = MessageDeliveryState.FAILED,
                  failureReason = failedReasonByIdInDb[msg.id] ?: fallbackReason,
                )
              }
              else -> msg
            }
          }
        }
        if (changed) state.copy(messagesByConversation = reconciled) else state
      }
    }
  }

  private fun triggerPendingQueuePairing() {
    if (!_uiState.value.isUnlocked || !canRunWebRtcSessionNow()) return
    engineScope.launch(Dispatchers.IO) {
      val convIds = pendingMessageRepo.getPendingMessages()
        .map { it.conversationId }
        .distinct()
      if (convIds.isEmpty()) return@launch
      withContext(Dispatchers.Main.immediate) {
        convIds.forEach { convId ->
          ensureAutoPairingForConversation(convId)
        }
      }
    }
  }

  private fun registerNetworkConnectivityObserver() {
    if (connectivityCallbackRegistered) return
    val cm = appContext.getSystemService(Context.CONNECTIVITY_SERVICE) as? ConnectivityManager ?: return
    val callback = object : ConnectivityManager.NetworkCallback() {
      override fun onAvailable(network: Network) {
        val caps = runCatching { cm.getNetworkCapabilities(network) }.getOrNull()
        if (caps?.hasTransport(NetworkCapabilities.TRANSPORT_BLUETOOTH) == true) return
        refreshLanIp()
        onSystemNetworkRestored()
      }

      override fun onLost(network: Network) {
        refreshLanIp()
        reconcileAllPeerPresences()
      }

      override fun onCapabilitiesChanged(network: Network, networkCapabilities: NetworkCapabilities) {
        if (networkCapabilities.hasTransport(NetworkCapabilities.TRANSPORT_BLUETOOTH)) return
        refreshLanIp()
        if (networkCapabilities.hasCapability(NetworkCapabilities.NET_CAPABILITY_INTERNET)) {
          onSystemNetworkRestored()
        }
      }
    }
    val wifiCallback = object : ConnectivityManager.NetworkCallback() {
      override fun onAvailable(network: Network) {
        refreshLanIp()
      }

      override fun onLost(network: Network) {
        refreshLanIp()
        reconcileAllPeerPresences()
      }
    }
    runCatching {
      cm.registerDefaultNetworkCallback(callback)
      networkCallback = callback
      val wifiRequest = NetworkRequest.Builder()
        .addTransportType(NetworkCapabilities.TRANSPORT_WIFI)
        .addTransportType(NetworkCapabilities.TRANSPORT_ETHERNET)
        .build()
      runCatching {
        cm.registerNetworkCallback(wifiRequest, wifiCallback)
        wifiNetworkCallback = wifiCallback
      }
      connectivityCallbackRegistered = true
    }.onFailure {
      networkCallback = null
      wifiNetworkCallback = null
      connectivityCallbackRegistered = false
    }
  }

  private fun unregisterNetworkConnectivityObserver() {
    val cm = appContext.getSystemService(Context.CONNECTIVITY_SERVICE) as? ConnectivityManager
    networkCallback?.let { cb -> runCatching { cm?.unregisterNetworkCallback(cb) } }
    wifiNetworkCallback?.let { cb -> runCatching { cm?.unregisterNetworkCallback(cb) } }
    networkCallback = null
    wifiNetworkCallback = null
    connectivityCallbackRegistered = false
  }

  private fun onSystemNetworkRestored() {
    engineScope.launch {
      if (!_uiState.value.isUnlocked) return@launch
      ensureStartedInBackground()
      if (_uiState.value.callState.isInCall || webRtcEngine.isCallActive) {
        webRtcEngine.triggerIceRestartForActiveCalls()
      }
      if (pendingMessageRepo.getPendingTextMessages().isNotEmpty()) {
        delay(1200L)
        if (_uiState.value.isUnlocked) {
          flushPendingTextMessages()
        }
      }
    }
  }

  private fun flushPendingOutgoingMessages(flushFiles: Boolean = false) {
    if (!_uiState.value.isUnlocked) return
    flushPendingTextMessages()
    if (flushFiles) {
      flushPendingFileMessages(countClosedChannelAsFailure = false)
    }
  }

  private fun flushPendingTextMessages() {
    if (!_uiState.value.isUnlocked) return
    if (!isFlushingTextOutgoing.compareAndSet(false, true)) {
      pendingTextFlushRequested.set(true)
      return
    }
    engineScope.launch(Dispatchers.IO) {
      var hasRemainingPending = false
      try {
        val items = pendingMessageRepo.getPendingTextMessages()
        if (items.isEmpty()) return@launch
        val deliveredIds = mutableSetOf<String>()

        items.forEach { item ->
          val conv = _uiState.value.conversations.firstOrNull { it.id == item.conversationId }
          val groupTitle = if (conv?.type == ConversationType.SWARM_GROUP) conv.title else ""
          val targetPeerKey = if (conv?.type == ConversationType.DIRECT) conv.peerId.takeIf { it.isNotBlank() } else null
          val sentDc = webRtcEngine.sendChatMessage(
            id = item.messageId,
            conversationId = item.conversationId,
            senderId = item.senderId,
            senderName = item.senderName,
            subscriberId = item.subscriberId,
            text = item.text,
            timestampMillis = item.timestampMillis,
            replyToId = item.replyToId,
            replyToSender = item.replyToSender,
            replyToPreview = item.replyToPreview,
            targetPeerKey = targetPeerKey,
          )
          val sentSig = dispatchTextOverSignaling(
            id = item.messageId,
            conversationId = item.conversationId,
            groupTitle = groupTitle,
            senderId = item.senderId,
            senderName = item.senderName,
            subscriberId = item.subscriberId,
            text = item.text,
            timestampMillis = item.timestampMillis,
            replyToId = item.replyToId,
            replyToSender = item.replyToSender,
            replyToPreview = item.replyToPreview,
          )
          if (sentDc || sentSig) {
            pendingOutgoingQueue.remove(item.messageId)
            pendingMessageRepo.updateStatus(item.messageId, PendingMessageEntity.STATUS_SENT)
            deliveredIds += item.messageId
          }
        }

        if (deliveredIds.isNotEmpty()) {
          _uiState.update { state ->
            val updatedMap = state.messagesByConversation.mapValues { (_, list) ->
              list.map { msg ->
                if (msg.id in deliveredIds &&
                  (msg.deliveryState == MessageDeliveryState.PENDING || msg.deliveryState == MessageDeliveryState.SENDING)
                ) {
                  msg.copy(deliveryState = MessageDeliveryState.SENT, failureReason = null)
                } else msg
              }
            }
            state.copy(messagesByConversation = updatedMap)
          }
          persistWorkspaceAsync()
        }
        hasRemainingPending = pendingTextFlushRequested.get() && pendingMessageRepo.getPendingTextMessages().isNotEmpty()
      } finally {
        isFlushingTextOutgoing.set(false)
        if (pendingTextFlushRequested.getAndSet(false) && hasRemainingPending && _uiState.value.isUnlocked) {
          flushPendingTextMessages()
        }
      }
    }
  }

  private fun flushPendingFileMessages(countClosedChannelAsFailure: Boolean = false) {
    if (!_uiState.value.isUnlocked) return
    if (!isFlushingFileOutgoing.compareAndSet(false, true)) {
      pendingFileFlushRequested.set(true)
      return
    }
    engineScope.launch(Dispatchers.IO) {
      var hasRemainingPending = false
      try {
        val items = pendingMessageRepo.getPendingFileMessages()
        if (items.isEmpty()) return@launch
        val deliveredIds = mutableSetOf<String>()
        val failedIds = mutableSetOf<String>()
        val errHint = stringsFor(_uiState.value.appLanguage).extra.fileSendFailedRetryHint

        for (item in items) {
          if (activeFileTransferJobs.containsKey(item.messageId)) continue
          if (item.retryCount > MAX_FILE_FLUSH_RETRIES) {
            pendingOutgoingQueue.remove(item.messageId)
            pendingMessageRepo.updateStatusAndFailure(
              messageId = item.messageId,
              status = PendingMessageEntity.STATUS_FAILED,
              retryCount = item.retryCount,
              failureReason = errHint,
            )
            pendingAttachmentBytesCache.remove(item.messageId)
            failedIds += item.messageId
            continue
          }

          val targetPeerKey = directTargetPeerKey(item.conversationId)
          val isChannelOpen = webRtcEngine.isDataChannelOpenForTarget(targetPeerKey)
          if (!isChannelOpen && !countClosedChannelAsFailure) {
            continue
          }

          val outcome = if (isChannelOpen) {
            pendingMessageRepo.updateStatus(item.messageId, PendingMessageEntity.STATUS_SENDING)
            dispatchSingleFileWithOutcome(
              messageId = item.messageId,
              conversationId = item.conversationId,
              senderId = item.senderId,
              senderName = item.senderName,
              fileId = item.fileId,
              fileName = item.fileName,
              mimeType = item.mimeType,
              sizeBytes = item.sizeBytes,
              localPathOrUri = item.localPathOrUri,
              isVoiceNote = item.isVoiceNote,
              durationSeconds = item.durationSeconds,
              timestampMillis = item.timestampMillis,
              targetPeerKey = targetPeerKey,
              isViewOnce = item.isViewOnce,
            )
          } else {
            FileTransferOutcome.CHANNEL_NOT_OPEN
          }

          when (outcome) {
            FileTransferOutcome.SENT -> {
              pendingOutgoingQueue.remove(item.messageId)
              pendingMessageRepo.updateStatus(item.messageId, PendingMessageEntity.STATUS_SENT)
              pendingAttachmentBytesCache.remove(item.messageId)
              deliveredIds += item.messageId
            }
            FileTransferOutcome.CHANNEL_NOT_OPEN -> {
              if (!countClosedChannelAsFailure) {
                val restored = item.copy(status = PendingMessageEntity.STATUS_PENDING, failureReason = null)
                pendingOutgoingQueue[item.messageId] = restored
                pendingMessageRepo.updateStatus(item.messageId, PendingMessageEntity.STATUS_PENDING)
              } else {
                val nextRetry = item.retryCount + 1
                if (nextRetry > MAX_FILE_FLUSH_RETRIES) {
                  pendingOutgoingQueue.remove(item.messageId)
                  pendingMessageRepo.updateStatusAndFailure(
                    messageId = item.messageId,
                    status = PendingMessageEntity.STATUS_FAILED,
                    retryCount = nextRetry,
                    failureReason = errHint,
                  )
                  pendingAttachmentBytesCache.remove(item.messageId)
                  failedIds += item.messageId
                } else {
                  val restored = item.copy(status = PendingMessageEntity.STATUS_PENDING, retryCount = nextRetry)
                  pendingOutgoingQueue[item.messageId] = restored
                  pendingMessageRepo.updateStatusAndRetry(item.messageId, PendingMessageEntity.STATUS_PENDING, nextRetry)
                }
              }
            }
            FileTransferOutcome.FAILED_INTERNAL_OR_SIZE -> {
              val nextRetry = item.retryCount + 1
              if (nextRetry > MAX_FILE_FLUSH_RETRIES) {
                pendingOutgoingQueue.remove(item.messageId)
                pendingMessageRepo.updateStatusAndFailure(
                  messageId = item.messageId,
                  status = PendingMessageEntity.STATUS_FAILED,
                  retryCount = nextRetry,
                  failureReason = errHint,
                )
                pendingAttachmentBytesCache.remove(item.messageId)
                failedIds += item.messageId
              } else {
                val restored = item.copy(status = PendingMessageEntity.STATUS_PENDING, retryCount = nextRetry)
                pendingOutgoingQueue[item.messageId] = restored
                pendingMessageRepo.updateStatusAndRetry(
                  messageId = item.messageId,
                  status = PendingMessageEntity.STATUS_PENDING,
                  retryCount = nextRetry,
                )
              }
            }
          }
        }

        if (deliveredIds.isNotEmpty() || failedIds.isNotEmpty()) {
          _uiState.update { state ->
            val updatedMap = state.messagesByConversation.mapValues { (_, list) ->
              list.map { msg ->
                val isPendingOrSending = msg.deliveryState == MessageDeliveryState.PENDING ||
                  msg.deliveryState == MessageDeliveryState.SENDING
                when {
                  msg.id in deliveredIds && isPendingOrSending ->
                    msg.copy(deliveryState = MessageDeliveryState.SENT, failureReason = null)
                  msg.id in failedIds && isPendingOrSending ->
                    msg.copy(deliveryState = MessageDeliveryState.FAILED, failureReason = errHint)
                  else -> msg
                }
              }
            }
            state.copy(messagesByConversation = updatedMap)
          }
          if (failedIds.isNotEmpty()) {
            setStatusBanner(errHint)
          }
          persistWorkspaceAsync()
        }
        hasRemainingPending = pendingFileFlushRequested.get() && pendingMessageRepo.getPendingFileMessages().isNotEmpty()
      } finally {
        isFlushingFileOutgoing.set(false)
        if (pendingFileFlushRequested.getAndSet(false) && hasRemainingPending && _uiState.value.isUnlocked) {
          flushPendingFileMessages(countClosedChannelAsFailure = false)
        }
        evaluateBackgroundPowerState()
      }
    }
  }

  private fun ensureAutoPairingForConversation(conversationId: String) {
    val state = _uiState.value
    if (!state.isUnlocked || !canRunWebRtcSessionNow()) return
    val conv = state.conversations.firstOrNull { it.id == conversationId } ?: return
    val targetPeers = when (conv.type) {
      ConversationType.DIRECT -> listOfNotNull(conv.peerId.takeIf { it.isNotBlank() })
      ConversationType.SWARM_GROUP -> conv.members
        .map { it.peerId }
        .filter { it.isNotBlank() && !it.equals(state.myPeerId, ignoreCase = true) }
    }
    if (targetPeers.isEmpty()) return

    val now = System.currentTimeMillis()
    targetPeers.forEach { peerId ->
      if (webRtcEngine.isPeerDataChannelOpen(peerId)) return@forEach
      val lastAttempt = autoPairingInFlight[peerId] ?: 0L
      if (now - lastAttempt < AUTO_PAIR_COOLDOWN_MS) return@forEach

      autoPairingInFlight[peerId] = now
      peerOfferConversationMap[peerId] = conversationId
      pendingMeshTargetPeerId = peerId

      val contact = state.contacts.firstOrNull { it.peerId.equals(peerId, ignoreCase = true) }
      contact?.publicKeyBase64?.takeIf { it.isNotBlank() }?.let { pubKey ->
        meshTargetPublicKeys[peerId] = pubKey
        pendingMeshTargetPublicKey = pubKey
      }

      val lanPeer = state.lanDiscoveredPeers.firstOrNull { it.peerId.equals(peerId, ignoreCase = true) }
        ?: contact?.takeIf { !it.lastKnownLanIp.isNullOrBlank() }
      val lanIp = lanPeer?.lastKnownLanIp
      val hasSignalingReady = meshSignaling.hasAnyConnectedRelay() ||
        wsTransport.isConnected ||
        localWsServer.hasConnectedClients()

      if (!lanIp.isNullOrBlank() && !wsTransport.isConnected) {
        if (peerId !in pendingAutoOfferPeers) {
          pendingAutoOfferPeers.add(peerId)
        }
        webRtcEngine.upnpPortMapper.ensurePortMappedAsync()
        wsTransport.connect("ws://$lanIp:${lanPeer.lanWsPort}")
      } else if (hasSignalingReady) {
        webRtcEngine.upnpPortMapper.ensurePortMappedAsync()
        webRtcEngine.createOffer(isRenegotiation = false, peerKey = peerId)
      }
    }
  }

  fun closeUpnpMapping() {
    webRtcEngine.upnpPortMapper.closePortMapping()
  }

  fun cleanupTransientUiOnDestroy() {
    bannerDismissJob?.cancel()
    bannerDismissJob = null
    statusBannerDismissJob?.cancel()
    statusBannerDismissJob = null
    localTypingIdleJob?.cancel()
    localTypingIdleJob = null
    persistDebounceJob?.cancel()
    persistDebounceJob = null
    remoteTypingExpiryJobs.values.forEach { it.cancel() }
    remoteTypingExpiryJobs.clear()
    val nowMs = System.currentTimeMillis()
    processedReactionEvents.entries.removeIf { nowMs - it.value > 5 * 60_000L }
    if (processedReactionEvents.size > 300) {
      processedReactionEvents.clear()
    }
    if (activeFileTransferJobs.isEmpty()) {
      pendingAttachmentBytesCache.clear()
    }
    engineScope.launch(Dispatchers.IO) {
      runCatching { persistWorkspaceImmediate() }
    }
    if (_uiState.value.voiceRecording.isRecording) {
      cancelVoiceRecording()
    }
    if (!uiStateSnapshotIsBusy()) {
      disappearingCleanupJob?.cancel()
      disappearingCleanupJob = null
      presenceWatchdogJob?.cancel()
      presenceWatchdogJob = null
    }
    if (!_uiState.value.callState.isInCall) {
      webRtcEngine.stopAudioWatchdog()
      webRtcEngine.forceReleaseAudio()
      notificationAdapter.stopIncomingCallAlert()
    }
  }

  private fun uiStateSnapshotIsBusy(): Boolean =
    _uiState.value.callState.isInCall || isCallInProgress() || hasActiveFileTransfer()

  // ===================== Telecom ConnectionService Integration =====================

  private fun ensureTelecomPhoneAccountRegistered(): Boolean {
    val tm = telecomManager ?: return false
    if (Build.VERSION.SDK_INT < Build.VERSION_CODES.O) return false
    return runCatching {
      val account = PhoneAccount.builder(phoneAccountHandle, "Kaiba Cell")
        .addSupportedUriScheme(KAIBA_CALL_URI_SCHEME)
        .addSupportedUriScheme(PhoneAccount.SCHEME_SIP)
        .setCapabilities(
          PhoneAccount.CAPABILITY_SELF_MANAGED or PhoneAccount.CAPABILITY_SUPPORTS_VIDEO_CALLING
        )
        .build()
      tm.registerPhoneAccount(account)
      true
    }.getOrElse { err ->
      Log.w("KaibaCellEngine", "PhoneAccount registration skipped: ${err.message}")
      false
    }
  }

  private fun buildTelecomCallUri(peerId: String, displayName: String): Uri {
    val sanitized = peerId.trim().ifBlank { displayName.trim() }.ifBlank { "peer" }
      .replace(Regex("[^a-zA-Z0-9._-]"), "_")
      .take(48)
    return Uri.fromParts(KAIBA_CALL_URI_SCHEME, sanitized, null)
  }

  @SuppressLint("MissingPermission")
  private fun placeTelecomOutgoingCall(
    callId: String,
    peerId: String,
    peerName: String,
    conversationId: String,
    isVideo: Boolean,
  ) {
    if (Build.VERSION.SDK_INT < Build.VERSION_CODES.O) return
    val tm = telecomManager ?: return
    if (!ensureTelecomPhoneAccountRegistered()) return
    runCatching {
      val callUri = buildTelecomCallUri(peerId, peerName)
      val callExtras = Bundle().apply {
        putString(KaibaConnectionService.EXTRA_CALL_ID, callId)
        putString(KaibaConnectionService.EXTRA_PEER_ID, peerId)
        putString(KaibaConnectionService.EXTRA_DISPLAY_NAME, peerName)
        putBoolean(KaibaConnectionService.EXTRA_IS_VIDEO, isVideo)
        putString(KaibaConnectionService.EXTRA_CONVERSATION_ID, conversationId)
      }
      val extras = Bundle().apply {
        putParcelable(TelecomManager.EXTRA_PHONE_ACCOUNT_HANDLE, phoneAccountHandle)
        putInt(
          TelecomManager.EXTRA_START_CALL_WITH_VIDEO_STATE,
          if (isVideo) VideoProfile.STATE_BIDIRECTIONAL else VideoProfile.STATE_AUDIO_ONLY,
        )
        putBundle(TelecomManager.EXTRA_OUTGOING_CALL_EXTRAS, callExtras)
        putAll(callExtras)
      }
      if (tm.isOutgoingCallPermitted(phoneAccountHandle)) {
        tm.placeCall(callUri, extras)
      } else {
        Log.w("KaibaCellEngine", "Telecom outgoing call not permitted; continuing via WebRTC")
      }
    }.onFailure { err ->
      Log.w("KaibaCellEngine", "Telecom placeCall failed safely: ${err.message}")
    }
  }

  private fun addTelecomIncomingCall(
    callId: String,
    peerId: String,
    callerName: String,
    conversationId: String,
    isVideo: Boolean,
  ) {
    if (Build.VERSION.SDK_INT < Build.VERSION_CODES.O) return
    val tm = telecomManager ?: return
    if (!ensureTelecomPhoneAccountRegistered()) return
    runCatching {
      val callerUri = buildTelecomCallUri(peerId, callerName)
      val extras = Bundle().apply {
        putParcelable(TelecomManager.EXTRA_INCOMING_CALL_ADDRESS, callerUri)
        putInt(
          TelecomManager.EXTRA_INCOMING_VIDEO_STATE,
          if (isVideo) VideoProfile.STATE_BIDIRECTIONAL else VideoProfile.STATE_AUDIO_ONLY,
        )
        putString(KaibaConnectionService.EXTRA_CALL_ID, callId)
        putString(KaibaConnectionService.EXTRA_PEER_ID, peerId)
        putString(KaibaConnectionService.EXTRA_DISPLAY_NAME, callerName)
        putBoolean(KaibaConnectionService.EXTRA_IS_VIDEO, isVideo)
        putString(KaibaConnectionService.EXTRA_CONVERSATION_ID, conversationId)
      }
      if (tm.isIncomingCallPermitted(phoneAccountHandle)) {
        tm.addNewIncomingCall(phoneAccountHandle, extras)
      } else {
        Log.w("KaibaCellEngine", "Telecom incoming call not permitted; keeping custom alert")
      }
    }.onFailure { err ->
      Log.w("KaibaCellEngine", "Telecom addNewIncomingCall failed safely: ${err.message}")
    }
  }

  fun attachTelecomConnection(callId: String, connection: KaibaConnection) {
    val cleanId = callId.trim()
    if (cleanId.isNotBlank()) {
      activeTelecomConnections[cleanId] = connection
    }
    activeTelecomConnection = connection

    val state = _uiState.value
    val call = state.callState
    val prompt = state.incomingCallPrompt
    when {
      connection.isOutgoing &&
        (call.lifecycleState == CallLifecycleState.IDLE ||
          (cleanId.isNotBlank() && call.pendingCallId.isNotBlank() && call.pendingCallId != cleanId)) -> {
        connection.disconnectFromEngine(DisconnectCause.CANCELED)
      }
      !connection.isOutgoing &&
        call.lifecycleState == CallLifecycleState.IDLE &&
        prompt == null -> {
        connection.disconnectFromEngine(DisconnectCause.CANCELED)
      }
      call.lifecycleState == CallLifecycleState.CONNECTED &&
        (cleanId.isBlank() || call.pendingCallId.isBlank() || call.pendingCallId == cleanId) -> {
        connection.markActiveFromEngine(preferSpeaker = call.isSpeakerOn)
      }
      connection.isOutgoing && call.lifecycleState == CallLifecycleState.CALLING -> {
        connection.markDialingFromEngine(preferSpeaker = call.requestedVideoCall || call.isSpeakerOn)
      }
    }
  }

  fun onTelecomConnectionDestroyed(callId: String, connection: KaibaConnection) {
    val cleanId = callId.trim()
    if (cleanId.isNotBlank()) {
      activeTelecomConnections.remove(cleanId, connection)
    }
    if (activeTelecomConnection === connection) {
      activeTelecomConnection = activeTelecomConnections.values.firstOrNull()
    }
  }

  fun hasActiveTelecomConnection(): Boolean =
    activeTelecomConnections.isNotEmpty() ||
      activeTelecomConnection != null ||
      KaibaConnectionService.hasAnyActiveConnection()

  fun forceDisconnectAllTelecomConnections(causeCode: Int = DisconnectCause.LOCAL) {
    disconnectTelecomConnections(causeCode = causeCode, targetCallId = null)
    KaibaConnectionService.forceDisconnectAll(appContext, causeCode)
    KaibaConnectionService.stopServiceIfIdle(appContext)
  }

  fun clearAllCallNotificationsAndOverlays() {
    runCatching { notificationAdapter.stopIncomingCallAlert() }
    runCatching { IncomingCallFloatingOverlay.dismiss(appContext) }
    runCatching {
      NotificationManagerCompat.from(appContext).cancel(DeviceNotificationAdapter.CALL_NOTIFICATION_ID)
    }
    runCatching {
      NotificationManagerCompat.from(appContext).cancelAll()
    }
  }

  private fun getTelecomConnection(callId: String?): KaibaConnection? {
    val cleanId = callId?.trim().orEmpty()
    return if (cleanId.isNotBlank()) {
      activeTelecomConnections[cleanId] ?: activeTelecomConnection
    } else {
      activeTelecomConnection
    }
  }

  private fun disconnectTelecomConnections(
    causeCode: Int = DisconnectCause.LOCAL,
    targetCallId: String? = null,
  ) {
    val cleanId = targetCallId?.trim().orEmpty()
    if (cleanId.isNotBlank()) {
      activeTelecomConnections.remove(cleanId)?.let { conn ->
        if (activeTelecomConnection === conn) {
          activeTelecomConnection = null
        }
        conn.forceDisconnect(causeCode)
      }
      KaibaConnectionService.stopServiceIfIdle(appContext)
      return
    }
    val all = activeTelecomConnections.values.toMutableList()
    activeTelecomConnection?.let { current ->
      if (all.none { it === current }) all += current
    }
    activeTelecomConnections.clear()
    activeTelecomConnection = null
    all.forEach { it.forceDisconnect(causeCode) }
    KaibaConnectionService.forceDisconnectAll(appContext, causeCode)
    KaibaConnectionService.stopServiceIfIdle(appContext)
  }

  fun onTelecomShowIncomingCallUi(callId: String) {
    val state = _uiState.value
    val prompt = state.incomingCallPrompt ?: return
    if (callId.isNotBlank() && prompt.callId.isNotBlank() && prompt.callId != callId) return
    // Custom CallStyle notification and in-app incoming screen are already driven by handleIncomingCallInvite.
  }

  fun onTelecomAnswerCall(callId: String) {
    engineScope.launch {
      val prompt = _uiState.value.incomingCallPrompt ?: return@launch
      if (callId.isNotBlank() && prompt.callId.isNotBlank() && prompt.callId != callId) return@launch
      acceptIncomingCall()
    }
  }

  fun onTelecomRejectCall(callId: String) {
    engineScope.launch {
      val prompt = _uiState.value.incomingCallPrompt ?: return@launch
      if (callId.isNotBlank() && prompt.callId.isNotBlank() && prompt.callId != callId) return@launch
      declineIncomingCall()
    }
  }

  fun onTelecomDisconnectCall(callId: String) {
    engineScope.launch {
      val call = _uiState.value.callState
      if (call.lifecycleState == CallLifecycleState.IDLE) return@launch
      if (callId.isNotBlank() && call.pendingCallId.isNotBlank() && call.pendingCallId != callId) return@launch
      endCall()
    }
  }

  fun onTelecomAbortCall(callId: String) {
    engineScope.launch {
      val call = _uiState.value.callState
      if (call.lifecycleState == CallLifecycleState.IDLE) return@launch
      if (callId.isNotBlank() && call.pendingCallId.isNotBlank() && call.pendingCallId != callId) return@launch
      endCall()
    }
  }

  fun onTelecomAudioStateChanged(callId: String, isSpeakerOn: Boolean) {
    engineScope.launch {
      val call = _uiState.value.callState
      if (!call.isInCall) return@launch
      if (callId.isNotBlank() && call.pendingCallId.isNotBlank() && call.pendingCallId != callId) return@launch
      if (call.isSpeakerOn != isSpeakerOn) {
        _uiState.update { state ->
          state.copy(callState = state.callState.copy(isSpeakerOn = isSpeakerOn))
        }
      }
    }
  }

  fun shutdown() {
    disconnectTelecomConnections(DisconnectCause.LOCAL)
    unregisterNetworkConnectivityObserver()
    callTimerJob?.cancel()
    callTimeoutJob?.cancel()
    ringingTimeoutJob?.cancel()
    incomingConnectTimeoutJob?.cancel()
    mediaActivationJob?.cancel()
    voiceRecTimerJob?.cancel()
    bannerDismissJob?.cancel()
    statusBannerDismissJob?.cancel()
    groupCallNoticeJob?.cancel()
    localTypingIdleJob?.cancel()
    disappearingCleanupJob?.cancel()
    disappearingCleanupJob = null
    presenceWatchdogJob?.cancel()
    presenceWatchdogJob = null
    audioWatchdogJob?.cancel()
    audioWatchdogJob = null
    remoteTypingExpiryJobs.values.forEach { it.cancel() }
    remoteTypingExpiryJobs.clear()
    voiceRecorder.stopAndDiscard()
    voicePlayer.release()
    notificationAdapter.stopAllAlerts()
    lanDiscovery.dispose()
    wsTransport.dispose()
    localWsServer.dispose()
    meshSignaling.dispose()
    webRtcEngine.dispose()
    runCatching { engineScope.cancel() }
    synchronized(Companion) {
      if (instance === this) {
        instance = null
      }
    }
  }
}
