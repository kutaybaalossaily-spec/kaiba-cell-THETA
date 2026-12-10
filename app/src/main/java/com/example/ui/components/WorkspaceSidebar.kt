package com.example.ui.components

import androidx.compose.animation.AnimatedVisibility
import androidx.compose.animation.expandVertically
import androidx.compose.animation.fadeIn
import androidx.compose.animation.fadeOut
import androidx.compose.animation.shrinkVertically
import androidx.compose.foundation.BorderStroke
import androidx.compose.foundation.ExperimentalFoundationApi
import androidx.compose.foundation.background
import androidx.compose.foundation.clickable
import androidx.compose.foundation.combinedClickable
import androidx.compose.foundation.interaction.MutableInteractionSource
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Box
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.PaddingValues
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.Spacer
import androidx.compose.foundation.layout.fillMaxHeight
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.height
import androidx.compose.foundation.layout.heightIn
import androidx.compose.foundation.layout.navigationBarsPadding
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.size
import androidx.compose.foundation.layout.width
import androidx.compose.foundation.lazy.LazyColumn
import androidx.compose.foundation.lazy.items
import androidx.compose.foundation.shape.CircleShape
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.foundation.text.BasicTextField
import androidx.compose.material.icons.Icons
import androidx.compose.material.icons.automirrored.rounded.VolumeOff
import androidx.compose.material.icons.outlined.People
import androidx.compose.material.icons.rounded.Block
import androidx.compose.material.icons.rounded.Check
import androidx.compose.material.icons.rounded.Close
import androidx.compose.material.icons.rounded.DarkMode
import androidx.compose.material.icons.rounded.DoneAll
import androidx.compose.material.icons.rounded.ExpandLess
import androidx.compose.material.icons.rounded.ExpandMore
import androidx.compose.material.icons.rounded.GroupAdd
import androidx.compose.material.icons.rounded.Hub
import androidx.compose.material.icons.rounded.Language
import androidx.compose.material.icons.rounded.LightMode
import androidx.compose.material.icons.rounded.NotificationsActive
import androidx.compose.material.icons.rounded.PersonAdd
import androidx.compose.material.icons.rounded.PushPin
import androidx.compose.material.icons.rounded.QrCode2
import androidx.compose.material.icons.rounded.Search
import androidx.compose.material.icons.rounded.Settings
import androidx.compose.material.icons.rounded.Wifi
import androidx.compose.material3.Button
import androidx.compose.material3.ButtonDefaults
import androidx.compose.material3.ExperimentalMaterial3Api
import androidx.compose.material3.HorizontalDivider
import androidx.compose.material3.Icon
import androidx.compose.material3.IconButton
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.ModalBottomSheet
import androidx.compose.material3.OutlinedButton
import androidx.compose.material3.OutlinedTextFieldDefaults
import androidx.compose.material3.Surface
import androidx.compose.material3.Text
import androidx.compose.material3.TextButton
import androidx.compose.material3.rememberModalBottomSheetState
import androidx.compose.runtime.Composable
import androidx.compose.runtime.getValue
import androidx.compose.runtime.key
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.setValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.draw.clip
import androidx.compose.ui.graphics.SolidColor
import androidx.compose.ui.platform.testTag
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.text.input.VisualTransformation
import androidx.compose.ui.text.style.TextAlign
import androidx.compose.ui.text.style.TextOverflow
import androidx.compose.ui.unit.dp
import com.example.crypto.DecentralizedIdentityCrypto
import com.example.model.AppLanguage
import com.example.model.AppThemeMode
import com.example.model.ConversationThread
import com.example.model.ConversationType
import com.example.model.DecentralizedPeer
import com.example.model.MirsalUiState
import com.example.model.PendingRequest
import com.example.model.PresenceStatus
import com.example.model.SignalingListenerStatus
import com.example.ui.theme.LocalStrings
import com.example.ui.theme.MirsalTheme
import com.example.ui.theme.formatCleanConversationPreview
import com.example.ui.theme.formatLocalizedTime
import com.example.ui.theme.listenerStatusLabel

@OptIn(ExperimentalMaterial3Api::class)
@Composable
fun WorkspaceSidebar(
  uiState: MirsalUiState,
  conversations: List<ConversationThread> = uiState.conversations,
  onCyclePresence: () -> Unit,
  onOpenAddContact: () -> Unit,
  onOpenContacts: () -> Unit = {},
  onOpenQr: () -> Unit,
  onOpenCreateSwarm: () -> Unit,
  onOpenSettings: () -> Unit,
  onToggleThemeMode: () -> Unit,
  onToggleLanguage: () -> Unit,
  onSearchQueryChange: (String) -> Unit,
  onAddPeerOrStartChat: (String, (String?) -> Unit) -> Unit,
  onSelectConversation: (String) -> Unit,
  onTogglePinConversation: (String) -> Unit = {},
  onMarkAllAsRead: () -> Unit = {},
  onAcceptPendingRequest: (String) -> Unit,
  onDeclinePendingRequest: (String) -> Unit,
  onBlockPendingRequest: (String) -> Unit,
  onCallLanPeer: (DecentralizedPeer) -> Unit,
  modifier: Modifier = Modifier,
) {
  var pendingExpanded by remember { mutableStateOf(true) }
  var lanPeersExpanded by remember { mutableStateOf(false) }
  var addPeerFeedback by remember { mutableStateOf<String?>(null) }
  var actionTargetConversation by remember { mutableStateOf<ConversationThread?>(null) }

  val colors = MirsalTheme.colors
  val strings = LocalStrings.current

  val filteredConversations = remember(conversations, uiState.searchQuery) {
    val q = uiState.searchQuery.trim()
    val uniqueConvs = conversations
      .distinctBy { it.id }
      .sortedWith(
        compareByDescending<ConversationThread> { it.isPinned }
          .thenByDescending { it.lastTimestampMillis }
      )
    if (q.isEmpty()) uniqueConvs
    else uniqueConvs.filter {
      it.title.contains(q, ignoreCase = true) ||
        it.peerId.contains(q, ignoreCase = true) ||
        it.alias.contains(q, ignoreCase = true) ||
        it.lastMessagePreview.contains(q, ignoreCase = true)
    }
  }
  val totalUnreadCount = remember(conversations) {
    conversations.sumOf { it.unreadCount }
  }

  val avatarByPeerId = remember(uiState.contacts) {
    uiState.contacts.associate { it.peerId.lowercase() to it.avatarBase64 }
  }

  val looksLikeDirectInvite = remember(uiState.searchQuery) {
    val q = uiState.searchQuery.trim()
    DecentralizedIdentityCrypto.isValid40HexPeerId(q) ||
      q.startsWith("@") ||
      q.startsWith("MRSL-PEER:") ||
      q.startsWith("https://kaibacell.app/", ignoreCase = true) ||
      q.startsWith("kaibacell://", ignoreCase = true)
  }

  val showLanBanner = (uiState.signaling.isLocalNetworkConnected || uiState.signaling.localLanIp != "127.0.0.1") &&
    uiState.lanDiscoveredPeers.isNotEmpty()

  Column(
    modifier = modifier
      .fillMaxHeight()
      .background(colors.surface),
  ) {
    // Unified Compact Network & LAN Status Strip
    val isCustomBootstrapConnected =
      uiState.signaling.customBootstrapUrl.isNotBlank() && uiState.signaling.isWsConnected
    val customHostLabel = remember(uiState.signaling.customBootstrapUrl) {
      uiState.signaling.customBootstrapUrl
        .removePrefix("wss://")
        .removePrefix("ws://")
        .substringBefore('/')
        .take(26)
    }
    val (netBarFg, netBarBg, netBarText) = when {
      isCustomBootstrapConnected -> Triple(
        colors.accentLavender,
        colors.accentLavenderSurface,
        if (customHostLabel.isNotBlank()) {
          "${strings.extra.customBootstrapConnectedLabel} • \u2066$customHostLabel\u2069"
        } else {
          strings.extra.customBootstrapConnectedLabel
        },
      )
      showLanBanner && uiState.signaling.listenerStatus == SignalingListenerStatus.CONNECTED -> Triple(
        colors.statusConnected,
        colors.statusConnectedBg,
        "${strings.extra.defaultNetworkConnectedLabel} • ${strings.lanPeersTitle(uiState.lanDiscoveredPeers.size)}",
      )
      showLanBanner -> Triple(
        colors.statusConnected,
        colors.statusConnectedBg,
        strings.lanPeersTitle(uiState.lanDiscoveredPeers.size),
      )
      uiState.signaling.listenerStatus == SignalingListenerStatus.CONNECTED -> Triple(
        colors.statusConnected,
        colors.statusConnectedBg,
        strings.extra.defaultNetworkConnectedLabel,
      )
      uiState.signaling.listenerStatus == SignalingListenerStatus.RECONNECTING -> Triple(
        colors.statusWarning,
        colors.statusWarningBg,
        listenerStatusLabel(uiState.signaling.listenerStatus, uiState.appLanguage),
      )
      else -> Triple(
        colors.textSecondary,
        colors.cardElevated,
        listenerStatusLabel(uiState.signaling.listenerStatus, uiState.appLanguage),
      )
    }

    Surface(
      color = netBarBg,
      border = BorderStroke(1.dp, netBarFg.copy(alpha = 0.42f)),
      shape = RoundedCornerShape(12.dp),
      modifier = Modifier
        .fillMaxWidth()
        .padding(horizontal = 12.dp, vertical = 6.dp)
        .testTag("main_network_status_bar"),
    ) {
      Column(modifier = Modifier.fillMaxWidth()) {
        Row(
          modifier = Modifier
            .fillMaxWidth()
            .then(
              if (showLanBanner) {
                Modifier
                  .heightIn(min = 48.dp)
                  .clip(RoundedCornerShape(12.dp))
                  .clickable { lanPeersExpanded = !lanPeersExpanded }
                  .testTag("lan_peers_dropdown_toggle")
              } else {
                Modifier.heightIn(min = 34.dp)
              },
            )
            .padding(horizontal = 10.dp, vertical = 6.dp),
          verticalAlignment = Alignment.CenterVertically,
          horizontalArrangement = Arrangement.spacedBy(8.dp),
        ) {
          Icon(
            imageVector = if (showLanBanner) Icons.Rounded.Wifi else Icons.Rounded.Hub,
            contentDescription = null,
            tint = netBarFg,
            modifier = Modifier.size(16.dp),
          )
          Text(
            text = netBarText,
            style = MaterialTheme.typography.labelMedium,
            fontWeight = FontWeight.SemiBold,
            color = netBarFg,
            maxLines = 1,
            overflow = TextOverflow.Ellipsis,
            modifier = Modifier.weight(1f),
          )
          if (showLanBanner) {
            Surface(
              shape = CircleShape,
              color = colors.statusConnected,
            ) {
              Text(
                text = uiState.lanDiscoveredPeers.size.toString(),
                style = MaterialTheme.typography.labelSmall,
                fontWeight = FontWeight.Bold,
                color = colors.onAccent,
                modifier = Modifier.padding(horizontal = 7.dp, vertical = 2.dp),
              )
            }
            Icon(
              imageVector = if (lanPeersExpanded) Icons.Rounded.ExpandLess else Icons.Rounded.ExpandMore,
              contentDescription = strings.extra.lanNearbyBannerText,
              tint = netBarFg,
              modifier = Modifier.size(18.dp),
            )
          }
        }

        AnimatedVisibility(
          visible = showLanBanner && lanPeersExpanded,
          enter = expandVertically() + fadeIn(),
          exit = shrinkVertically() + fadeOut(),
        ) {
          Column(
            modifier = Modifier
              .padding(horizontal = 10.dp)
              .padding(bottom = 8.dp),
            verticalArrangement = Arrangement.spacedBy(6.dp),
          ) {
            uiState.lanDiscoveredPeers.forEach { peer ->
              key(peer.peerId) {
                Surface(
                  shape = RoundedCornerShape(12.dp),
                  color = colors.card.copy(alpha = 0.96f),
                  border = BorderStroke(1.dp, colors.border),
                  modifier = Modifier
                    .fillMaxWidth()
                    .heightIn(min = 48.dp)
                    .clip(RoundedCornerShape(12.dp))
                    .clickable {
                      lanPeersExpanded = false
                      onCallLanPeer(peer)
                    }
                    .testTag("lan_peer_item_${peer.peerId}"),
                ) {
                  Row(
                    modifier = Modifier.padding(horizontal = 12.dp, vertical = 8.dp),
                    verticalAlignment = Alignment.CenterVertically,
                    horizontalArrangement = Arrangement.spacedBy(10.dp),
                  ) {
                    PeerAvatar(
                      title = peer.displayName,
                      seed = peer.peerId,
                      avatarBase64 = avatarByPeerId[peer.peerId.lowercase()],
                      presence = PresenceStatus.ONLINE,
                      size = 36.dp,
                      borderColor = colors.card,
                    )
                    Column(modifier = Modifier.weight(1f), verticalArrangement = Arrangement.spacedBy(2.dp)) {
                      Text(
                        text = peer.displayName,
                        style = MaterialTheme.typography.titleSmall,
                        color = colors.textPrimary,
                        fontWeight = FontWeight.SemiBold,
                        maxLines = 1,
                        overflow = TextOverflow.Ellipsis,
                      )
                      Text(
                        text = "\u2066${peer.lastKnownLanIp.orEmpty()}:${peer.lanWsPort}\u2069",
                        style = MaterialTheme.typography.labelSmall,
                        color = colors.textSecondary,
                        maxLines = 1,
                        overflow = TextOverflow.Ellipsis,
                      )
                    }
                    Text(
                      text = strings.extra.lanNearbyTapHint,
                      style = MaterialTheme.typography.labelSmall,
                      color = colors.statusConnected,
                      fontWeight = FontWeight.Bold,
                    )
                  }
                }
              }
            }
          }
        }
      }
    }

    // Compact Top Profile Header
    Surface(
      color = colors.card,
      border = BorderStroke(1.dp, colors.divider),
      shadowElevation = if (colors.isDark) 0.dp else 1.dp,
    ) {
      Column(
        modifier = Modifier
          .fillMaxWidth()
          .padding(horizontal = 12.dp, vertical = 8.dp),
        verticalArrangement = Arrangement.spacedBy(8.dp),
      ) {
        Row(
          modifier = Modifier.fillMaxWidth(),
          verticalAlignment = Alignment.CenterVertically,
          horizontalArrangement = Arrangement.spacedBy(10.dp),
        ) {
          PeerAvatar(
            title = uiState.displayName.ifBlank { strings.defaultUserName },
            seed = uiState.myPeerId,
            imageUri = uiState.profileImageUri,
            presence = uiState.presence,
            isGroup = false,
            size = 44.dp,
            borderColor = colors.card,
            modifier = Modifier
              .clip(CircleShape)
              .clickable(onClick = onCyclePresence)
              .testTag("profile_avatar_presence"),
          )

          Column(modifier = Modifier.weight(1f), verticalArrangement = Arrangement.spacedBy(4.dp)) {
            Text(
              text = uiState.displayName.ifBlank { strings.defaultUserName },
              style = MaterialTheme.typography.titleMedium,
              fontWeight = FontWeight.Bold,
              color = colors.textPrimary,
              maxLines = 1,
              overflow = TextOverflow.Ellipsis,
            )
            Row(
              verticalAlignment = Alignment.CenterVertically,
              horizontalArrangement = Arrangement.spacedBy(6.dp),
            ) {
              PresenceChip(
                presence = uiState.presence,
                language = uiState.appLanguage,
                onClick = onCyclePresence,
              )
              if (uiState.alias.isNotBlank()) {
                Text(
                  text = "\u2066@${uiState.alias}\u2069",
                  style = MaterialTheme.typography.labelSmall,
                  color = colors.accentSky,
                  fontWeight = FontWeight.Medium,
                  maxLines = 1,
                  overflow = TextOverflow.Ellipsis,
                  modifier = Modifier.weight(1f, fill = false),
                )
              }
            }
          }

          Row(verticalAlignment = Alignment.CenterVertically) {
            IconButton(
              onClick = onToggleThemeMode,
              modifier = Modifier.size(48.dp).testTag("sidebar_theme_toggle"),
            ) {
              Icon(
                imageVector = if (uiState.themeMode == AppThemeMode.DARK) Icons.Rounded.LightMode else Icons.Rounded.DarkMode,
                contentDescription = if (uiState.themeMode == AppThemeMode.DARK) strings.switchToLightDesc else strings.switchToDarkDesc,
                tint = colors.accentTeal,
                modifier = Modifier.size(20.dp),
              )
            }
            IconButton(
              onClick = onToggleLanguage,
              modifier = Modifier.size(48.dp).testTag("sidebar_language_toggle"),
            ) {
              Icon(
                imageVector = Icons.Rounded.Language,
                contentDescription = strings.languageSectionTitle,
                tint = colors.accentSky,
                modifier = Modifier.size(20.dp),
              )
            }
            IconButton(
              onClick = onOpenSettings,
              modifier = Modifier.size(48.dp).testTag("sidebar_settings_button"),
            ) {
              Icon(
                imageVector = Icons.Rounded.Settings,
                contentDescription = strings.settingsDesc,
                tint = colors.textSecondary,
                modifier = Modifier.size(20.dp),
              )
            }
          }
        }

        // Compact Action Row: Add Contact + New Swarm + My QR
        Row(
          modifier = Modifier.fillMaxWidth(),
          horizontalArrangement = Arrangement.spacedBy(6.dp),
          verticalAlignment = Alignment.CenterVertically,
        ) {
          Button(
            onClick = onOpenAddContact,
            colors = ButtonDefaults.buttonColors(
              containerColor = colors.accentTeal,
              contentColor = colors.onAccent,
            ),
            shape = RoundedCornerShape(11.dp),
            contentPadding = PaddingValues(horizontal = 10.dp),
            modifier = Modifier
              .weight(1f)
              .height(48.dp)
              .testTag("open_add_contact_button"),
          ) {
            Icon(Icons.Rounded.PersonAdd, contentDescription = null, modifier = Modifier.size(16.dp))
            Spacer(modifier = Modifier.width(5.dp))
            Text(
              text = strings.extra.addContactBtn,
              style = MaterialTheme.typography.labelLarge,
              fontWeight = FontWeight.Bold,
              maxLines = 1,
              overflow = TextOverflow.Ellipsis,
            )
          }

          OutlinedButton(
            onClick = onOpenCreateSwarm,
            shape = RoundedCornerShape(11.dp),
            border = BorderStroke(1.dp, colors.accentLavender.copy(alpha = 0.55f)),
            contentPadding = PaddingValues(horizontal = 10.dp),
            modifier = Modifier
              .height(48.dp)
              .testTag("sidebar_new_swarm_button"),
          ) {
            Icon(Icons.Rounded.GroupAdd, contentDescription = strings.swarmShort, tint = colors.accentLavender, modifier = Modifier.size(16.dp))
            Spacer(modifier = Modifier.width(4.dp))
            Text(
              text = strings.swarmShort,
              style = MaterialTheme.typography.labelMedium,
              color = colors.accentLavender,
              fontWeight = FontWeight.SemiBold,
              maxLines = 1,
            )
          }

          Surface(
            shape = RoundedCornerShape(11.dp),
            color = colors.cardElevated,
            border = BorderStroke(1.dp, colors.border),
            modifier = Modifier
              .size(48.dp)
              .clip(RoundedCornerShape(11.dp))
              .clickable(onClick = onOpenQr)
              .testTag("sidebar_qr_button"),
          ) {
            Box(contentAlignment = Alignment.Center) {
              Icon(Icons.Rounded.QrCode2, contentDescription = strings.qrShort, tint = colors.accentSky, modifier = Modifier.size(20.dp))
            }
          }
        }
      }
    }

    // Compact Search Bar + Full-Width-Label Contacts Button
    Column(
      modifier = Modifier
        .fillMaxWidth()
        .padding(horizontal = 12.dp, vertical = 8.dp),
      verticalArrangement = Arrangement.spacedBy(6.dp),
    ) {
      Row(
        modifier = Modifier.fillMaxWidth(),
        verticalAlignment = Alignment.CenterVertically,
        horizontalArrangement = Arrangement.spacedBy(6.dp),
      ) {
        val searchInteraction = remember { MutableInteractionSource() }
        @OptIn(ExperimentalMaterial3Api::class)
        BasicTextField(
          value = uiState.searchQuery,
          onValueChange = {
            onSearchQueryChange(it)
            addPeerFeedback = null
          },
          singleLine = true,
          textStyle = MaterialTheme.typography.bodyMedium.copy(color = colors.textPrimary),
          cursorBrush = SolidColor(colors.accentTeal),
          interactionSource = searchInteraction,
          modifier = Modifier
            .weight(1f)
            .heightIn(min = 48.dp)
            .testTag("sidebar_search_input"),
        ) { innerTextField ->
          OutlinedTextFieldDefaults.DecorationBox(
            value = uiState.searchQuery,
            innerTextField = innerTextField,
            enabled = true,
            singleLine = true,
            visualTransformation = VisualTransformation.None,
            interactionSource = searchInteraction,
            placeholder = {
              Text(
                text = strings.extra.searchChatsPlaceholder,
                style = MaterialTheme.typography.bodyMedium,
                maxLines = 1,
                overflow = TextOverflow.Ellipsis,
              )
            },
            leadingIcon = {
              Icon(Icons.Rounded.Search, contentDescription = null, tint = colors.accentSky, modifier = Modifier.size(18.dp))
            },
            trailingIcon = if (uiState.searchQuery.isNotBlank()) {
              {
                IconButton(
                  onClick = {
                    onSearchQueryChange("")
                    addPeerFeedback = null
                  },
                  modifier = Modifier.size(48.dp),
                ) {
                  Icon(Icons.Rounded.Close, contentDescription = strings.closeDesc, tint = colors.textSecondary, modifier = Modifier.size(16.dp))
                }
              }
            } else null,
            contentPadding = PaddingValues(horizontal = 10.dp, vertical = 10.dp),
            container = {
              OutlinedTextFieldDefaults.Container(
                enabled = true,
                isError = false,
                interactionSource = searchInteraction,
                colors = OutlinedTextFieldDefaults.colors(
                  focusedBorderColor = colors.accentTeal,
                  unfocusedBorderColor = colors.border,
                  focusedContainerColor = colors.cardElevated,
                  unfocusedContainerColor = colors.cardElevated,
                ),
                shape = RoundedCornerShape(12.dp),
              )
            },
          )
        }

        Button(
          onClick = onOpenContacts,
          colors = ButtonDefaults.buttonColors(
            containerColor = colors.accentSky,
            contentColor = colors.onAccent,
          ),
          shape = RoundedCornerShape(12.dp),
          contentPadding = PaddingValues(horizontal = 12.dp, vertical = 8.dp),
          modifier = Modifier
            .heightIn(min = 48.dp)
            .testTag("sidebar_contacts_button"),
        ) {
          Icon(
            imageVector = Icons.Outlined.People,
            contentDescription = strings.extra.contactsBtnLabel,
            modifier = Modifier.size(16.dp),
          )
          Spacer(modifier = Modifier.width(5.dp))
          Text(
            text = strings.extra.contactsBtnLabel,
            style = MaterialTheme.typography.labelMedium,
            fontWeight = FontWeight.Bold,
            maxLines = 1,
            softWrap = false,
          )
        }
      }

      AnimatedVisibility(visible = looksLikeDirectInvite) {
        Button(
          onClick = {
            onAddPeerOrStartChat(uiState.searchQuery) { err ->
              addPeerFeedback = err
            }
          },
          colors = ButtonDefaults.buttonColors(containerColor = colors.accentTealSurface, contentColor = colors.accentTeal),
          shape = RoundedCornerShape(11.dp),
          modifier = Modifier
            .fillMaxWidth()
            .height(48.dp)
            .testTag("add_peer_from_search_button"),
        ) {
          Icon(Icons.Rounded.PersonAdd, contentDescription = null, modifier = Modifier.size(16.dp))
          Spacer(modifier = Modifier.width(5.dp))
          Text(strings.addAndStartDirectBtn, style = MaterialTheme.typography.labelLarge, fontWeight = FontWeight.Bold)
        }
      }

      AnimatedVisibility(visible = !addPeerFeedback.isNullOrBlank()) {
        Text(
          text = addPeerFeedback.orEmpty(),
          style = MaterialTheme.typography.labelSmall,
          color = colors.statusError,
        )
      }
    }

    HorizontalDivider(color = colors.divider)

    // Scrollable Workspace List
    LazyColumn(
      modifier = Modifier.weight(1f).fillMaxWidth(),
      contentPadding = PaddingValues(horizontal = 12.dp, vertical = 8.dp),
      verticalArrangement = Arrangement.spacedBy(8.dp),
    ) {
      if (uiState.pendingRequests.isNotEmpty()) {
        item(key = "pending_header", contentType = "pending_header") {
          Surface(
            shape = MaterialTheme.shapes.medium,
            color = colors.statusWarningBg.copy(alpha = 0.55f),
            border = BorderStroke(1.dp, colors.statusWarning.copy(alpha = 0.5f)),
          ) {
            Column(modifier = Modifier.padding(12.dp), verticalArrangement = Arrangement.spacedBy(8.dp)) {
              Row(
                modifier = Modifier
                  .fillMaxWidth()
                  .clip(MaterialTheme.shapes.small)
                  .clickable { pendingExpanded = !pendingExpanded }
                  .padding(vertical = 4.dp),
                verticalAlignment = Alignment.CenterVertically,
                horizontalArrangement = Arrangement.SpaceBetween,
              ) {
                Row(
                  verticalAlignment = Alignment.CenterVertically,
                  horizontalArrangement = Arrangement.spacedBy(8.dp),
                ) {
                  Icon(
                    imageVector = Icons.Rounded.NotificationsActive,
                    contentDescription = null,
                    tint = colors.statusWarning,
                    modifier = Modifier.size(18.dp),
                  )
                  Text(
                    text = strings.pendingRequestsTitle(uiState.pendingRequests.size),
                    style = MaterialTheme.typography.labelLarge,
                    fontWeight = FontWeight.Bold,
                    color = colors.textPrimary,
                  )
                }
                Icon(
                  imageVector = if (pendingExpanded) Icons.Rounded.ExpandLess else Icons.Rounded.ExpandMore,
                  contentDescription = null,
                  tint = colors.textSecondary,
                )
              }

              AnimatedVisibility(
                visible = pendingExpanded,
                enter = expandVertically() + fadeIn(),
                exit = shrinkVertically() + fadeOut(),
              ) {
                Column(verticalArrangement = Arrangement.spacedBy(8.dp)) {
                  uiState.pendingRequests.forEach { req ->
                    key(req.id) {
                      PendingRequestCard(
                        request = req,
                        avatarBase64 = avatarByPeerId[req.fromPeerId.lowercase()],
                        onAccept = { onAcceptPendingRequest(req.id) },
                        onDecline = { onDeclinePendingRequest(req.id) },
                        onBlock = { onBlockPendingRequest(req.id) },
                      )
                    }
                  }
                }
              }
            }
          }
        }
      }

      item(key = "conversations_title", contentType = "section_title") {
        Row(
          modifier = Modifier.fillMaxWidth().padding(top = 2.dp, bottom = 2.dp),
          horizontalArrangement = Arrangement.SpaceBetween,
          verticalAlignment = Alignment.CenterVertically,
        ) {
          Text(
            text = strings.chatsAndSwarmsTitle(filteredConversations.size),
            style = MaterialTheme.typography.labelLarge,
            color = colors.textSecondary,
            modifier = Modifier.weight(1f),
          )
          if (filteredConversations.isNotEmpty()) {
            TextButton(
              onClick = onMarkAllAsRead,
              enabled = totalUnreadCount > 0,
              contentPadding = PaddingValues(horizontal = 10.dp, vertical = 4.dp),
              modifier = Modifier
                .heightIn(min = 48.dp)
                .testTag("mark_all_read_button"),
            ) {
              Icon(
                imageVector = Icons.Rounded.DoneAll,
                contentDescription = strings.extra.markAllReadBtn,
                tint = if (totalUnreadCount > 0) colors.accentTeal else colors.textMuted,
                modifier = Modifier.size(16.dp),
              )
              Spacer(modifier = Modifier.width(5.dp))
              Text(
                text = strings.extra.markAllReadBtn,
                style = MaterialTheme.typography.labelMedium,
                fontWeight = FontWeight.SemiBold,
                color = if (totalUnreadCount > 0) colors.accentTeal else colors.textMuted,
                maxLines = 1,
                softWrap = false,
              )
            }
          }
        }
      }

      items(
        items = filteredConversations,
        key = { it.id },
        contentType = { "conversation" },
      ) { conv ->
        val typingMap = uiState.typingPeersByConversation[conv.id].orEmpty()
        val typingHint = remember(typingMap, conv.type, strings) {
          if (typingMap.isNotEmpty()) {
            if (conv.type == ConversationType.SWARM_GROUP) {
              val firstTyper = typingMap.values.firstOrNull { it.isNotBlank() }
              if (firstTyper != null) strings.extra.peerTypingNowLabel(firstTyper) else strings.extra.typingNowLabel
            } else {
              strings.extra.typingNowLabel
            }
          } else null
        }
        val onRowClick = remember(conv.id) { { onSelectConversation(conv.id) } }
        val onRowLongClick = remember(conv.id, conv.isPinned) { { actionTargetConversation = conv } }
        ConversationRowItem(
          conversation = conv,
          avatarBase64 = if (conv.type == ConversationType.SWARM_GROUP) null else avatarByPeerId[conv.peerId.lowercase()],
          language = uiState.appLanguage,
          isSelected = conv.id == uiState.activeConversationId,
          typingHint = typingHint,
          onClick = onRowClick,
          onLongClick = onRowLongClick,
        )
      }

      if (uiState.contacts.isEmpty() && uiState.searchQuery.isBlank()) {
        item(key = "friendly_empty_contacts_cta", contentType = "empty_cta") {
          Surface(
            shape = MaterialTheme.shapes.large,
            color = colors.cardElevated,
            border = BorderStroke(1.dp, colors.border),
            modifier = Modifier
              .fillMaxWidth()
              .padding(top = 8.dp),
          ) {
            Column(
              modifier = Modifier.padding(20.dp),
              horizontalAlignment = Alignment.CenterHorizontally,
              verticalArrangement = Arrangement.spacedBy(10.dp),
            ) {
              Text(
                text = strings.extra.emptyChatsTitle,
                style = MaterialTheme.typography.titleSmall,
                fontWeight = FontWeight.Bold,
                color = colors.textPrimary,
                textAlign = TextAlign.Center,
              )
              Text(
                text = strings.extra.emptyChatsSubtitle,
                style = MaterialTheme.typography.bodySmall,
                color = colors.textSecondary,
                textAlign = TextAlign.Center,
              )
              OutlinedButton(
                onClick = onOpenAddContact,
                shape = RoundedCornerShape(14.dp),
                border = BorderStroke(1.dp, colors.accentTeal),
                modifier = Modifier.height(48.dp),
              ) {
                Icon(Icons.Rounded.PersonAdd, contentDescription = null, tint = colors.accentTeal, modifier = Modifier.size(18.dp))
                Spacer(modifier = Modifier.width(6.dp))
                Text(strings.extra.addContactBtn, color = colors.accentTeal, fontWeight = FontWeight.Bold)
              }
            }
          }
        }
      }
    }
  }

  val sheetConv = actionTargetConversation
  if (sheetConv != null) {
    ModalBottomSheet(
      onDismissRequest = { actionTargetConversation = null },
      sheetState = rememberModalBottomSheetState(skipPartiallyExpanded = true),
      containerColor = colors.surface,
      contentColor = colors.textPrimary,
    ) {
      Column(
        modifier = Modifier
          .fillMaxWidth()
          .navigationBarsPadding()
          .padding(horizontal = 18.dp)
          .padding(bottom = 24.dp),
        verticalArrangement = Arrangement.spacedBy(12.dp),
      ) {
        Text(
          text = sheetConv.title,
          style = MaterialTheme.typography.titleMedium,
          fontWeight = FontWeight.Bold,
          color = colors.textPrimary,
          maxLines = 1,
          overflow = TextOverflow.Ellipsis,
        )
        HorizontalDivider(color = colors.divider)
        Surface(
          shape = MaterialTheme.shapes.medium,
          color = colors.card,
          border = BorderStroke(1.dp, colors.border),
          modifier = Modifier
            .fillMaxWidth()
            .height(52.dp)
            .clip(MaterialTheme.shapes.medium)
            .clickable {
              onTogglePinConversation(sheetConv.id)
              actionTargetConversation = null
            }
            .testTag("conv_pin_action"),
        ) {
          Row(
            modifier = Modifier.padding(horizontal = 16.dp),
            verticalAlignment = Alignment.CenterVertically,
            horizontalArrangement = Arrangement.spacedBy(12.dp),
          ) {
            Icon(
              imageVector = Icons.Rounded.PushPin,
              contentDescription = null,
              tint = colors.accentTeal,
            )
            Text(
              text = if (sheetConv.isPinned) strings.extra.unpinChatAction else strings.extra.pinChatAction,
              style = MaterialTheme.typography.titleSmall,
              fontWeight = FontWeight.Bold,
              color = colors.textPrimary,
            )
          }
        }
      }
    }
  }
}

@Composable
private fun PendingRequestCard(
  request: PendingRequest,
  avatarBase64: String? = null,
  onAccept: () -> Unit,
  onDecline: () -> Unit,
  onBlock: () -> Unit,
) {
  val colors = MirsalTheme.colors
  val strings = LocalStrings.current

  Surface(
    shape = MaterialTheme.shapes.small,
    color = colors.card,
    border = BorderStroke(1.dp, colors.border),
  ) {
    Column(modifier = Modifier.padding(12.dp), verticalArrangement = Arrangement.spacedBy(10.dp)) {
      Row(
        modifier = Modifier.fillMaxWidth(),
        verticalAlignment = Alignment.CenterVertically,
        horizontalArrangement = Arrangement.spacedBy(10.dp),
      ) {
        PeerAvatar(
          title = request.fromDisplayName,
          seed = request.fromPeerId,
          avatarBase64 = avatarBase64,
          presence = PresenceStatus.ONLINE,
          size = 40.dp,
          borderColor = colors.card,
        )
        Column(modifier = Modifier.weight(1f)) {
          Text(
            text = request.fromDisplayName,
            style = MaterialTheme.typography.titleSmall,
            fontWeight = FontWeight.Bold,
            color = colors.textPrimary,
          )
          Text(
            text = if (request.isCallRequest) strings.callRequestChip else strings.chatRequestChip,
            style = MaterialTheme.typography.labelSmall,
            color = if (request.isCallRequest) colors.accentTeal else colors.accentSky,
          )
        }
      }

      Row(
        modifier = Modifier.fillMaxWidth(),
        horizontalArrangement = Arrangement.spacedBy(8.dp),
        verticalAlignment = Alignment.CenterVertically,
      ) {
        Button(
          onClick = onAccept,
          colors = ButtonDefaults.buttonColors(containerColor = colors.statusConnected, contentColor = colors.onAccent),
          shape = RoundedCornerShape(12.dp),
          contentPadding = PaddingValues(horizontal = 12.dp),
          modifier = Modifier.weight(1f).height(48.dp).testTag("accept_req_${request.id}"),
        ) {
          Icon(Icons.Rounded.Check, contentDescription = null, modifier = Modifier.size(18.dp))
          Spacer(modifier = Modifier.width(6.dp))
          Text(strings.acceptBtn, style = MaterialTheme.typography.labelLarge, fontWeight = FontWeight.Bold)
        }
        IconButton(
          onClick = onDecline,
          modifier = Modifier.size(48.dp).testTag("decline_req_${request.id}"),
        ) {
          Icon(Icons.Rounded.Close, contentDescription = strings.declineDesc, tint = colors.statusWarning)
        }
        IconButton(
          onClick = onBlock,
          modifier = Modifier.size(48.dp).testTag("block_req_${request.id}"),
        ) {
          Icon(Icons.Rounded.Block, contentDescription = strings.blockDesc, tint = colors.statusError)
        }
      }
    }
  }
}

@OptIn(ExperimentalFoundationApi::class)
@Composable
private fun ConversationRowItem(
  conversation: ConversationThread,
  avatarBase64: String? = null,
  language: AppLanguage,
  isSelected: Boolean,
  typingHint: String? = null,
  onClick: () -> Unit,
  onLongClick: () -> Unit = {},
) {
  val colors = MirsalTheme.colors
  val strings = LocalStrings.current
  val isGroup = conversation.type == ConversationType.SWARM_GROUP
  val isOnline = conversation.presence == PresenceStatus.ONLINE
  val formattedTime = remember(conversation.lastTimestampMillis, language) {
    formatLocalizedTime(conversation.lastTimestampMillis, language)
  }
  val cleanPreview = remember(conversation.lastMessagePreview, strings.isArabic, isGroup, conversation.members.size) {
    formatCleanConversationPreview(conversation.lastMessagePreview, strings.isArabic).ifBlank {
      if (isGroup) strings.swarmMembersCount(conversation.members.size) else strings.encryptedDirectSubtitle
    }
  }

  Surface(
    shape = RoundedCornerShape(14.dp),
    color = if (isSelected) colors.cardElevated else colors.card,
    border = BorderStroke(1.dp, if (isSelected) colors.accentTeal.copy(alpha = 0.72f) else colors.border),
    shadowElevation = if (colors.isDark) 0.dp else 1.dp,
    modifier = Modifier
      .fillMaxWidth()
      .clip(RoundedCornerShape(14.dp))
      .combinedClickable(
        onClick = onClick,
        onLongClick = onLongClick,
      )
      .testTag("conv_item_${conversation.id}"),
  ) {
    Row(
      modifier = Modifier.padding(horizontal = 12.dp, vertical = 10.dp),
      verticalAlignment = Alignment.CenterVertically,
      horizontalArrangement = Arrangement.spacedBy(12.dp),
    ) {
      PeerAvatar(
        title = conversation.title,
        seed = conversation.peerId.ifBlank { conversation.id },
        avatarBase64 = if (isGroup) null else avatarBase64,
        presence = if (isGroup) null else conversation.presence,
        isGroup = isGroup,
        size = 44.dp,
        showPresenceDot = !isGroup,
        borderColor = if (isSelected) colors.cardElevated else colors.card,
        presenceDotTestTag = if (isGroup) null else "conv_status_dot_${conversation.id}",
      )

      Column(modifier = Modifier.weight(1f), verticalArrangement = Arrangement.spacedBy(4.dp)) {
        Row(
          modifier = Modifier.fillMaxWidth(),
          horizontalArrangement = Arrangement.spacedBy(8.dp),
          verticalAlignment = Alignment.CenterVertically,
        ) {
          Row(
            modifier = Modifier.weight(1f),
            verticalAlignment = Alignment.CenterVertically,
            horizontalArrangement = Arrangement.spacedBy(6.dp),
          ) {
            Text(
              text = conversation.title,
              style = MaterialTheme.typography.titleSmall,
              fontWeight = FontWeight.Bold,
              color = colors.textPrimary,
              maxLines = 1,
              overflow = TextOverflow.Ellipsis,
              modifier = Modifier.weight(1f, fill = false),
            )
            if (conversation.isPinned) {
              Icon(
                imageVector = Icons.Rounded.PushPin,
                contentDescription = strings.extra.pinnedChatBadgeDesc,
                tint = colors.accentTeal,
                modifier = Modifier
                  .size(14.dp)
                  .testTag("conv_pinned_badge_${conversation.id}"),
              )
            }
            if (conversation.isMuted) {
              Icon(
                imageVector = Icons.AutoMirrored.Rounded.VolumeOff,
                contentDescription = strings.mutedDesc,
                tint = colors.textSecondary,
                modifier = Modifier.size(14.dp),
              )
            }
          }
          Text(
            text = formattedTime,
            style = MaterialTheme.typography.labelSmall,
            color = if (conversation.unreadCount > 0) colors.accentTeal else colors.textSecondary,
            fontWeight = if (conversation.unreadCount > 0) FontWeight.SemiBold else FontWeight.Normal,
            maxLines = 1,
            softWrap = false,
          )
        }

        Row(
          modifier = Modifier.fillMaxWidth(),
          horizontalArrangement = Arrangement.spacedBy(8.dp),
          verticalAlignment = Alignment.CenterVertically,
        ) {
          Text(
            text = typingHint ?: cleanPreview,
            style = MaterialTheme.typography.bodySmall,
            color = if (typingHint != null) colors.accentTeal else colors.textSecondary,
            fontWeight = if (typingHint != null) FontWeight.SemiBold else FontWeight.Normal,
            maxLines = 1,
            overflow = TextOverflow.Ellipsis,
            modifier = Modifier.weight(1f),
          )
          Row(
            verticalAlignment = Alignment.CenterVertically,
            horizontalArrangement = Arrangement.spacedBy(6.dp),
          ) {
            if (!isGroup) {
              Text(
                text = if (isOnline) strings.extra.onlineShortLabel else strings.extra.offlineShortLabel,
                style = MaterialTheme.typography.labelSmall,
                color = if (isOnline) colors.statusConnected else colors.textMuted,
                fontWeight = if (isOnline) FontWeight.SemiBold else FontWeight.Normal,
                maxLines = 1,
                softWrap = false,
              )
            } else {
              Text(
                text = strings.membersShortCount(conversation.members.size),
                style = MaterialTheme.typography.labelSmall,
                color = colors.accentLavender,
                maxLines = 1,
                softWrap = false,
              )
            }
            if (conversation.unreadCount > 0) {
              Surface(
                shape = CircleShape,
                color = colors.unreadBadgeBg,
              ) {
                Text(
                  text = conversation.unreadCount.toString(),
                  style = MaterialTheme.typography.labelSmall,
                  color = colors.unreadBadgeText,
                  fontWeight = FontWeight.Bold,
                  maxLines = 1,
                  softWrap = false,
                  modifier = Modifier.padding(horizontal = 7.dp, vertical = 2.dp),
                )
              }
            }
          }
        }
      }
    }
  }
}
