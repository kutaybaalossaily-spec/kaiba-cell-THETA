package com.example.ui.components

import android.net.Uri
import android.view.ViewGroup
import android.widget.FrameLayout
import androidx.activity.compose.BackHandler
import androidx.annotation.OptIn
import androidx.compose.foundation.background
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Box
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.size
import androidx.compose.foundation.layout.statusBarsPadding
import androidx.compose.material.icons.Icons
import androidx.compose.material.icons.rounded.Close
import androidx.compose.material.icons.rounded.ErrorOutline
import androidx.compose.material.icons.rounded.Videocam
import androidx.compose.material3.Icon
import androidx.compose.material3.IconButton
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.Text
import androidx.compose.runtime.Composable
import androidx.compose.runtime.DisposableEffect
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.setValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.graphics.Color
import androidx.compose.ui.platform.LocalContext
import androidx.compose.ui.platform.testTag
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.text.style.TextAlign
import androidx.compose.ui.text.style.TextOverflow
import androidx.compose.ui.unit.dp
import androidx.compose.ui.viewinterop.AndroidView
import androidx.compose.ui.window.Dialog
import androidx.compose.ui.window.DialogProperties
import androidx.lifecycle.Lifecycle
import androidx.lifecycle.LifecycleEventObserver
import androidx.lifecycle.compose.LocalLifecycleOwner
import androidx.media3.common.MediaItem
import androidx.media3.common.PlaybackException
import androidx.media3.common.Player
import androidx.media3.common.util.UnstableApi
import androidx.media3.exoplayer.ExoPlayer
import androidx.media3.ui.PlayerView
import com.example.model.AttachmentInfo
import com.example.ui.theme.LocalStrings
import com.example.ui.theme.MirsalTheme
import com.example.ui.theme.formatAttachmentCardTitle
import java.io.File
import java.util.concurrent.atomic.AtomicBoolean

@OptIn(UnstableApi::class)
@Composable
fun InAppVideoPlayerDialog(
  attachment: AttachmentInfo,
  onDismiss: () -> Unit,
) {
  val context = LocalContext.current
  val lifecycleOwner = LocalLifecycleOwner.current
  val strings = LocalStrings.current
  val colors = MirsalTheme.colors

  val localPath = attachment.localPathOrUri.trim()
  val videoUri = remember(localPath) {
    if (localPath.startsWith("content://") || localPath.startsWith("file://")) {
      Uri.parse(localPath)
    } else {
      Uri.fromFile(File(localPath))
    }
  }
  val displayTitle = remember(attachment.fileName, attachment.mimeType, strings.isArabic) {
    formatAttachmentCardTitle(attachment.fileName, attachment.mimeType, strings.isArabic)
      .ifBlank { strings.extra.videoPlayerTitle }
  }

  var hasPlaybackError by remember(attachment.id, localPath) { mutableStateOf(false) }

  val exoPlayer = remember(attachment.id, videoUri) {
    ExoPlayer.Builder(context).build().apply {
      setMediaItem(MediaItem.fromUri(videoUri))
      playWhenReady = true
      prepare()
    }
  }
  val isPlayerReleased = remember(exoPlayer) { AtomicBoolean(false) }
  val releasePlayerOnce = remember(exoPlayer) {
    {
      if (isPlayerReleased.compareAndSet(false, true)) {
        runCatching {
          exoPlayer.playWhenReady = false
          exoPlayer.stop()
          exoPlayer.clearMediaItems()
          exoPlayer.release()
        }
      }
    }
  }

  DisposableEffect(exoPlayer) {
    val playerListener = object : Player.Listener {
      override fun onPlayerError(error: PlaybackException) {
        hasPlaybackError = true
      }
    }
    val lifecycleObserver = LifecycleEventObserver { _, event ->
      when (event) {
        Lifecycle.Event.ON_PAUSE,
        Lifecycle.Event.ON_STOP -> runCatching { exoPlayer.pause() }
        Lifecycle.Event.ON_DESTROY -> releasePlayerOnce()
        else -> Unit
      }
    }
    exoPlayer.addListener(playerListener)
    lifecycleOwner.lifecycle.addObserver(lifecycleObserver)
    onDispose {
      lifecycleOwner.lifecycle.removeObserver(lifecycleObserver)
      exoPlayer.removeListener(playerListener)
      releasePlayerOnce()
    }
  }

  Dialog(
    onDismissRequest = onDismiss,
    properties = DialogProperties(
      usePlatformDefaultWidth = false,
      decorFitsSystemWindows = false,
    ),
  ) {
    BackHandler { onDismiss() }

    Box(
      modifier = Modifier
        .fillMaxSize()
        .background(Color.Black)
        .testTag("in_app_video_player_dialog"),
    ) {
      if (hasPlaybackError) {
        Column(
          modifier = Modifier
            .align(Alignment.Center)
            .padding(24.dp),
          horizontalAlignment = Alignment.CenterHorizontally,
          verticalArrangement = Arrangement.spacedBy(10.dp),
        ) {
          Icon(
            imageVector = Icons.Rounded.ErrorOutline,
            contentDescription = strings.extra.videoPlayerError,
            tint = colors.statusError,
            modifier = Modifier.size(44.dp),
          )
          Text(
            text = strings.extra.videoPlayerError,
            style = MaterialTheme.typography.titleSmall,
            color = Color.White,
            fontWeight = FontWeight.Bold,
            textAlign = TextAlign.Center,
          )
        }
      } else {
        AndroidView(
          factory = { ctx ->
            PlayerView(ctx).apply {
              layoutParams = FrameLayout.LayoutParams(
                ViewGroup.LayoutParams.MATCH_PARENT,
                ViewGroup.LayoutParams.MATCH_PARENT,
              )
              useController = true
              keepScreenOn = true
              setShowBuffering(PlayerView.SHOW_BUFFERING_WHEN_PLAYING)
              player = exoPlayer
            }
          },
          update = { playerView ->
            if (playerView.player !== exoPlayer) {
              playerView.player = exoPlayer
            }
          },
          onRelease = { playerView ->
            playerView.player = null
          },
          modifier = Modifier
            .fillMaxSize()
            .testTag("in_app_video_player_view"),
        )
      }

      Row(
        modifier = Modifier
          .fillMaxWidth()
          .align(Alignment.TopCenter)
          .background(Color.Black.copy(alpha = 0.58f))
          .statusBarsPadding()
          .padding(horizontal = 12.dp, vertical = 10.dp),
        verticalAlignment = Alignment.CenterVertically,
        horizontalArrangement = Arrangement.SpaceBetween,
      ) {
        Row(
          modifier = Modifier.weight(1f),
          verticalAlignment = Alignment.CenterVertically,
          horizontalArrangement = Arrangement.spacedBy(8.dp),
        ) {
          Icon(
            imageVector = Icons.Rounded.Videocam,
            contentDescription = null,
            tint = colors.accentTeal,
            modifier = Modifier.size(20.dp),
          )
          Text(
            text = displayTitle,
            style = MaterialTheme.typography.titleSmall,
            fontWeight = FontWeight.Bold,
            color = Color.White,
            maxLines = 1,
            overflow = TextOverflow.Ellipsis,
          )
        }
        IconButton(
          onClick = onDismiss,
          modifier = Modifier
            .size(48.dp)
            .testTag("video_player_close_button"),
        ) {
          Icon(
            imageVector = Icons.Rounded.Close,
            contentDescription = strings.closeBtn,
            tint = Color.White,
          )
        }
      }
    }
  }
}
