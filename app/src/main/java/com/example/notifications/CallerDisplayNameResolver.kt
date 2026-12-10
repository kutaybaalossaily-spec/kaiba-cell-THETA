package com.example.notifications

import com.example.crypto.DecentralizedIdentityCrypto

/**
 * Resolves the caller's display name for incoming call UI and notifications using strict priority:
 * 1. Saved contact / conversation name in Room (by Peer ID)
 * 2. Caller name sent in the signaling payload (when non-generic / not a raw 40-char Peer ID)
 * 3. Shortened Peer ID (or raw Peer ID if shorter) as a last resort.
 */
object CallerDisplayNameResolver {

  private val GENERIC_PLACEHOLDERS = setOf(
    "kaiba peer",
    "connected peer",
    "kaiba cell",
    "kaiba cell user",
    "lan peer",
    "incoming call",
    "طرف متصل",
    "نظير kaiba cell",
    "نظير lan",
    "مستخدم kaiba cell",
    "مكالمة واردة",
  )

  fun isNonCustomDisplayName(raw: String?, peerId: String = ""): Boolean {
    val clean = raw?.trim().orEmpty()
    if (clean.isBlank()) return true
    if (GENERIC_PLACEHOLDERS.contains(clean.lowercase())) return true
    if (DecentralizedIdentityCrypto.isValid40HexPeerId(clean)) return true
    val cleanPeer = peerId.trim()
    if (cleanPeer.isNotBlank()) {
      if (clean.equals(cleanPeer, ignoreCase = true)) return true
      if (clean.equals("dm_$cleanPeer", ignoreCase = true)) return true
      if (clean.equals(DecentralizedIdentityCrypto.shortPeerId(cleanPeer), ignoreCase = true)) return true
    }
    return false
  }

  fun selectBestCallerName(
    roomSavedTitle: String?,
    contactSavedName: String?,
    signalingCallerName: String?,
    peerId: String,
  ): String {
    val cleanPeer = peerId.trim()
    val cleanRoom = roomSavedTitle?.trim().orEmpty()
    if (!isNonCustomDisplayName(cleanRoom, cleanPeer)) {
      return cleanRoom
    }

    val cleanContact = contactSavedName?.trim().orEmpty()
    if (!isNonCustomDisplayName(cleanContact, cleanPeer)) {
      return cleanContact
    }

    val cleanSignaling = signalingCallerName?.trim().orEmpty()
    if (!isNonCustomDisplayName(cleanSignaling, cleanPeer)) {
      return cleanSignaling
    }

    if (cleanPeer.isNotBlank() && !cleanPeer.equals("default_peer", ignoreCase = true)) {
      return DecentralizedIdentityCrypto.shortPeerId(cleanPeer)
    }

    return cleanSignaling.ifBlank {
      cleanRoom.ifBlank {
        cleanContact.ifBlank { "Kaiba Cell" }
      }
    }
  }
}
