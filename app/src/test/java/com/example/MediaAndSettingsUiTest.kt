package com.example

import android.app.NotificationManager
import android.content.Context
import androidx.test.core.app.ApplicationProvider
import com.example.media.MediaDeviceEnumerator
import com.example.model.AppLanguage
import com.example.model.MediaDeviceItem
import com.example.model.SettingsTab
import com.example.notifications.DeviceNotificationAdapter
import com.example.ui.theme.settingsTabLabel
import com.example.ui.theme.stringsFor
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner
import org.robolectric.Shadows.shadowOf
import org.robolectric.annotation.Config

@RunWith(RobolectricTestRunner::class)
@Config(sdk = [36])
class MediaAndSettingsUiTest {

  @Test
  fun `deduplicateAudioDevices removes duplicate ids and duplicate normalized names`() {
    val inputs = listOf(
      MediaDeviceItem(id = "1", name = "ميكروفون الجهاز", kindLabel = "مدمج"),
      MediaDeviceItem(id = "2", name = "  ميكروفون   الجهاز ", kindLabel = "مدمج"),
      MediaDeviceItem(id = "2", name = "ميكروفون بديل", kindLabel = "USB"),
      MediaDeviceItem(id = "3", name = "سماعة بلوتوث", kindLabel = "بلوتوث"),
      MediaDeviceItem(id = "4", name = "", kindLabel = "غير معروف"),
    )

    val uniqueInputs = MediaDeviceEnumerator.deduplicateAudioDevices(inputs)
    assertEquals(2, uniqueInputs.size)
    assertEquals(listOf("ميكروفون الجهاز", "سماعة بلوتوث"), uniqueInputs.map { it.name })

    val outputs = listOf(
      MediaDeviceItem(id = "10", name = "مكبر الصوت", kindLabel = "مكبر صوت"),
      MediaDeviceItem(id = "11", name = "مكبر الصوت", kindLabel = "مكبر صوت"),
      MediaDeviceItem(id = "12", name = "سماعة الأذن", kindLabel = "سماعة"),
      MediaDeviceItem(id = "13", name = "سماعة الأذن", kindLabel = "سماعة"),
    )

    val uniqueOutputs = MediaDeviceEnumerator.deduplicateAudioDevices(outputs)
    assertEquals(2, uniqueOutputs.size)
    assertEquals(listOf("مكبر الصوت", "سماعة الأذن"), uniqueOutputs.map { it.name })
  }

  @Test
  fun `hasNotificationPermission tracks NotificationManagerCompat areNotificationsEnabled`() {
    val context = ApplicationProvider.getApplicationContext<Context>()
    val adapter = DeviceNotificationAdapter(context)
    val nm = context.getSystemService(Context.NOTIFICATION_SERVICE) as NotificationManager
    val shadowNm = shadowOf(nm)

    shadowNm.setNotificationsEnabled(true)
    assertTrue(adapter.hasNotificationPermission())

    shadowNm.setNotificationsEnabled(false)
    assertFalse(adapter.hasNotificationPermission())
  }

  @Test
  fun `custom TURN strings and settings tabs provide non-empty localized labels`() {
    val ar = stringsFor(AppLanguage.ARABIC)
    val en = stringsFor(AppLanguage.ENGLISH)

    assertEquals("حفظ العنوان", ar.extra.saveTurnAddressBtn)
    assertEquals("اتصال بالخادم", ar.extra.connectTurnServerBtn)
    assertEquals("Save Address", en.extra.saveTurnAddressBtn)
    assertEquals("Connect Server", en.extra.connectTurnServerBtn)

    SettingsTab.entries.forEach { tab ->
      assertTrue(settingsTabLabel(tab, AppLanguage.ARABIC).isNotBlank())
      assertTrue(settingsTabLabel(tab, AppLanguage.ENGLISH).isNotBlank())
    }
  }
}
