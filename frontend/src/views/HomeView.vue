<script setup lang="ts">
import { computed, nextTick, onBeforeUnmount, onMounted, ref } from 'vue'
import { onBeforeRouteLeave, useRouter } from 'vue-router'
import { ElMessage, ElMessageBox } from 'element-plus'
import { api, historyApi, phoneApi, type HistoryStats } from '@/api'
import { useSettingsForm } from '@/composables/useSettingsForm'
import { useLibraryStore } from '@/stores/library'
import { useSessionStore } from '@/stores/session'
import { useSourcesStore } from '@/stores/sources'
import { useStatusStore } from '@/stores/status'
import { readPref, writePref } from '@/utils/storage'
import AppIcon from '@/components/AppIcon.vue'
import LogPanel from '@/components/LogPanel.vue'
import StatePanel from '@/components/common/StatePanel.vue'
import OverviewStrip, { type StatusLight } from '@/components/home/OverviewStrip.vue'
import PasswordDialog from '@/components/home/PasswordDialog.vue'
import SettingsPanel from '@/components/home/SettingsPanel.vue'

const REMIND_KEY = 'dy_password_reminded_at'
const REMIND_AFTER = 30 * 86400 * 1000

const router = useRouter()
const statusStore = useStatusStore()
const sources = useSourcesStore()
const library = useLibraryStore()
const session = useSessionStore()
const settings = useSettingsForm()
const { form, loaded, saving, dirty, dir, net } = settings

const stats = ref<HistoryStats | null>(null)
const deviceCount = ref<number | null>(null)
const loadFailed = ref(false)
const starting = ref(false)
const advancedOpen = ref(false)
const passwordOpen = ref(false)
const reminded = ref(Date.now() - Number(readPref(REMIND_KEY) || 0) < REMIND_AFTER)

const isRunning = computed(() => statusStore.runtimeState.is_running)
const showReminder = computed(() => session.checked && !session.passwordSet && !reminded.value)

const lights = computed<StatusLight[]>(() => {
  const probe = net.result?.proxy
  return [
    {
      id: 'dir',
      icon: 'drive',
      label: '目录',
      tone: dir.state === 'ok' ? 'is-ok' : dir.state === 'bad' ? 'is-bad' : 'is-busy',
      hint: dir.error || form.downloadRoot,
    },
    {
      id: 'net',
      icon: 'wifi',
      label: net.checking ? '检测中' : probe ? (probe.ok ? `${probe.elapsed_ms ?? 0} ms` : '不通') : form.proxy.trim() ? '代理' : '直连',
      tone: net.checking ? 'is-busy' : probe ? (probe.ok ? 'is-ok' : 'is-bad') : '',
      hint: probe?.error || '点击测试数据源能否连通',
    },
    {
      id: 'auto',
      icon: 'clock',
      label: form.autoDownload ? '自动' : '手动',
      tone: form.autoDownload ? 'is-ok' : '',
      hint: '点击开关定时下载',
    },
    {
      id: 'api',
      icon: 'code',
      label: '接口',
      tone: statusStore.config?.open_api_key_weak ? 'is-bad' : statusStore.config?.open_api_key_set ? 'is-ok' : '',
      hint: statusStore.config?.open_api_key_weak
        ? '开放下载接口的密钥太短，建议更换'
        : statusStore.config?.open_api_key_set
          ? '开放下载接口已开启'
          : '开放下载接口未开启',
    },
    {
      id: 'phone',
      icon: 'phone',
      label: deviceCount.value ? `${deviceCount.value} 台` : '手机',
      tone: deviceCount.value ? 'is-ok' : '',
      hint: deviceCount.value ? '已连接的手机' : '还没有连接手机',
    },
    {
      id: 'password',
      icon: 'lock',
      label: '密码',
      tone: session.passwordSet ? 'is-ok' : '',
      hint: session.passwordSet ? '后台密码已设置' : '后台密码未设置',
    },
  ]
})

async function onLight(id: string) {
  if (id === 'net') settings.checkProxy()
  else if (id === 'auto') form.autoDownload = !form.autoDownload
  else if (id === 'phone') router.push('/phone')
  else if (id === 'password') passwordOpen.value = true
  else if (id === 'api') advancedOpen.value = true
  else {
    await nextTick()
    document.getElementById('set-root')?.focus()
  }
}

function dismissReminder() {
  reminded.value = true
  writePref(REMIND_KEY, String(Date.now()))
}

async function save() {
  if (await settings.save()) ElMessage.success('已保存')
}

async function runNow() {
  if (starting.value || isRunning.value) return
  starting.value = true
  try {
    // 先保存，否则任务会按旧设置执行
    if (dirty.value && !(await settings.save())) return
    const r = await api.runNow()
    if (r.started === false) ElMessage.info(r.message || '下载任务正在运行')
    else ElMessage.success(r.message || '下载任务已启动')
    await statusStore.refresh()
  } catch {
    // 提示已由拦截器给出
  } finally {
    starting.value = false
  }
}

async function load() {
  loadFailed.value = false
  loadFailed.value = !(await settings.load())
  historyApi
    .stats()
    .then((r) => {
      stats.value = r.stats
    })
    .catch(() => {})
  phoneApi
    .get(true)
    .then((r) => {
      deviceCount.value = r.devices?.length ?? 0
    })
    .catch(() => {})
}

onBeforeRouteLeave(async (to) => {
  // 登录过期被带走时没法保存，不再拦截
  if (!dirty.value || to.path === '/login') return true
  try {
    await ElMessageBox.confirm('刚才的修改还没有保存。', '保存修改？', {
      confirmButtonText: '保存',
      cancelButtonText: '不保存',
      distinguishCancelAndClose: true,
    })
  } catch (action) {
    return action === 'cancel'
  }
  return settings.save()
})

function onBeforeUnload(event: BeforeUnloadEvent) {
  if (dirty.value) event.preventDefault()
}
onMounted(() => {
  window.addEventListener('beforeunload', onBeforeUnload)
  load()
})
onBeforeUnmount(() => window.removeEventListener('beforeunload', onBeforeUnload))
</script>

<template>
  <div class="home" :class="{ 'has-dock': dirty }">
    <header class="head">
      <h1>下载任务</h1>
      <span class="badge" :class="{ 'is-ok': isRunning }"><span class="status-dot" :class="{ 'is-running': isRunning }" />{{ isRunning ? '运行中' : '空闲' }}</span>
      <div class="header-actions">
        <el-button @click="library.panel = 'history'"><AppIcon name="history" :size="16" />历史{{ stats ? ` ${stats.downloaded}` : '' }}</el-button>
        <el-button class="to-phone" @click="router.push('/phone')"><AppIcon name="phone" :size="16" />手机</el-button>
        <el-button type="primary" :loading="isRunning || starting" :disabled="!loaded" @click="runNow">
          <AppIcon v-if="!isRunning && !starting" name="play-fill" :size="15" />{{ isRunning ? '执行中' : '立即执行' }}
        </el-button>
      </div>
    </header>

    <div v-if="statusStore.configError" class="reminder is-error" role="alert">
      <AppIcon name="alert-circle" :size="17" /><span>{{ statusStore.configError }}。请检查下面的设置，确认后重新保存。</span>
      <button v-if="loaded" type="button" class="set" :disabled="saving" @click="save">重新保存</button>
    </div>
    <Transition name="fade">
      <div v-if="showReminder" class="reminder">
        <AppIcon name="lock" :size="17" />
        <span>后台还没有密码，同一网络里的人都能打开</span>
        <button type="button" class="set" @click="passwordOpen = true">设置密码</button>
        <button type="button" class="icon-btn" aria-label="一个月内不再提醒" title="一个月内不再提醒" @click="dismissReminder"><AppIcon name="x" :size="16" /></button>
      </div>
    </Transition>

    <StatePanel v-if="loadFailed" icon="alert-circle" title="设置加载失败" text="请确认服务正在运行，然后重试" error>
      <el-button @click="load">重试</el-button>
    </StatePanel>
    <div v-else-if="!loaded" class="ghosts" aria-label="正在读取设置"><div class="dy-skeleton" /><div class="dy-skeleton is-tall" /></div>
    <template v-else>
      <OverviewStrip
        :auto-download="form.autoDownload"
        :cron="form.cron"
        :source-label="sources.label(form.defaultSource)"
        :range-label="sources.rangeLabel(form.defaultSource, form.range)"
        :max-daily="form.maxDaily"
        :lights="lights"
        @light="onLight"
      />
      <SettingsPanel v-model:expanded="advancedOpen" :settings="settings" @password="passwordOpen = true" />
    </template>
    <LogPanel />

    <PasswordDialog v-model="passwordOpen" />

    <Transition name="dock">
      <div v-if="dirty" class="action-dock" role="region" aria-label="未保存的修改">
        <div class="dock-count"><i class="status-dot is-running" />有修改未保存</div>
        <div class="dock-actions">
          <el-button :disabled="saving" @click="settings.reset">还原</el-button>
          <el-button type="primary" :loading="saving" @click="save">保存</el-button>
        </div>
      </div>
    </Transition>
  </div>
</template>

<style scoped>
.home { display: grid; gap: 14px; max-width: 1240px; margin: 0 auto; }
.home.has-dock { padding-bottom: 72px; }
.head { display: flex; align-items: center; gap: 12px; min-height: 44px; }
h1 { margin: 0; font-size: 24px; font-weight: 700; line-height: 32px; }
.head .badge { gap: 6px; height: 26px; padding: 0 10px; border-radius: 13px; font-size: 12px; }
.header-actions { display: flex; gap: 8px; margin-left: auto; }
/* 手机底栏放不下「手机连接」，从这里进 */
.to-phone { display: none; }
.reminder { display: flex; align-items: center; gap: 10px; min-height: 44px; padding: 4px 6px 4px 16px; border-radius: 12px; background: var(--dy-surface); font-size: 13px; color: var(--dy-text-2); }
.reminder > svg { color: var(--dy-gold); }
.reminder span { flex: 1; overflow-wrap: anywhere; }
.reminder.is-error { padding-block: 10px; background: var(--dy-red-soft); color: #ffc2cd; }
.reminder.is-error > svg { color: var(--dy-red-ink); flex-shrink: 0; }
.set { height: 32px; padding: 0 12px; border: 0; border-radius: 8px; background: var(--dy-fill); color: #fff; font-family: inherit; font-size: 13px; font-weight: 600; cursor: pointer; }
.set:hover { background: var(--dy-fill-hover); }
.ghosts { display: grid; gap: 14px; }
.ghosts div { height: 120px; border-radius: 14px; }
.ghosts .is-tall { height: 300px; }
@media (max-width: 640px) {
  .home { gap: 10px; }
  .head { flex-wrap: wrap; padding: 4px 2px 0; }
  h1 { font-size: 22px; }
  .header-actions { width: 100%; }
  .header-actions .el-button { flex: 1; padding-inline: 8px; }
  .to-phone { display: inline-flex; }
  .dock-count { font-size: 13px; }
}
</style>
