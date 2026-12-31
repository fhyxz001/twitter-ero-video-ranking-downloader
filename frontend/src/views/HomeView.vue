<script setup lang="ts">
import { computed, onBeforeUnmount, onMounted, ref, watch } from 'vue'
import { ElMessage } from 'element-plus'
import { useConfigStore } from '@/stores/config'
import { useStatusStore } from '@/stores/status'
import { api, historyApi, waterfallApi, type ArchiveMode, type CheckProxyResponse, type ExtraRule, type HistoryStats } from '@/api'
import LogPanel from '@/components/LogPanel.vue'
import { useLibraryStore } from '@/stores/library'
import AppIcon from '@/components/AppIcon.vue'

const configStore = useConfigStore()
const statusStore = useStatusStore()

const downloadRoot = ref('')
const downloadRootDirty = ref(false)
const maxDailyDownloads = ref(10)
const posterRoot = ref('')
const proxy = ref('')
const autoDownloadEnabled = ref(true)
const scheduleCron = ref('0 3 * * *')
const rankingRange = ref('daily')
const archiveMode = ref<ArchiveMode>('flat')
const minDurationSeconds = ref(0)
const FALLBACK_SOURCES = [
  { label: 'Pektino', value: 'pektino' },
  { label: 'TwiIdol', value: 'twiidol' },
  { label: 'TwiClip', value: 'twiclip' },
]

const defaultSource = ref('pektino')
const sourceOptions = ref(FALLBACK_SOURCES)
const enabledSources = ref<string[]>(FALLBACK_SOURCES.map((s) => s.value))
const extraRules = ref<ExtraRule[]>([])
const openApiKey = ref('')

const enabledSourceOptions = computed(() =>
  sourceOptions.value.filter((s) => enabledSources.value.includes(s.value))
)

const historyStats = ref<HistoryStats>({ downloaded: 0, deleted: 0, ignored: 0, followed_authors: 0, blocked_authors: 0 })
const library = useLibraryStore()
watch(() => library.revision, refreshStats)

const dirValid = ref<boolean | null>(null)
const dirError = ref('')
const saving = ref(false)
const checking = ref(false)
const checkResult = ref<CheckProxyResponse | null>(null)
const showAdvanced = ref(false)
const apiDocOpen = ref(false)
let quickSaveTimer: number | null = null

const ranges = [
  { label: '日榜', value: 'daily' },
  { label: '周榜', value: 'weekly' },
  { label: '月榜', value: 'monthly' },
  { label: '总榜', value: 'all' },
]

const cronPresets = [
  { label: '每天 03:00', value: '0 3 * * *' },
  { label: '每 6h', value: '0 */6 * * *' },
  { label: '每 12h', value: '0 */12 * * *' },
  { label: '每周日', value: '0 4 * * 0' },
]

// ===== Visual Status & Donut Chart Math =====
const RING_R = 32
const RING_C = 2 * Math.PI * RING_R

const isRunning = computed(() => statusStore.runtimeState.is_running)
const progress = computed(() => statusStore.runtimeState.progress)
const lastRunTime = computed(() => statusStore.runtimeState.last_run_time || '')
const lastResult = computed(() => statusStore.runtimeState.last_result || '')
const nextRunTime = computed(() => statusStore.nextRunTime)

const lastCounts = computed(() => {
  if (isRunning.value && progress.value) {
    return {
      success: progress.value.success || 0,
      skipped: progress.value.skipped || 0,
      failed: progress.value.failed || 0,
      total: progress.value.total || 0,
      done: progress.value.done || 0,
      current: progress.value.current || '',
    }
  }
  const text = lastResult.value
  const pick = (re: RegExp) => {
    const m = text.match(re)
    return m ? Number(m[1]) : 0
  }
  const success = pick(/成功\s*(\d+)/)
  const skipped = pick(/跳过\s*(\d+)/)
  const failed = pick(/失败\s*(\d+)/)
  return {
    success,
    skipped,
    failed,
    total: success + skipped + failed,
    done: success + failed,
    current: '',
  }
})

// Segmented SVG donut arcs for last run (idle) or live progress (running)
const donutSegments = computed(() => {
  if (isRunning.value) {
    const total = lastCounts.value.total
    const ratio = total > 0 ? Math.min(1, lastCounts.value.done / total) : 0.25
    const len = ratio * RING_C
    return [
      {
        key: 'progress',
        label: total ? `已处理 ${lastCounts.value.done} / ${total}` : '正在准备',
        color: 'var(--dy-red)',
        dash: `${len} ${RING_C}`,
        offset: 0,
        indeterminate: total === 0,
      },
    ]
  }
  const { success, skipped, failed, total } = lastCounts.value
  if (total === 0) return []
  const parts = [
    { key: 'success', label: '成功', value: success, color: 'var(--ring-success)' },
    { key: 'skipped', label: '跳过', value: skipped, color: 'var(--ring-skipped)' },
    { key: 'failed', label: '失败', value: failed, color: 'var(--dy-red)' },
  ].filter((p) => p.value > 0)

  let offset = 0
  return parts.map((p) => {
    const len = (p.value / total) * RING_C
    const seg = {
      key: p.key,
      label: `${p.label} ${p.value}`,
      color: p.color,
      dash: `${parts.length > 1 ? len - Math.min(2.2, len / 2) : len} ${RING_C}`,
      offset: -offset,
      indeterminate: false,
    }
    offset += len
    return seg
  })
})

const shortTime = (ts: string | null | undefined) => {
  if (!ts) return '—'
  const parts = ts.split(' ')
  if (parts.length === 2) {
    const dateShort = parts[0].slice(5) // MM-DD
    const timeShort = parts[1].slice(0, 5) // HH:mm
    return `${dateShort} ${timeShort}`
  }
  return ts
}

const isCustomCron = computed(
  () => !cronPresets.some((p) => p.value === scheduleCron.value.trim())
)

const ruleRangeOptions = [
  { label: '日榜', value: 'daily' },
  { label: '周榜', value: 'weekly' },
  { label: '月榜', value: 'monthly' },
  { label: '总榜', value: 'all' },
  { label: '宝藏', value: 'treasure' },
  { label: '飙升/热门', value: 'trending' },
  { label: '最新', value: 'newest' },
]

const archiveModes: { label: string; value: ArchiveMode }[] = [
  { label: '平铺', value: 'flat' },
  { label: '按日期', value: 'date' },
  { label: '按作者', value: 'author' },
]

function toggleEnabledSource(sourceId: string) {
  const list = [...enabledSources.value]
  const idx = list.indexOf(sourceId)
  if (idx >= 0) {
    if (list.length <= 1) {
      ElMessage.warning('至少需要保留一个启用的数据源')
      return
    }
    list.splice(idx, 1)
    enabledSources.value = list
    if (defaultSource.value === sourceId) {
      defaultSource.value = list[0]
    }
  } else {
    enabledSources.value = sourceOptions.value
      .map((s) => s.value)
      .filter((v) => v === sourceId || list.includes(v))
  }
}

function addExtraRule() {
  if (extraRules.value.length >= 5) return
  extraRules.value.push({
    source: defaultSource.value || 'pektino',
    range: 'trending',
    max_downloads: 5,
    enabled: true,
  })
}

function removeExtraRule(idx: number) {
  extraRules.value.splice(idx, 1)
}

async function refreshStats() {
  try {
    const r = await historyApi.stats()
    if (r.ok && r.stats) historyStats.value = r.stats
  } catch {
    // ignore
  }
}

const isDirty = computed(() => {
  const cfg = configStore.config
  if (!cfg) return false
  return (
    downloadRoot.value.trim() !== (cfg.download_root || '') ||
    posterRoot.value.trim() !== (cfg.poster_root || '') ||
    proxy.value.trim() !== (cfg.proxy || '') ||
    autoDownloadEnabled.value !== (cfg.auto_download_enabled !== false) ||
    scheduleCron.value.trim() !== (cfg.schedule_cron || '0 3 * * *') ||
    Number(maxDailyDownloads.value) !== (cfg.max_daily_downloads || 10) ||
    rankingRange.value !== (cfg.ranking_range || 'daily') ||
    archiveMode.value !== (cfg.archive_mode || 'flat') ||
    Number(minDurationSeconds.value) !== (cfg.min_duration_seconds || 0) ||
    defaultSource.value !== (cfg.default_source || 'pektino') ||
    JSON.stringify(enabledSources.value) !==
      JSON.stringify(cfg.enabled_sources || sourceOptions.value.map((s) => s.value)) ||
    JSON.stringify(extraRules.value) !== JSON.stringify(cfg.extra_rules || []) ||
    openApiKey.value.trim() !== (cfg.open_api_key || '')
  )
})

const advancedActiveCount = computed(() => {
  let n = 0
  if (posterRoot.value.trim()) n += 1
  if (openApiKey.value.trim()) n += 1
  if (isCustomCron.value) n += 1
  if (archiveMode.value !== 'flat') n += 1
  if (Number(minDurationSeconds.value) > 0) n += 1
  if (enabledSources.value.length < sourceOptions.value.length) n += 1
  if (extraRules.value.length > 0) n += extraRules.value.length
  return n
})

const netState = computed<'ok' | 'fail' | 'idle'>(() => {
  if (!checkResult.value) return 'idle'
  return checkResult.value.proxy.ok ? 'ok' : 'fail'
})

const netLabel = computed(() => {
  if (checking.value) return '检测中'
  if (checkResult.value) {
    const mode = checkResult.value.mode === 'direct' ? '直连' : '代理'
    return checkResult.value.proxy.ok
      ? `${checkResult.value.proxy.elapsed_ms ?? 0}ms`
      : `${mode}失败`
  }
  return proxy.value.trim() ? '代理' : '直连'
})

const curlExample = computed(() => {
  const origin = typeof window !== 'undefined' ? window.location.origin : 'http://127.0.0.1:2617'
  const key = openApiKey.value.trim() || '<YOUR_OPEN_API_KEY>'
  return [
    `curl -X POST "${origin}/api/open/download" \\`,
    `  -H "Content-Type: application/json" \\`,
    `  -d '{"url": "https://example.com/a.mp4", "path": "/data/downloads/a.mp4", "key": "${key}"}'`,
  ].join('\n')
})

function stepMax(delta: number) {
  const next = Number(maxDailyDownloads.value || 1) + delta
  maxDailyDownloads.value = Math.min(200, Math.max(1, next))
}

async function copyText(text: string, okMsg: string) {
  if (!text) return
  try {
    await navigator.clipboard.writeText(text)
    ElMessage.success(okMsg)
  } catch {
    const ta = document.createElement('textarea')
    ta.value = text
    document.body.appendChild(ta)
    ta.select()
    document.execCommand('copy')
    document.body.removeChild(ta)
    ElMessage.success(okMsg)
  }
}

function generateApiKey() {
  const bytes = new Uint8Array(16)
  crypto.getRandomValues(bytes)
  openApiKey.value = Array.from(bytes, (b) => b.toString(16).padStart(2, '0')).join('')
  ElMessage.success('已生成，点击保存生效')
}

function populateForm() {
  const config = configStore.config
  if (!config) return
  downloadRoot.value = config.download_root || ''
  maxDailyDownloads.value = config.max_daily_downloads || 10
  posterRoot.value = config.poster_root || ''
  proxy.value = config.proxy || ''
  autoDownloadEnabled.value = config.auto_download_enabled !== false
  scheduleCron.value = config.schedule_cron || '0 3 * * *'
  rankingRange.value = config.ranking_range || 'daily'
  archiveMode.value = config.archive_mode || 'flat'
  minDurationSeconds.value = config.min_duration_seconds || 0
  defaultSource.value = config.default_source || 'pektino'
  enabledSources.value = config.enabled_sources?.length
    ? [...config.enabled_sources]
    : sourceOptions.value.map((s) => s.value)
  extraRules.value = (config.extra_rules || []).map((r) => ({
    source: r.source || config.default_source || 'pektino',
    range: r.range,
    max_downloads: r.max_downloads,
    enabled: r.enabled,
  }))
  openApiKey.value = config.open_api_key || ''
}

async function validateDir() {
  const dir = downloadRoot.value.trim()
  if (!dir) {
    dirValid.value = false
    dirError.value = '目录路径不能为空'
    return
  }
  try {
    const result = await api.checkDir(dir)
    dirValid.value = result.ok
    dirError.value = result.ok ? '' : result.error || '目录无效'
  } catch {
    dirValid.value = false
    dirError.value = '无法验证'
  }
}

function onDownloadRootInput() {
  downloadRootDirty.value = true
  scheduleQuickSave(500)
  validateDir()
}

function scheduleQuickSave(delay = 0) {
  if (quickSaveTimer !== null) window.clearTimeout(quickSaveTimer)
  quickSaveTimer = window.setTimeout(async () => {
    if (!downloadRootDirty.value) return
    const snapshot = downloadRoot.value
    const result = await configStore.saveQuickDownloadRoot(snapshot.trim())
    if (result.ok && downloadRoot.value === snapshot) {
      downloadRootDirty.value = false
    }
  }, delay)
}

async function flushQuickSave() {
  if (quickSaveTimer !== null) {
    window.clearTimeout(quickSaveTimer)
    quickSaveTimer = null
  }
  if (!downloadRootDirty.value) return true
  const result = await configStore.saveQuickDownloadRoot(downloadRoot.value.trim())
  if (result.ok) {
    downloadRootDirty.value = false
    return true
  }
  return false
}

async function saveAll() {
  const count = Number(maxDailyDownloads.value)
  if (!Number.isInteger(count) || count < 1) {
    ElMessage.error('数量上限须大于等于 1')
    return
  }
  if (!configStore.config) {
    ElMessage.warning('配置尚未加载')
    return
  }
  saving.value = true
  try {
    await configStore.save({
      download_root: downloadRoot.value.trim(),
      poster_root: posterRoot.value.trim(),
      proxy: proxy.value.trim(),
      auto_download_enabled: autoDownloadEnabled.value,
      schedule_cron: scheduleCron.value.trim() || '0 3 * * *',
      max_daily_downloads: count,
      ranking_range: rankingRange.value || 'daily',
      archive_mode: archiveMode.value,
      min_duration_seconds: Math.max(0, Number(minDurationSeconds.value) || 0),
      default_source: defaultSource.value || 'pektino',
      enabled_sources: [...enabledSources.value],
      extra_rules: extraRules.value.map((r) => ({
        source: r.source || defaultSource.value || 'pektino',
        range: r.range,
        max_downloads: Math.max(1, Number(r.max_downloads) || 1),
        enabled: r.enabled,
      })),
      open_api_key: openApiKey.value.trim(),
    })
    if (quickSaveTimer !== null) {
      window.clearTimeout(quickSaveTimer)
      quickSaveTimer = null
    }
    downloadRootDirty.value = false
    await statusStore.refresh()
    ElMessage.success('已保存')
  } catch {
    // handled by interceptor
  } finally {
    saving.value = false
  }
}

async function runNow() {
  const ok = await flushQuickSave()
  if (!ok) {
    ElMessage.error('配置自动保存失败')
    return
  }
  try {
    const result = await api.runNow()
    if (!result.ok) {
      ElMessage.error(result.message || '启动失败')
    } else if (result.message) {
      ElMessage.info(result.message)
    }
    await statusStore.refresh()
  } catch {
    // handled
  }
}

async function checkProxy() {
  checking.value = true
  checkResult.value = null
  try {
    checkResult.value = await api.checkProxy(proxy.value.trim(), defaultSource.value)
  } catch {
    // handled
  } finally {
    checking.value = false
  }
}

function openApiSection() {
  showAdvanced.value = true
}

watch(proxy, () => {
  checkResult.value = null
})

async function loadSourceOptions() {
  try {
    const res = await waterfallApi.sources()
    if (res.sources?.length) {
      sourceOptions.value = res.sources.map((s) => ({ label: s.label, value: s.id }))
    }
  } catch {
    // keep fallback list
  }
}

onMounted(async () => {
  await Promise.all([configStore.load(), loadSourceOptions()])
  populateForm()
  validateDir()
  refreshStats()
})

onBeforeUnmount(() => {
  if (quickSaveTimer !== null) window.clearTimeout(quickSaveTimer)
})
</script>

<template>
  <div class="task-page">
    <!-- Minimal Action Header -->
    <header class="task-header">
      <div class="head-left">
        <h1 class="page-heading">下载任务</h1>
        <span class="head-state" :class="{ 'is-running': isRunning }">
          <span class="status-dot" :class="{ 'is-running': isRunning }" />
          {{ isRunning ? '运行中' : '空闲' }}
        </span>
      </div>
      <div class="header-actions">
        <el-button @click="library.panel = 'history'">
          <AppIcon name="history" :size="16" />
          历史 · {{ historyStats.downloaded }}
        </el-button>
        <el-button class="save-btn" :loading="saving" @click="saveAll">
          <span v-if="isDirty && !saving" class="dirty-dot" aria-label="有未保存更改" />
          <AppIcon v-else-if="!saving" name="check" :size="16" :stroke-width="2.4" />
          保存
        </el-button>
        <el-button type="primary" :loading="isRunning" @click="runNow">
          <AppIcon v-if="!isRunning" name="play-fill" :size="16" />
          {{ isRunning ? '执行中' : '立即执行' }}
        </el-button>
      </div>
    </header>

    <!-- Visual Overview Bar: Donut Gauge + Timeline + Health Lights -->
    <section class="visual-strip" aria-label="任务概览">
      <!-- 1. Donut / Live Progress Ring -->
      <div class="donut-widget" aria-label="下载统计">
        <svg class="donut-svg" width="76" height="76" viewBox="0 0 80 80">
          <circle
            cx="40"
            cy="40"
            :r="RING_R"
            fill="none"
            stroke="rgba(255,255,255,0.08)"
            stroke-width="7"
          />
          <circle
            v-for="seg in donutSegments"
            :key="seg.key"
            cx="40"
            cy="40"
            :r="RING_R"
            fill="none"
            :stroke="seg.color"
            stroke-width="7"
            stroke-linecap="butt"
            :stroke-dasharray="seg.dash"
            :stroke-dashoffset="seg.offset"
            transform="rotate(-90 40 40)"
            :class="{ 'ring-spin': seg.indeterminate }"
          >
            <title>{{ seg.label }}</title>
          </circle>
        </svg>
        <div class="donut-center">
          <template v-if="isRunning">
            <span class="donut-num" :class="{ 'is-long': lastCounts.total >= 100 }">
              {{ lastCounts.total > 0 ? `${lastCounts.done}/${lastCounts.total}` : '…' }}
            </span>
          </template>
          <template v-else>
            <span class="donut-num">
              {{ lastCounts.total > 0 ? lastCounts.success : '—' }}
            </span>
            <span class="donut-cap">{{ lastCounts.total > 0 ? '成功' : '待命' }}</span>
          </template>
        </div>

        <div class="donut-legend">
          <span class="leg-item" title="成功">
            <i class="leg-dot is-ok" aria-hidden="true" />成功
            <span class="text-monospace">{{ lastCounts.success }}</span>
          </span>
          <span class="leg-item" title="跳过">
            <i class="leg-dot is-skip" aria-hidden="true" />跳过
            <span class="text-monospace">{{ lastCounts.skipped }}</span>
          </span>
          <span class="leg-item" title="失败">
            <i class="leg-dot is-fail" aria-hidden="true" />失败
            <span class="text-monospace">{{ lastCounts.failed }}</span>
          </span>
        </div>
      </div>

      <div class="strip-divider" aria-hidden="true" />

      <!-- 2. Visual Schedule Timeline -->
      <div class="timeline-widget">
        <div class="tl-row">
          <div class="tl-node">
            <span class="tl-label">上次</span>
            <span class="tl-time text-monospace">{{ shortTime(lastRunTime) }}</span>
          </div>
          <div class="tl-track" aria-hidden="true">
            <span class="tl-dot is-past" />
            <span class="tl-line" />
            <span class="tl-dot is-now" :class="{ 'is-running': isRunning }" />
            <span class="tl-line" :class="{ 'is-dashed': !autoDownloadEnabled }" />
            <span class="tl-dot" :class="autoDownloadEnabled ? 'is-next' : 'is-off'" />
          </div>
          <div class="tl-node is-right">
            <span class="tl-label">{{ autoDownloadEnabled ? '下次' : '定时' }}</span>
            <span class="tl-time text-monospace">
              {{ autoDownloadEnabled ? shortTime(nextRunTime) : '已暂停' }}
            </span>
          </div>
        </div>
        <div v-if="isRunning && lastCounts.current" class="tl-current text-monospace">
          正在处理 {{ lastCounts.current }}
        </div>
        <div v-else class="tl-meta">
          <span class="tl-chip">
            <AppIcon name="globe" :size="12" />
            {{ sourceOptions.find((s) => s.value === defaultSource)?.label || defaultSource }}
          </span>
          <span class="tl-chip">
            <AppIcon name="flame" :size="12" />
            {{ ranges.find((r) => r.value === rankingRange)?.label }}
          </span>
          <span class="tl-chip text-monospace">≤ {{ maxDailyDownloads }}</span>
          <span v-if="autoDownloadEnabled" class="tl-chip text-monospace">{{ scheduleCron }}</span>
        </div>
      </div>

      <div class="strip-divider" aria-hidden="true" />

      <!-- 3. Iconized Readiness Lights -->
      <div class="lights-widget" aria-label="组件状态">
        <div
          class="light-chip"
          :class="dirValid === true ? 'is-ok' : dirValid === false ? 'is-fail' : ''"
          :title="dirError || downloadRoot"
        >
          <AppIcon name="drive" :size="14" />
          <span>目录</span>
          <i class="light-dot" />
        </div>

        <button
          type="button"
          class="light-chip is-btn"
          :class="netState === 'ok' ? 'is-ok' : netState === 'fail' ? 'is-fail' : ''"
          :title="checkResult?.proxy.error || '点击检测连通性'"
          @click="checkProxy"
        >
          <AppIcon v-if="checking" name="loader" :size="14" class="spin" />
          <AppIcon v-else name="wifi" :size="14" />
          <span>{{ netLabel }}</span>
          <i class="light-dot" />
        </button>

        <button
          type="button"
          class="light-chip is-btn"
          :class="autoDownloadEnabled ? 'is-active' : ''"
          title="点击切换定时下载"
          @click="autoDownloadEnabled = !autoDownloadEnabled"
        >
          <AppIcon name="clock" :size="14" />
          <span>{{ autoDownloadEnabled ? '自动' : '手动' }}</span>
          <i class="light-dot" />
        </button>

        <button
          type="button"
          class="light-chip is-btn"
          :class="openApiKey.trim() ? 'is-ok' : ''"
          title="开放下载接口状态（点击展开高级设置）"
          @click="openApiSection"
        >
          <AppIcon name="code" :size="14" />
          <span>API</span>
          <i class="light-dot" />
        </button>
      </div>
    </section>

    <!-- Streamlined Visual Settings Card -->
    <section class="settings-panel">
      <!-- Core 3 Visual Rows -->
      <div class="setting-row">
        <div class="row-label" title="视频下载根目录">
          <AppIcon name="drive" :size="15" />
          <span>下载目录</span>
        </div>
        <div class="row-control">
          <el-input
            v-model="downloadRoot"
            placeholder="D:\Downloads 或 /data/downloads"
            @input="onDownloadRootInput"
          />
          <span
            class="dir-icon-badge"
            :class="dirValid === true ? 'is-ok' : dirValid === false ? 'is-fail' : ''"
            :title="dirError || (dirValid ? '目录有效' : '检测中')"
          >
            <AppIcon
              :name="dirValid === true ? 'check-circle' : dirValid === false ? 'alert-circle' : 'loader'"
              :size="15"
              :class="{ spin: dirValid === null }"
            />
          </span>
        </div>
      </div>

      <div class="setting-row">
        <div class="row-label" title="HTTP 代理（留空直连）">
          <AppIcon name="globe" :size="15" />
          <span>网络</span>
        </div>
        <div class="row-control">
          <el-input v-model="proxy" placeholder="留空直连，或 http://127.0.0.1:7890" />
          <el-button :loading="checking" @click="checkProxy">
            <AppIcon v-if="!checking" name="wifi" :size="14" />
            测速
          </el-button>
        </div>
      </div>

      <div class="setting-row strategy-row">
        <div class="row-label">
          <AppIcon name="flame" :size="15" />
          <span>策略</span>
        </div>
        <div class="row-control strategy-controls">
          <!-- Default Source Switch -->
          <div class="seg-group" role="radiogroup" aria-label="默认数据源">
            <button
              v-for="s in enabledSourceOptions"
              :key="s.value"
              type="button"
              class="seg-btn"
              :class="{ 'is-active': defaultSource === s.value }"
              @click="defaultSource = s.value"
            >
              {{ s.label }}
            </button>
          </div>

          <!-- Visual Range Segmented Switch -->
          <div class="seg-group" role="radiogroup" aria-label="排行榜范围">
            <button
              v-for="r in ranges"
              :key="r.value"
              type="button"
              class="seg-btn"
              :class="{ 'is-active': rankingRange === r.value }"
              @click="rankingRange = r.value"
            >
              {{ r.label }}
            </button>
          </div>

          <!-- Visual Count Stepper -->
          <div class="stepper" title="每次下载数量上限">
            <button type="button" class="step-btn" aria-label="减少" @click="stepMax(-1)">−</button>
            <input
              v-model.number="maxDailyDownloads"
              type="number"
              min="1"
              max="200"
              class="step-val text-monospace"
              aria-label="每次下载上限"
            />
            <button type="button" class="step-btn" aria-label="增加" @click="stepMax(1)">+</button>
          </div>

          <!-- Schedule Switch + Visual Preset Chips -->
          <div class="cron-inline">
            <el-switch v-model="autoDownloadEnabled" />
            <div class="preset-group" :class="{ 'is-disabled': !autoDownloadEnabled }">
              <button
                v-for="p in cronPresets"
                :key="p.value"
                type="button"
                class="preset-chip"
                :class="{ 'is-active': autoDownloadEnabled && scheduleCron.trim() === p.value }"
                :disabled="!autoDownloadEnabled"
                @click="scheduleCron = p.value"
              >
                {{ p.label }}
              </button>
            </div>
          </div>
        </div>
      </div>

      <!-- Collapsible Advanced Section -->
      <button type="button" class="adv-toggle" :aria-expanded="showAdvanced" @click="showAdvanced = !showAdvanced">
        <span class="adv-left">
          <AppIcon name="settings" :size="14" />
          <span>高级</span>
          <span v-if="advancedActiveCount > 0" class="adv-badge text-monospace">{{ advancedActiveCount }}</span>
        </span>
        <AppIcon :name="showAdvanced ? 'chevron-up' : 'chevron-down'" :size="15" />
      </button>

      <div v-show="showAdvanced" class="adv-body">
        <div class="setting-row">
          <div class="row-label" title="本地视频扫描目录，留空回退至下载目录">
            <AppIcon name="folder" :size="15" />
            <span>媒体目录</span>
          </div>
          <div class="row-control">
            <el-input v-model="posterRoot" placeholder="留空则使用下载目录" />
          </div>
        </div>

        <div class="setting-row">
          <div class="row-label" title="自定义 5 位 Cron 表达式">
            <AppIcon name="clock" :size="15" />
            <span>Cron</span>
          </div>
          <div class="row-control">
            <el-input
              v-model="scheduleCron"
              class="text-monospace"
              placeholder="0 3 * * *"
              :disabled="!autoDownloadEnabled"
            />
          </div>
        </div>

        <div class="setting-row">
          <div class="row-label" title="下载文件归档目录规则">
            <AppIcon name="layers" :size="15" />
            <span>归档</span>
          </div>
          <div class="row-control strategy-controls">
            <div class="seg-group">
              <button
                v-for="m in archiveModes"
                :key="m.value"
                type="button"
                class="seg-btn"
                :class="{ 'is-active': archiveMode === m.value }"
                @click="archiveMode = m.value"
              >{{ m.label }}</button>
            </div>
            <div class="dur-filter" title="跳过短于该秒数的视频（0 不限制）">
              <span>最短</span>
              <input v-model.number="minDurationSeconds" type="number" min="0" max="3600" class="dur-input text-monospace" />
              <span>秒</span>
            </div>
          </div>
        </div>

        <div class="setting-row">
          <div class="row-label" title="开启或关闭各个数据源；单站失效时可临时关闭备用源">
            <AppIcon name="layers" :size="15" />
            <span>数据源</span>
          </div>
          <div class="row-control strategy-controls">
            <div class="preset-group">
              <button
                v-for="s in sourceOptions"
                :key="s.value"
                type="button"
                class="preset-chip"
                :class="{ 'is-active': enabledSources.includes(s.value) }"
                @click="toggleEnabledSource(s.value)"
              >
                {{ enabledSources.includes(s.value) ? '✓ ' : '' }}{{ s.label }}
              </button>
            </div>
            <span class="source-hint">HotBunny/Porn4Fans/Perverzija/XGroovy 触发 CF 挑战，FikFap/PH 依赖 HLS，Erome 强校验 Referer，暂未接入</span>
          </div>
        </div>

        <div class="setting-row">
          <div class="row-label" title="附加定时下载规则">
            <AppIcon name="bolt" :size="15" />
            <span>多规则</span>
          </div>
          <div class="row-control rules-col">
            <div v-for="(rule, idx) in extraRules" :key="idx" class="rule-item">
              <el-switch v-model="rule.enabled" size="small" />
              <div class="seg-group">
                <button
                  v-for="s in enabledSourceOptions"
                  :key="s.value"
                  type="button"
                  class="seg-btn is-sm"
                  :class="{ 'is-active': (rule.source || defaultSource) === s.value }"
                  @click="rule.source = s.value"
                >{{ s.label }}</button>
              </div>
              <div class="seg-group">
                <button
                  v-for="opt in ruleRangeOptions"
                  :key="opt.value"
                  type="button"
                  class="seg-btn is-sm"
                  :class="{ 'is-active': rule.range === opt.value }"
                  @click="rule.range = opt.value"
                >{{ opt.label }}</button>
              </div>
              <input v-model.number="rule.max_downloads" type="number" min="1" max="100" class="dur-input text-monospace" title="上限" />
              <button type="button" class="rule-del" title="删除规则" @click="removeExtraRule(idx)">
                <AppIcon name="x" :size="13" />
              </button>
            </div>
            <el-button v-if="extraRules.length < 5" size="small" @click="addExtraRule">
              <AppIcon name="plus" :size="13" />
              添加规则
            </el-button>
          </div>
        </div>

        <div class="setting-row">
          <div class="row-label" title="开放下载接口密钥，留空关闭">
            <AppIcon name="key" :size="15" />
            <span>API Key</span>
          </div>
          <div class="row-control key-controls">
            <el-input
              v-model="openApiKey"
              type="password"
              show-password
              class="text-monospace"
              placeholder="留空关闭开放接口"
            />
            <el-button
              :disabled="!openApiKey.trim()"
              title="复制 Key"
              @click="copyText(openApiKey.trim(), '已复制')"
            >
              <AppIcon name="copy" :size="14" />
            </el-button>
            <el-button title="随机生成" @click="generateApiKey">生成</el-button>
            <el-button title="查看接口示例" @click="apiDocOpen = true">
              <AppIcon name="code" :size="14" />
            </el-button>
          </div>
        </div>
      </div>
    </section>

    <div class="log-area">
      <LogPanel />
    </div>


    <!-- Open API Example Dialog -->
    <el-dialog v-model="apiDocOpen" title="开放下载接口" width="min(600px, 94vw)">
      <pre class="doc-code text-monospace">{{ curlExample }}</pre>
      <template #footer>
        <div class="dialog-footer">
          <el-button @click="apiDocOpen = false">关闭</el-button>
          <el-button type="primary" @click="copyText(curlExample, '已复制')">
            <AppIcon name="copy" :size="13" />
            复制
          </el-button>
        </div>
      </template>
    </el-dialog>
  </div>
</template>

<style scoped>
.task-page {
  height: 100%;
  min-height: min-content;
  display: flex;
  flex-direction: column;
  gap: 14px;
}

/* Header */
.task-header {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 10px 12px;
  flex-wrap: wrap;
  flex-shrink: 0;
}
.head-left {
  display: flex;
  align-items: center;
  gap: 10px;
  flex-shrink: 0;
}
.page-heading {
  margin: 0;
  font-size: 22px;
  font-weight: 600;
  color: var(--dy-text-1);
  white-space: nowrap;
}
.head-state {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  height: 24px;
  padding: 0 10px;
  border-radius: 12px;
  background: rgba(255, 255, 255, 0.06);
  font-size: 12px;
  color: var(--dy-text-2);
  white-space: nowrap;
}
.head-state.is-running {
  color: var(--dy-green);
}

.header-actions {
  display: flex;
  align-items: center;
  gap: 8px;
  flex-wrap: wrap;
}

.dirty-dot {
  width: 6px;
  height: 6px;
  border-radius: 50%;
  background: var(--dy-red);
}

/* Visual Overview Bar */
.visual-strip {
  flex-shrink: 0;
  display: flex;
  align-items: center;
  gap: 20px;
  padding: 16px 20px;
  background: var(--dy-surface);
  border-radius: 12px;
}

.strip-divider {
  width: 1px;
  height: 56px;
  background: var(--dy-line);
  flex-shrink: 0;
}

/* Donut Widget */
.donut-widget {
  --ring-success: #00b697;
  --ring-skipped: #847ff4;
  position: relative;
  display: flex;
  align-items: center;
  gap: 16px;
  flex-shrink: 0;
}
.donut-svg {
  display: block;
}
.ring-spin {
  transform-origin: 40px 40px;
  animation: dy-spin 1.4s linear infinite;
}
.donut-center {
  position: absolute;
  left: 0;
  top: 50%;
  transform: translateY(-50%);
  width: 76px;
  height: 76px;
  display: flex;
  flex-direction: column;
  align-items: center;
  justify-content: center;
  pointer-events: none;
}
.donut-num {
  font-variant-numeric: tabular-nums;
  font-size: 15px;
  font-weight: 700;
  color: #fff;
  line-height: 1.1;
}
.donut-num.is-long { font-size: 12px; letter-spacing: -.5px; }
.donut-cap {
  margin-top: 2px;
  font-size: 11px;
  color: var(--dy-text-3);
}

.donut-legend {
  display: flex;
  flex-direction: column;
  gap: 6px;
}
.leg-item {
  display: inline-flex;
  align-items: center;
  gap: 7px;
  font-size: 13px;
  color: var(--dy-text-1);
}
.leg-dot {
  width: 8px;
  height: 8px;
  border-radius: 50%;
}
.leg-dot.is-ok {
  background: var(--ring-success);
}
.leg-dot.is-skip {
  background: var(--ring-skipped);
}
.leg-dot.is-fail {
  background: var(--dy-red);
}

/* Timeline Widget */
.timeline-widget {
  flex: 1;
  min-width: 180px;
  display: flex;
  flex-direction: column;
  gap: 10px;
}
.tl-row {
  display: flex;
  align-items: center;
  gap: 12px;
}
.tl-node {
  display: flex;
  flex-direction: column;
  gap: 2px;
  flex-shrink: 0;
}
.tl-node.is-right {
  align-items: flex-end;
}
.tl-label {
  font-size: 11px;
  color: var(--dy-text-3);
}
.tl-time {
  font-size: 13px;
  font-weight: 600;
  color: var(--dy-text-1);
}

.tl-track {
  flex: 1;
  min-width: 48px;
  display: flex;
  align-items: center;
}
.tl-dot {
  width: 8px;
  height: 8px;
  border-radius: 50%;
  flex-shrink: 0;
  background: rgba(255, 255, 255, 0.25);
}
.tl-dot.is-past {
  background: var(--dy-green);
}
.tl-dot.is-now {
  width: 10px;
  height: 10px;
  background: #fff;
}
.tl-dot.is-now.is-running {
  background: var(--dy-red);
}
.tl-dot.is-next {
  background: rgba(255, 255, 255, 0.55);
}
.tl-dot.is-off {
  background: rgba(255, 255, 255, 0.16);
}
.tl-line {
  flex: 1;
  height: 1.5px;
  background: rgba(255, 255, 255, 0.14);
}
.tl-line.is-dashed {
  background: transparent;
  border-top: 1.5px dashed rgba(255, 255, 255, 0.14);
}

.tl-current {
  overflow-wrap: anywhere;
  font-size: 12px;
  color: var(--dy-red);
}
.tl-meta {
  display: flex;
  align-items: center;
  gap: 8px;
  flex-wrap: wrap;
}
.tl-chip {
  display: inline-flex;
  align-items: center;
  gap: 4px;
  height: 22px;
  padding: 0 8px;
  border-radius: 4px;
  background: rgba(255, 255, 255, 0.06);
  font-size: 11.5px;
  color: var(--dy-text-2);
}

/* Readiness Light Chips */
.lights-widget {
  display: grid;
  grid-template-columns: repeat(2, minmax(84px, auto));
  gap: 8px;
  flex-shrink: 0;
}
.light-chip {
  height: 32px;
  padding: 0 11px;
  border-radius: 8px;
  border: 1px solid var(--dy-line);
  background: var(--dy-fill-subtle);
  color: var(--dy-text-2);
  font-family: inherit;
  font-size: 12px;
  font-weight: 500;
  display: inline-flex;
  align-items: center;
  gap: 6px;
  white-space: nowrap;
}
.light-chip.is-btn {
  cursor: pointer;
}
.light-chip.is-btn:hover {
  border-color: rgba(255, 255, 255, 0.22);
  color: #fff;
}
.light-dot {
  margin-left: auto;
  width: 6px;
  height: 6px;
  border-radius: 50%;
  background: rgba(255, 255, 255, 0.24);
}
.light-chip.is-ok {
  color: rgba(255, 255, 255, 0.9);
}
.light-chip.is-ok .light-dot {
  background: var(--dy-green);
}
.light-chip.is-fail {
  color: var(--dy-red);
}
.light-chip.is-fail .light-dot {
  background: var(--dy-red);
}
.light-chip.is-active {
  color: #fff;
}
.light-chip.is-active .light-dot {
  background: var(--dy-red);
}

/* Streamlined Settings Panel */
.settings-panel {
  flex-shrink: 0;
  background: var(--dy-surface);
  border-radius: 12px;
  overflow: hidden;
}

.setting-row {
  display: flex;
  align-items: center;
  gap: 16px;
  padding: 12px 18px;
  border-bottom: 1px solid var(--dy-line);
}
.adv-body .setting-row:last-child {
  border-bottom: none;
}

.row-label {
  width: 92px;
  flex-shrink: 0;
  display: inline-flex;
  align-items: center;
  gap: 8px;
  font-size: 14px;
  color: var(--dy-text-2);
  white-space: nowrap;
}

.row-control {
  flex: 1;
  min-width: 0;
  display: flex;
  align-items: center;
  gap: 8px;
}
.row-control .el-input {
  flex: 1;
  min-width: 0;
}
.row-control :deep(.el-button + .el-button) {
  margin-left: 0;
}

.dir-icon-badge {
  width: 30px;
  height: 30px;
  flex-shrink: 0;
  display: inline-flex;
  align-items: center;
  justify-content: center;
  color: var(--dy-text-3);
}
.dir-icon-badge.is-ok {
  color: var(--dy-green);
}
.dir-icon-badge.is-fail {
  color: var(--dy-red);
}

/* Visual Strategy Row */
.strategy-controls {
  flex-wrap: wrap;
  gap: 12px;
}

.seg-group {
  display: inline-flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 2px;
  padding: 3px;
  border-radius: 8px;
  background: var(--dy-fill-subtle);
  max-width: 100%;
}
.seg-btn {
  height: 28px;
  padding: 0 12px;
  border: none;
  border-radius: 6px;
  background: transparent;
  color: var(--dy-text-2);
  font-family: inherit;
  font-size: 13px;
  font-weight: 500;
  cursor: pointer;
  white-space: nowrap;
}
.seg-btn:hover {
  color: #fff;
}
.seg-btn.is-active {
  background: rgba(255, 255, 255, 0.14);
  color: #fff;
  font-weight: 600;
}

.stepper {
  display: inline-flex;
  align-items: center;
  height: 34px;
  border-radius: 8px;
  background: var(--dy-fill-subtle);
  overflow: hidden;
}
.step-btn {
  width: 30px;
  height: 100%;
  border: none;
  background: transparent;
  color: var(--dy-text-2);
  font-size: 16px;
  cursor: pointer;
}
.step-btn:hover {
  background: rgba(255, 255, 255, 0.08);
  color: #fff;
}
.step-val {
  width: 44px;
  height: 100%;
  border: none;
  outline: none;
  background: transparent;
  color: #fff;
  font-size: 13px;
  font-weight: 600;
  text-align: center;
  -moz-appearance: textfield;
}
.step-val::-webkit-outer-spin-button,
.step-val::-webkit-inner-spin-button {
  -webkit-appearance: none;
  margin: 0;
}

.cron-inline {
  display: flex;
  align-items: center;
  gap: 10px;
  flex-wrap: wrap;
}
.preset-group {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  flex-wrap: wrap;
}
.preset-group.is-disabled {
  opacity: 0.4;
}
.preset-chip {
  height: 28px;
  padding: 0 10px;
  border: 1px solid var(--dy-line);
  border-radius: 6px;
  background: var(--dy-fill-subtle);
  color: var(--dy-text-2);
  font-family: inherit;
  font-size: 12px;
  cursor: pointer;
  white-space: nowrap;
}
.preset-chip:hover:not(:disabled) {
  color: #fff;
  border-color: rgba(255, 255, 255, 0.24);
}
.preset-chip.is-active {
  background: rgba(254, 44, 85, 0.16);
  border-color: rgba(254, 44, 85, 0.5);
  color: #fff;
}
.preset-chip:disabled {
  cursor: not-allowed;
}

/* Collapsible Advanced */
.adv-toggle {
  width: 100%;
  background: none;
  border: none;
  font-family: inherit;
  display: flex;
  align-items: center;
  justify-content: space-between;
  padding: 10px 18px;
  font-size: 13px;
  color: var(--dy-text-2);
  cursor: pointer;
  user-select: none;
}
.adv-toggle:hover {
  background: rgba(255, 255, 255, 0.03);
  color: #fff;
}
.adv-left {
  display: inline-flex;
  align-items: center;
  gap: 6px;
}
.adv-badge {
  min-width: 18px;
  height: 18px;
  padding: 0 5px;
  border-radius: 9px;
  background: rgba(255, 255, 255, 0.12);
  color: #fff;
  font-size: 11px;
  display: inline-flex;
  align-items: center;
  justify-content: center;
}

.adv-body {
  border-top: 1px solid var(--dy-line);
  background: rgba(0, 0, 0, 0.14);
}

.key-controls {
  flex-wrap: nowrap;
}

.dur-filter {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  font-size: 12px;
  color: var(--dy-text-2);
}
.dur-input {
  width: 56px;
  height: 28px;
  border: 1px solid var(--dy-line-strong);
  border-radius: 6px;
  background: var(--dy-fill-subtle);
  color: #fff;
  text-align: center;
  font-size: 13px;
  outline: none;
}

.rules-col {
  flex-direction: column;
  align-items: flex-start;
  gap: 8px;
}
.rule-item {
  display: flex;
  align-items: center;
  gap: 8px;
  flex-wrap: wrap;
}
.seg-btn.is-sm {
  height: 24px;
  padding: 0 8px;
  font-size: 11.5px;
}
.rule-del {
  width: 24px;
  height: 24px;
  border: none;
  border-radius: 6px;
  background: rgba(255, 255, 255, 0.06);
  color: var(--dy-text-2);
  display: inline-flex;
  align-items: center;
  justify-content: center;
  cursor: pointer;
}
.rule-del:hover {
  background: rgba(254, 44, 85, 0.2);
  color: var(--dy-red);
}
.source-hint {
  font-size: 11.5px;
  color: var(--dy-text-3);
}

.log-area {
  flex: 1;
  min-height: 220px;
  display: flex;
}
.log-area > * {
  width: 100%;
}

.doc-code {
  margin: 0;
  padding: 14px;
  border-radius: 8px;
  background: var(--dy-terminal);
  color: rgba(255, 255, 255, 0.88);
  font-size: 13px;
  line-height: 1.6;
  overflow-x: auto;
  white-space: pre;
}

.dialog-footer {
  display: flex;
  justify-content: flex-end;
  gap: 8px;
}

@media (max-width: 980px) {
  .visual-strip {
    flex-wrap: wrap;
    gap: 16px;
  }
  .strip-divider {
    display: none;
  }
  .lights-widget {
    width: 100%;
    grid-template-columns: repeat(4, minmax(0, 1fr));
  }
}

@media (max-width: 900px) {
  .task-page {
    height: auto;
  }
  .log-area {
    flex: none;
    height: 360px;
  }
}

@media (max-width: 640px) {
  .task-page { gap: 12px; }
  .page-heading { font-size: 18px; }
  .header-actions { flex: 1 0 100%; }
  .header-actions :deep(.el-button) { flex: 1; }
  .visual-strip {
    gap: 12px;
    padding: 12px;
    flex-direction: column;
    align-items: stretch;
  }
  .donut-widget {
    width: 100%;
    justify-content: flex-start;
  }
  .donut-legend {
    flex: 1;
    flex-direction: row;
    justify-content: space-between;
    gap: 4px;
  }
  .leg-item {
    flex-direction: column-reverse;
    gap: 2px;
    font-size: 12px;
    color: var(--dy-text-3);
  }
  .leg-item span { color: white; font: 600 16px/22px system-ui, sans-serif; }
  .leg-dot { width: 12px; height: 3px; border-radius: 2px; }
  .timeline-widget {
    width: 100%;
    min-width: 0;
  }
  .lights-widget { gap: 5px; }
  .light-chip { justify-content: center; gap: 4px; padding: 0 3px; }
  .light-dot { margin-left: 0; }
  .tl-row { gap: 8px; }
  .tl-time { font-size: 12px; }
  .seg-btn { padding-inline: 9px; }
  .setting-row {
    flex-direction: column;
    align-items: stretch;
    gap: 8px;
    padding: 12px 14px;
  }
  .row-label {
    width: auto;
  }
  .key-controls { flex-wrap: wrap; }
  .key-controls .el-input { flex-basis: 100%; }
}
@media (max-width: 380px) {
  .lights-widget { grid-template-columns: repeat(2, minmax(0, 1fr)); }
  .header-actions { gap: 4px; }
  .header-actions :deep(.app-icon) { display: none; }
}
</style>
