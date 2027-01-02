import { defineStore } from 'pinia'
import { computed, ref } from 'vue'
import { api, type AppConfig, type DownloadProgress, type RuntimeState } from '@/api'

const DEFAULT_PROGRESS: DownloadProgress = { total: 0, done: 0, success: 0, skipped: 0, failed: 0, current: '' }

export const useStatusStore = defineStore('status', () => {
  const runtimeState = ref<RuntimeState>({
    is_running: false,
    last_run_time: null,
    last_result: '尚未执行',
    progress: { ...DEFAULT_PROGRESS },
  })
  const nextRunTime = ref<string | null>(null)
  const logs = ref<string[]>([])
  const config = ref<AppConfig | null>(null)
  const configError = ref('')
  const offline = ref(false)
  const hasProxy = computed(() => Boolean(config.value?.proxy?.trim()))

  let timer: number | null = null
  let active = false
  let seq = 0

  function scheduleNext() {
    if (timer !== null) window.clearTimeout(timer)
    timer = null
    if (!active || document.hidden) return
    timer = window.setTimeout(refresh, runtimeState.value.is_running ? 1500 : 5000)
  }

  async function refresh() {
    const current = ++seq
    try {
      const data = await api.getStatus(true)
      if (current !== seq) return data
      runtimeState.value = { ...data.state, progress: data.state.progress ?? { ...DEFAULT_PROGRESS } }
      nextRunTime.value = data.next_run_time ?? null
      // 日志没变就保留原数组，避免日志面板每 5 秒重绘三百行
      const next = data.logs || []
      if (next.length !== logs.value.length || next[next.length - 1] !== logs.value[logs.value.length - 1]) {
        logs.value = next
      }
      if (data.config) config.value = data.config
      configError.value = data.config_error || ''
      offline.value = false
      return data
    } catch {
      if (current === seq) offline.value = true
      return null
    } finally {
      // 手动刷新后也按新状态重排轮询，任务一启动就切到快档
      if (current === seq) scheduleNext()
    }
  }

  function onVisibility() {
    if (!active) return
    if (document.hidden) scheduleNext()
    else refresh()
  }

  function startPolling() {
    if (active) return
    active = true
    document.addEventListener('visibilitychange', onVisibility)
    refresh()
  }

  function stopPolling() {
    active = false
    document.removeEventListener('visibilitychange', onVisibility)
    scheduleNext()
  }

  return { runtimeState, nextRunTime, logs, config, configError, offline, hasProxy, refresh, startPolling, stopPolling }
})
