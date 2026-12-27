import { defineStore } from 'pinia'
import { ref } from 'vue'
import { api, type AppConfig, type RuntimeState } from '@/api'

const DEFAULT_PROGRESS = {
  total: 0,
  done: 0,
  success: 0,
  skipped: 0,
  failed: 0,
  current: '',
}

export const useStatusStore = defineStore('status', () => {
  const runtimeState = ref<RuntimeState>({
    is_running: false,
    last_run_time: null,
    last_result: '尚未执行',
    progress: { ...DEFAULT_PROGRESS },
  })
  const nextRunTime = ref<string | null>(null)
  const logs = ref<string[]>([])
  const configPermalink = ref<AppConfig | null>(null)

  let timer: number | null = null
  let active = false

  function scheduleNext() {
    if (!active) return
    if (timer !== null) {
      window.clearTimeout(timer)
      timer = null
    }
    const delay = runtimeState.value.is_running ? 1500 : 5000
    timer = window.setTimeout(async () => {
      await refresh()
      scheduleNext()
    }, delay)
  }

  async function refresh() {
    try {
      const data = await api.getStatus()
      runtimeState.value = {
        ...data.state,
        progress: data.state.progress ?? { ...DEFAULT_PROGRESS },
      }
      nextRunTime.value = data.next_run_time ?? null
      logs.value = data.logs || []
      if (data.config) {
        configPermalink.value = data.config
      }
      return data
    } catch {
      return null
    }
  }

  function startPolling() {
    active = true
    scheduleNext()
  }

  function stopPolling() {
    active = false
    if (timer !== null) {
      window.clearTimeout(timer)
      timer = null
    }
  }

  return { runtimeState, nextRunTime, logs, configPermalink, refresh, startPolling, stopPolling }
})
