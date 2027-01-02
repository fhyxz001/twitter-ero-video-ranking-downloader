import { computed, ref } from 'vue'
import { defineStore } from 'pinia'
import { errorText, waterfallApi, type SourceInfo } from '@/api'

/** 数据源能力由服务端声明，任务页和远程视频页共用一份。 */
export const useSourcesStore = defineStore('sources', () => {
  const all = ref<SourceInfo[]>([])
  const defaultId = ref('')
  const error = ref('')
  let pending: Promise<void> | null = null

  const enabled = computed(() => all.value.filter((s) => s.enabled !== false))

  /** 并发调用共用同一次请求；force 用于保存设置之后 */
  function load(force = false): Promise<void> {
    if (!force && all.value.length) return Promise.resolve()
    pending ??= waterfallApi
      .sources()
      .then((r) => {
        all.value = r.sources || []
        defaultId.value = r.default_source || ''
        error.value = ''
      })
      .catch((e) => {
        error.value = errorText(e)
      })
      .finally(() => {
        pending = null
      })
    return pending
  }

  function find(id: string | null | undefined): SourceInfo | undefined {
    return all.value.find((s) => s.id === id)
  }

  function label(id: string | null | undefined): string {
    return find(id)?.label || id || ''
  }

  function rangeLabel(sourceId: string, rangeId: string): string {
    return find(sourceId)?.ranges.find((r) => r.id === rangeId)?.label || rangeId
  }

  return { all, enabled, defaultId, error, load, find, label, rangeLabel }
})
