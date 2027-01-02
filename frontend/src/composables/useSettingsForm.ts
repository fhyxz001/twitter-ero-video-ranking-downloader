import { computed, onBeforeUnmount, reactive, ref, watch } from 'vue'
import { ElMessage } from 'element-plus'
import { api, type AppConfig, type ArchiveMode, type CheckProxyResponse, type ExtraRule, type SaveConfigPayload } from '@/api'
import { useSourcesStore } from '@/stores/sources'
import { useStatusStore } from '@/stores/status'

export const DEFAULT_CRON = '0 3 * * *'
export const MAX_RULES = 10

/** 附加规则需要稳定的 key，删除中间一条时后面的输入框才不会错位 */
export type RuleForm = Required<ExtraRule> & { key: number }

let ruleKey = 0

function emptyForm() {
  return {
    downloadRoot: '',
    posterRoot: '',
    proxy: '',
    autoDownload: true,
    cron: DEFAULT_CRON,
    maxDaily: 10,
    range: 'daily',
    archiveMode: 'flat' as ArchiveMode,
    minDuration: 0,
    defaultSource: '',
    enabledSources: [] as string[],
    rules: [] as RuleForm[],
    /** null 表示不改；服务端不返回已设置的密钥 */
    apiKey: null as string | null,
    /** 每行一个目录 */
    openDirs: '',
    openLan: false,
  }
}

export type SettingsForm = ReturnType<typeof emptyForm>

const clampInt = (value: unknown, min: number, max: number, fallback: number) => {
  const n = Math.round(Number(value))
  return Number.isFinite(n) ? Math.min(max, Math.max(min, n)) : fallback
}

export function useSettingsForm() {
  const status = useStatusStore()
  const sources = useSourcesStore()

  const form = reactive<SettingsForm>(emptyForm())
  const loaded = ref(false)
  const saving = ref(false)
  const baseline = ref('')

  const dir = reactive({ state: 'checking' as 'checking' | 'ok' | 'bad', error: '' })
  const net = reactive({ checking: false, result: null as CheckProxyResponse | null })

  const enabledSources = computed(() => sources.all.filter((s) => form.enabledSources.includes(s.id)))

  /** 能用于定时任务的榜单；随机榜每次都不同，不适合 */
  function rangesOf(sourceId: string) {
    return sources.find(sourceId)?.ranges.filter((r) => r.schedulable !== false) ?? []
  }

  /** 换源后原来的榜单可能不存在：旧配置里 TwiIdol 的「总榜」就是年榜，其余退回日榜或第一个可用榜单 */
  function validRange(sourceId: string, range: string): string {
    const ids = rangesOf(sourceId).map((r) => r.id)
    if (!ids.length || ids.includes(range)) return range
    if (range === 'all' && ids.includes('yearly')) return 'yearly'
    return ids.includes('daily') ? 'daily' : ids[0]
  }

  function payload(): SaveConfigPayload {
    return {
      download_root: form.downloadRoot.trim(),
      poster_root: form.posterRoot.trim(),
      proxy: form.proxy.trim(),
      auto_download_enabled: form.autoDownload,
      schedule_cron: form.cron.trim() || DEFAULT_CRON,
      max_daily_downloads: clampInt(form.maxDaily, 1, 200, 10),
      ranking_range: form.range,
      archive_mode: form.archiveMode,
      min_duration_seconds: clampInt(form.minDuration, 0, 3600, 0),
      default_source: form.defaultSource,
      enabled_sources: [...form.enabledSources],
      extra_rules: form.rules.map((r) => ({
        source: r.source,
        range: r.range,
        max_downloads: clampInt(r.max_downloads, 1, 100, 5),
        enabled: r.enabled,
      })),
      ...(form.apiKey === null ? {} : { open_api_key: form.apiKey.trim() }),
      open_download_dirs: form.openDirs.split('\n').map((d) => d.trim()).filter(Boolean),
      open_download_allow_lan: form.openLan,
    }
  }

  const dirty = computed(() => loaded.value && JSON.stringify(payload()) !== baseline.value)

  function populate(config: AppConfig) {
    const fallbackSource = config.default_source || sources.defaultId || sources.all[0]?.id || ''
    Object.assign(form, {
      downloadRoot: config.download_root || '',
      posterRoot: config.poster_root || '',
      proxy: config.proxy || '',
      autoDownload: config.auto_download_enabled !== false,
      cron: config.schedule_cron || DEFAULT_CRON,
      maxDaily: config.max_daily_downloads || 10,
      range: validRange(fallbackSource, config.ranking_range || 'daily'),
      archiveMode: config.archive_mode || 'flat',
      minDuration: config.min_duration_seconds || 0,
      defaultSource: fallbackSource,
      enabledSources: config.enabled_sources?.length ? [...config.enabled_sources] : sources.all.map((s) => s.id),
      rules: (config.extra_rules || []).map((r) => ({
        key: ++ruleKey,
        source: r.source || fallbackSource,
        range: validRange(r.source || fallbackSource, r.range),
        max_downloads: r.max_downloads,
        enabled: r.enabled,
      })),
      apiKey: null,
      openDirs: (config.open_download_dirs || []).join('\n'),
      openLan: Boolean(config.open_download_allow_lan),
    })
    baseline.value = JSON.stringify(payload())
    loaded.value = true
  }

  function reset() {
    if (status.config) populate(status.config)
  }

  async function load() {
    const [data] = await Promise.all([status.refresh(), sources.load()])
    if (data?.config) populate(data.config)
    return loaded.value
  }

  async function save(): Promise<boolean> {
    if (saving.value || !loaded.value) return false
    if (!form.downloadRoot.trim()) {
      ElMessage.error('请填写下载目录')
      return false
    }
    saving.value = true
    try {
      await api.saveConfig(payload())
      const [data] = await Promise.all([status.refresh(), sources.load(true)])
      if (data?.config) populate(data.config)
      return true
    } catch {
      return false
    } finally {
      saving.value = false
    }
  }

  // ---- 数据源 ----

  function toggleSource(id: string) {
    if (!form.enabledSources.includes(id)) {
      form.enabledSources = sources.all.map((s) => s.id).filter((s) => s === id || form.enabledSources.includes(s))
      return
    }
    if (form.enabledSources.length <= 1) {
      ElMessage.warning('至少保留一个数据源')
      return
    }
    form.enabledSources = form.enabledSources.filter((s) => s !== id)
    if (form.defaultSource === id) setDefaultSource(form.enabledSources[0])
  }

  function setDefaultSource(id: string) {
    form.defaultSource = id
    form.range = validRange(id, form.range)
  }

  function addRule() {
    if (form.rules.length >= MAX_RULES) return
    const source = form.defaultSource
    const range = rangesOf(source).find((r) => r.id !== form.range)?.id ?? form.range
    form.rules.push({ key: ++ruleKey, source, range, max_downloads: 5, enabled: true })
  }

  function setRuleSource(rule: RuleForm, source: string) {
    rule.source = source
    rule.range = validRange(source, rule.range)
  }

  // ---- 检测 ----

  let dirTimer: number | null = null
  let dirSeq = 0

  async function checkDir() {
    const seq = ++dirSeq
    const path = form.downloadRoot.trim()
    if (!path) {
      Object.assign(dir, { state: 'bad', error: '请填写下载目录' })
      return
    }
    dir.state = 'checking'
    try {
      const r = await api.checkDir(path)
      if (seq !== dirSeq) return
      Object.assign(dir, { state: r.ok ? 'ok' : 'bad', error: r.ok ? '' : r.error || '目录无效' })
    } catch {
      if (seq === dirSeq) Object.assign(dir, { state: 'bad', error: '暂时无法检查目录' })
    }
  }

  watch(
    () => form.downloadRoot,
    () => {
      if (dirTimer !== null) window.clearTimeout(dirTimer)
      dirTimer = window.setTimeout(checkDir, 400)
    }
  )
  onBeforeUnmount(() => {
    if (dirTimer !== null) window.clearTimeout(dirTimer)
    dirSeq += 1
  })

  async function checkProxy() {
    if (net.checking) return
    const proxy = form.proxy.trim()
    net.checking = true
    net.result = null
    try {
      const r = await api.checkProxy(proxy, form.defaultSource)
      // 检测期间改过地址，结果就不算数
      if (form.proxy.trim() === proxy) net.result = r
    } catch {
      // 提示已由拦截器给出
    } finally {
      net.checking = false
    }
  }
  watch(
    () => [form.proxy, form.defaultSource],
    () => {
      net.result = null
    }
  )

  return {
    form,
    loaded,
    saving,
    dirty,
    dir,
    net,
    enabledSources,
    rangesOf,
    load,
    save,
    reset,
    toggleSource,
    setDefaultSource,
    addRule,
    setRuleSource,
    checkProxy,
  }
}

export type SettingsController = ReturnType<typeof useSettingsForm>
