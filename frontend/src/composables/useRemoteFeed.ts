import { computed, reactive, ref } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { errorText, waterfallApi, type AuthorRelation, type WaterfallItem } from '@/api'
import { useSearchStore } from '@/stores/search'
import { useSourcesStore } from '@/stores/sources'
import { cleanHandle } from '@/utils/format'
import { readPref, writePref } from '@/utils/storage'

const PREF_SOURCE = 'dy_wf_source'
const PREF_RANGE = 'dy_wf_range'
const PREF_SORT = 'dy_wf_sort'
const PREF_MIN_DUR = 'dy_wf_min_dur'
const PREF_UNDOWNLOADED = 'dy_wf_only_undownloaded'
/** 筛选后一条都不剩时最多自动多翻几页，避免一直请求源站 */
const MAX_EMPTY_PAGES = 3

const text = (value: unknown) => (typeof value === 'string' ? value : '')
const time = (value: string | null | undefined) => Date.parse(value || '') || 0

const COMPARE: Record<string, (a: WaterfallItem, b: WaterfallItem) => number> = {
  pv: (a, b) => (b.pv ?? 0) - (a.pv ?? 0),
  favorite: (a, b) => (b.favorite_count ?? 0) - (a.favorite_count ?? 0),
  newest: (a, b) => time(b.posted_at) - time(a.posted_at),
  duration_desc: (a, b) => (b.duration ?? 0) - (a.duration ?? 0),
  duration_asc: (a, b) => (a.duration ?? Infinity) - (b.duration ?? Infinity),
}

/** 远程榜单：当前源与榜单、分页、筛选。能选什么由服务端返回的能力决定。 */
export function useRemoteFeed(isDownloaded: (item: WaterfallItem) => boolean) {
  const route = useRoute()
  const router = useRouter()
  const sources = useSourcesStore()
  const search = useSearchStore()

  const sourceId = ref('')
  const rangeId = ref('')
  const categoryId = ref('')
  const sortId = ref(readPref(PREF_SORT) || 'default')
  const filters = reactive({
    minDuration: Number(readPref(PREF_MIN_DUR)) || 0,
    onlyUndownloaded: readPref(PREF_UNDOWNLOADED) === '1',
    onlyFollowed: false,
    showHidden: false,
    author: '',
  })

  const items = ref<WaterfallItem[]>([])
  const loading = ref(true)
  const loadingMore = ref(false)
  const error = ref('')
  const moreError = ref('')
  const hasNext = ref(false)
  const perPage = ref(30)
  const emptyPages = ref(0)
  let page = 0
  let seed = ''
  let seq = 0

  const source = computed(() => sources.enabled.find((s) => s.id === sourceId.value))
  const range = computed(() => source.value?.ranges.find((r) => r.id === rangeId.value))
  const sortable = computed(() => range.value?.sortable !== false && (source.value?.sorts.length ?? 0) > 1)
  const activeSort = computed(() => (sortable.value ? sortId.value : 'default'))

  const isHidden = (i: WaterfallItem) => Boolean(i.ignored) || i.author_relation === 'block'
  const hiddenCount = computed(() => items.value.filter(isHidden).length)

  const visible = computed(() => {
    const keyword = search.keyword.trim().toLowerCase()
    const list = items.value.filter((i) => {
      if (!filters.showHidden && isHidden(i)) return false
      if (filters.onlyUndownloaded && isDownloaded(i)) return false
      if (filters.onlyFollowed && i.author_relation !== 'follow') return false
      // 有的源不提供时长，未知时长不筛掉
      if (filters.minDuration > 0 && i.duration != null && i.duration < filters.minDuration) return false
      const handle = cleanHandle(i.tweet_account).toLowerCase()
      if (filters.author && handle !== filters.author.toLowerCase()) return false
      return !keyword || [i.title || '', i.id, handle].some((t) => t.toLowerCase().includes(keyword))
    })
    const compare = COMPARE[activeSort.value]
    return compare ? list.sort(compare) : list
  })

  const filterCount = computed(
    () =>
      Number(Boolean(categoryId.value)) +
      Number(activeSort.value !== 'default') +
      Number(filters.minDuration > 0) +
      Number(filters.onlyUndownloaded) +
      Number(filters.onlyFollowed) +
      Number(filters.showHidden) +
      Number(Boolean(filters.author))
  )

  const ranks = computed(() => {
    // 随机、最新这类没有名次可言；改了排序后原名次也不再对应
    if (range.value?.group !== 'rank') return new Map<string, number>()
    return new Map(items.value.map((i, index) => [i.id, index + 1]))
  })

  /** 换源或能力变化后，把不支持的选项退回默认 */
  function clamp() {
    const info = source.value
    if (!info) return
    if (!info.ranges.some((r) => r.id === rangeId.value)) {
      rangeId.value = (info.ranges.find((r) => r.id === 'daily') ?? info.ranges[0])?.id ?? ''
    }
    if (!info.categories.some((c) => c.id === categoryId.value)) categoryId.value = ''
    if (!info.sorts.some((s) => s.id === sortId.value)) sortId.value = 'default'
  }

  function syncUrl() {
    // 请求返回时用户可能已经离开，不能把他拉回来
    if (route.path !== '/waterfall') return
    const query = { source: sourceId.value, range: rangeId.value }
    if (route.query.source !== query.source || route.query.range !== query.range) router.replace({ path: '/waterfall', query })
  }

  const request = (target: number, refresh = false) =>
    waterfallApi.list({
      refresh,
      page: target,
      source: sourceId.value,
      range: rangeId.value,
      category: categoryId.value,
      sort: activeSort.value === 'default' ? '' : activeSort.value,
      seed,
    })

  /** refresh 用于用户主动点刷新：让服务端也跳过缓存 */
  async function reload(refresh = false) {
    const current = ++seq
    clamp()
    Object.assign(filters, { author: '' })
    loading.value = true
    loadingMore.value = false
    error.value = ''
    moreError.value = ''
    emptyPages.value = 0
    items.value = []
    hasNext.value = false
    page = 0
    // 随机榜翻页要用同一个种子，重新加载才换一批
    seed = rangeId.value === 'random' ? String(Date.now()) : ''
    try {
      const data = await request(1, refresh)
      if (current !== seq) return
      items.value = data.items || []
      perPage.value = data.config?.per_page || perPage.value
      page = data.pagination?.page || 1
      hasNext.value = Boolean(data.pagination?.has_next)
      syncUrl()
    } catch (e) {
      if (current === seq) error.value = errorText(e, '榜单加载失败')
    } finally {
      if (current === seq) loading.value = false
    }
  }

  async function loadMore(manual = false) {
    if (loading.value || loadingMore.value || !hasNext.value) return
    if (!manual && (moreError.value || search.keyword.trim() || emptyPages.value >= MAX_EMPTY_PAGES)) return
    if (manual) emptyPages.value = 0
    const current = seq
    const before = visible.value.length
    loadingMore.value = true
    moreError.value = ''
    try {
      const data = await request(page + 1)
      if (current !== seq) return
      const known = new Set(items.value.map((i) => i.id))
      const fresh = (data.items || []).filter((i) => !known.has(i.id))
      if (fresh.length) items.value = [...items.value, ...fresh]
      page = data.pagination?.page || page + 1
      hasNext.value = fresh.length > 0 && Boolean(data.pagination?.has_next)
      emptyPages.value = visible.value.length > before ? 0 : emptyPages.value + 1
    } catch (e) {
      if (current === seq) moreError.value = errorText(e, '加载更多失败')
    } finally {
      if (current === seq) loadingMore.value = false
    }
  }

  function setSource(id: string) {
    if (id === sourceId.value && !error.value) return
    sourceId.value = id
    writePref(PREF_SOURCE, id)
    reload()
  }

  function setRange(id: string) {
    if (id === rangeId.value && !error.value) return
    rangeId.value = id
    writePref(PREF_RANGE, id)
    reload()
  }

  function setCategory(id: string) {
    categoryId.value = id
    reload()
  }

  function setSort(id: string) {
    sortId.value = id
    writePref(PREF_SORT, id)
    reload()
  }

  function setMinDuration(seconds: number) {
    filters.minDuration = seconds
    writePref(PREF_MIN_DUR, String(seconds))
  }

  function toggleUndownloaded() {
    filters.onlyUndownloaded = !filters.onlyUndownloaded
    writePref(PREF_UNDOWNLOADED, filters.onlyUndownloaded ? '1' : '0')
  }

  function clearFilters() {
    Object.assign(filters, { onlyFollowed: false, author: '' })
    setMinDuration(0)
    if (filters.onlyUndownloaded) toggleUndownloaded()
  }

  function patch(id: string, change: Partial<WaterfallItem>) {
    items.value = items.value.map((i) => (i.id === id ? { ...i, ...change } : i))
  }

  function patchAuthor(handle: string, relation: AuthorRelation) {
    const target = handle.toLowerCase()
    items.value = items.value.map((i) =>
      cleanHandle(i.tweet_account).toLowerCase() === target ? { ...i, author_relation: relation } : i
    )
  }

  async function init() {
    await sources.load()
    if (!sources.enabled.length) {
      loading.value = false
      error.value = sources.error || '没有启用的数据源，请到下载任务的高级设置里开启'
      return
    }
    const wanted = [text(route.query.source), readPref(PREF_SOURCE), sources.defaultId]
    sourceId.value = wanted.find((id) => sources.enabled.some((s) => s.id === id)) ?? sources.enabled[0].id
    rangeId.value = text(route.query.range) || readPref(PREF_RANGE)
    await reload()
  }

  /** 从别的页面切回来：设置里关掉了当前源，或地址栏指定了别的榜单 */
  function resume() {
    if (!sourceId.value) return init()
    const wantedSource = text(route.query.source)
    const wantedRange = text(route.query.range)
    if (!source.value) {
      sourceId.value = sources.enabled[0]?.id ?? ''
      return reload()
    }
    const info = sources.enabled.find((s) => s.id === wantedSource)
    if (info && (wantedSource !== sourceId.value || (wantedRange !== rangeId.value && info.ranges.some((r) => r.id === wantedRange)))) {
      sourceId.value = wantedSource
      if (wantedRange) rangeId.value = wantedRange
      return reload()
    }
    syncUrl()
  }

  function dispose() {
    seq += 1
  }

  return reactive({
    sourceId,
    rangeId,
    categoryId,
    sortId,
    activeSort,
    filters,
    source,
    sortable,
    items,
    visible,
    hiddenCount,
    filterCount,
    ranks,
    loading,
    loadingMore,
    error,
    moreError,
    hasNext,
    perPage,
    emptyPages,
    reload,
    loadMore,
    setSource,
    setRange,
    setCategory,
    setSort,
    setMinDuration,
    toggleUndownloaded,
    clearFilters,
    patch,
    patchAuthor,
    init,
    resume,
    dispose,
  })
}

export type RemoteFeed = ReturnType<typeof useRemoteFeed>
