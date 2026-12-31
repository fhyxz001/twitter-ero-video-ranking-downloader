<script setup lang="ts">
import { computed, nextTick, onBeforeUnmount, onMounted, ref, watch } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { ElMessage } from 'element-plus'
import {
  api,
  authorsApi,
  historyApi,
  waterfallApi,
  type CategoryItem,
  type SourceInfo,
  type WaterfallItem,
} from '@/api'
import { useSearchStore } from '@/stores/search'
import { useStatusStore } from '@/stores/status'
import { fmtCount, fmtDuration, fmtRelativeTime, safeHttpUrl } from '@/utils/format'
import VideoPreviewDialog from '@/components/VideoPreviewDialog.vue'
import FeedPlayerOverlay, { type FeedSlideItem } from '@/components/FeedPlayerOverlay.vue'
import { useLibraryStore } from '@/stores/library'
import AppIcon from '@/components/AppIcon.vue'

type LocalSort = 'default' | 'pv' | 'favorite' | 'newest' | 'duration_desc' | 'duration_asc'

const PREF_SOURCE = 'dy_wf_source'
const PREF_RANGE = 'dy_wf_range'
const PREF_UNDOWNLOADED = 'dy_wf_only_undownloaded'
const PREF_MIN_DUR = 'dy_wf_min_dur'
const PREF_SORT = 'dy_wf_sort'

const DEFAULT_SOURCES: SourceInfo[] = [
  {
    id: 'pektino',
    label: 'Pektino',
    enabled: true,
    ranges: ['daily', 'weekly', 'monthly', 'all', 'treasure', 'trending', 'random'],
    supports_category: true,
    supports_sort: ['default', 'pv', 'favorite', 'newest', 'duration_desc', 'duration_asc'],
    note: '',
  },
]

const route = useRoute()
const router = useRouter()
const searchStore = useSearchStore()
const statusStore = useStatusStore()

function playableVideoUrl(rawUrl?: string | null): string {
  const url = (rawUrl || '').trim()
  if (!url) return ''
  const hasProxy = Boolean(statusStore.configPermalink?.proxy?.trim())
  if (hasProxy && url.startsWith('https://')) {
    return `/api/waterfall/proxy-video?url=${encodeURIComponent(url)}`
  }
  return url
}

const sources = ref<SourceInfo[]>(DEFAULT_SOURCES)
const currentSource = ref<string>(
  (route.query.source as string) || localStorage.getItem(PREF_SOURCE) || 'pektino'
)
const randomSeed = ref<string>('')
const items = ref<WaterfallItem[]>([])
const categories = ref<CategoryItem[]>([{ slug: '', label: '全部分类' }])
const loading = ref(false)
const loadingMore = ref(false)
const loadError = ref('')
const loadMoreError = ref('')

const initialRange =
  (route.query.range as string) || localStorage.getItem(PREF_RANGE) || 'daily'
const currentRange = ref<string>(initialRange)
const selectedCategory = ref<string>('')
const sortMode = ref<LocalSort>((localStorage.getItem(PREF_SORT) as LocalSort) || 'default')
const minDuration = ref<number>(Number(localStorage.getItem(PREF_MIN_DUR)) || 0)
const onlyUndownloaded = ref<boolean>(localStorage.getItem(PREF_UNDOWNLOADED) === '1')
const onlyFollowed = ref(false)
const showHidden = ref(false)
const authorFilter = ref<string>('')

const loadedPage = ref<number>(0)
const hasNext = ref<boolean>(true)
const perPage = ref<number>(30)
const selectedIds = ref<Set<string>>(new Set())
const failedThumbs = ref<Set<string>>(new Set())
const resolvingIds = ref<Set<string>>(new Set())
const showBackTop = ref(false)
const downloadingSingle = ref(false)
const downloadingFeedId = ref<string | null>(null)

const settingsOpen = ref(false)
const settingsPerPage = ref<number>(30)
const mobileFiltersOpen = ref(false)
const library = useLibraryStore()
watch(() => library.revision, resetAndLoad)
const previewOpen = ref(false)
const previewItemId = ref<string | null>(null)
const feedOpen = ref(false)
const feedStartIndex = ref(0)

// Responsive column count for zero-jump JS masonry
const columnCount = ref(computeColumnCount(typeof window !== 'undefined' ? window.innerWidth : 1440))
const columnAssignment = new Map<string, number>()
const columnHeights = ref<number[]>([])
const imageRatios = new Map<string, number>()

const sentinelEl = ref<HTMLDivElement | null>(null)
let observer: IntersectionObserver | null = null
let requestSeq = 0

const enabledSources = computed(() => sources.value.filter((s) => s.enabled))

const activeSourceInfo = computed<SourceInfo>(
  () =>
    sources.value.find((s) => s.id === currentSource.value) ||
    enabledSources.value[0] ||
    DEFAULT_SOURCES[0]
)

const allRankRanges = computed(() => {
  const labels = activeSourceInfo.value.range_labels || {}
  return [
    { code: 'daily', name: labels.daily || '日榜' },
    { code: 'weekly', name: labels.weekly || '周榜' },
    { code: 'monthly', name: labels.monthly || '月榜' },
    { code: 'all', name: labels.all || '总榜' },
  ]
})

const allDiscoverRanges = computed(() => {
  const labels = activeSourceInfo.value.range_labels || {}
  return [
    { code: 'treasure', name: labels.treasure || '宝藏发掘' },
    { code: 'trending', name: labels.trending || (currentSource.value === 'twiclip' ? '热门' : '飙升') },
    { code: 'newest', name: labels.newest || '最新' },
    { code: 'random', name: labels.random || '随机' },
  ]
})

const rankRanges = computed(() =>
  allRankRanges.value.filter((r) => activeSourceInfo.value.ranges.includes(r.code))
)

const discoverRanges = computed(() =>
  allDiscoverRanges.value.filter((r) => activeSourceInfo.value.ranges.includes(r.code))
)

const allSortOptions = [
  { value: 'default', label: '默认排序' },
  { value: 'pv', label: '播放最多' },
  { value: 'favorite', label: '收藏/点赞' },
  { value: 'newest', label: '最新发布' },
  { value: 'duration_desc', label: '时长最长' },
  { value: 'duration_asc', label: '时长最短' },
]

const availableSortOptions = computed(() =>
  allSortOptions.filter((opt) => activeSourceInfo.value.supports_sort.includes(opt.value))
)

const activeFilterCount = computed(() => {
  let n = 0
  if (selectedCategory.value) n += 1
  if (sortMode.value !== 'default') n += 1
  if (minDuration.value > 0) n += 1
  if (onlyUndownloaded.value) n += 1
  if (onlyFollowed.value) n += 1
  if (authorFilter.value) n += 1
  if (showHidden.value) n += 1
  return n
})

const isFixedPageSize = computed(
  () =>
    currentSource.value === 'twiclip' ||
    (currentSource.value === 'pektino' &&
      ['treasure', 'trending', 'random'].includes(currentRange.value))
)

const serverSort = computed(() => {
  if (sortMode.value === 'favorite') return 'favorite'
  if (sortMode.value === 'pv' && activeSourceInfo.value.supports_sort.includes('pv')) return 'pv'
  if (
    currentSource.value === 'twiclip' &&
    (sortMode.value === 'newest' || sortMode.value === 'duration_desc')
  ) {
    return sortMode.value
  }
  return ''
})

function computeColumnCount(width: number): number {
  if (width >= 1600) return 5
  if (width >= 1280) return 4
  if (width > 760) return 3
  return 2
}

const hiddenCount = computed(
  () => items.value.filter((i) => i.ignored || i.author_relation === 'block').length
)

const visibleItems = computed(() => {
  const kw = searchStore.keyword.trim().toLowerCase()
  const af = authorFilter.value.trim().toLowerCase()
  let list = items.value.filter((i) => {
    if (!showHidden.value && (i.ignored || i.author_relation === 'block')) return false
    if (onlyUndownloaded.value && i.downloaded) return false
    if (onlyFollowed.value && i.author_relation !== 'follow') return false
    if (minDuration.value > 0 && i.duration != null && i.duration < minDuration.value) return false
    if (af && (i.tweet_account || '').toLowerCase() !== af) return false
    if (
      kw &&
      !(i.title || '').toLowerCase().includes(kw) &&
      !i.id.toLowerCase().includes(kw) &&
      !(i.tweet_account || '').toLowerCase().includes(kw)
    ) {
      return false
    }
    return true
  })

  if (sortMode.value === 'pv') {
    list = [...list].sort((a, b) => (b.pv ?? 0) - (a.pv ?? 0))
  } else if (sortMode.value === 'favorite') {
    list = [...list].sort((a, b) => (b.favorite_count ?? 0) - (a.favorite_count ?? 0))
  } else if (sortMode.value === 'newest') {
    list = [...list].sort((a, b) => (Date.parse(b.posted_at || '') || 0) - (Date.parse(a.posted_at || '') || 0))
  } else if (sortMode.value === 'duration_desc') {
    list = [...list].sort((a, b) => (b.duration ?? 0) - (a.duration ?? 0))
  } else if (sortMode.value === 'duration_asc') {
    list = [...list].sort((a, b) => (a.duration ?? 999999) - (b.duration ?? 999999))
  }
  return list
})

const feedSlides = computed<FeedSlideItem[]>(() =>
  visibleItems.value.map((i) => ({
    id: i.id,
    title: i.title || i.id,
    videoUrl: playableVideoUrl(i.preview_url || i.url),
    posterUrl: i.thumbnail,
    pv: i.pv,
    favoriteCount: i.favorite_count,
    commentCount: i.comment_count,
    duration: i.duration,
    postedAt: i.posted_at,
    tweetUrl: i.tweet_url,
    tweetAccount: i.tweet_account,
    authorUrl: i.author_url,
    authorRelation: i.author_relation,
    downloaded: i.downloaded,
  }))
)

const rankMap = computed(() => {
  const map = new Map<string, number>()
  items.value.forEach((item, index) => {
    map.set(item.id, index + 1)
  })
  return map
})

const undownloadedVisibleCount = computed(
  () => visibleItems.value.filter((i) => !i.downloaded).length
)

const downloadedTotalCount = computed(
  () => items.value.filter((i) => i.downloaded).length
)

const allSelected = computed(
  () => visibleItems.value.length > 0 && visibleItems.value.every((i) => selectedIds.value.has(i.id))
)

const masonryColumns = computed<WaterfallItem[][]>(() => {
  const count = columnCount.value
  const cols: WaterfallItem[][] = Array.from({ length: count }, () => [])

  if (columnHeights.value.length !== count) {
    columnAssignment.clear()
    columnHeights.value = Array(count).fill(0)
  }

  for (const item of visibleItems.value) {
    let col = columnAssignment.get(item.id)
    if (col === undefined || col < 0 || col >= count) {
      let best = 0
      for (let i = 1; i < count; i++) {
        if (columnHeights.value[i] < columnHeights.value[best]) {
          best = i
        }
      }
      col = best
      columnAssignment.set(item.id, col)
      const estRatio = imageRatios.get(item.id) ?? 1.25
      columnHeights.value[col] += estRatio + 0.36
    }
    cols[col].push(item)
  }
  return cols
})

const previewIndex = computed(() => {
  if (!previewItemId.value) return -1
  return visibleItems.value.findIndex((i) => i.id === previewItemId.value)
})

const previewItem = computed<WaterfallItem | null>(() => {
  if (previewIndex.value < 0) return null
  return visibleItems.value[previewIndex.value] ?? null
})

function resetMasonry() {
  columnAssignment.clear()
  columnHeights.value = Array(columnCount.value).fill(0)
}

function getRank(itemId: string): number {
  return rankMap.value.get(itemId) ?? 0
}

function getRankClass(rank: number): string {
  if (rank === 1) return 'is-rank-1'
  if (rank === 2) return 'is-rank-2'
  if (rank === 3) return 'is-rank-3'
  return ''
}

function onThumbLoad(itemId: string, event: Event) {
  const img = event.target as HTMLImageElement | null
  if (!img || !img.naturalWidth || !img.naturalHeight) return
  const ratio = Math.min(2.2, Math.max(0.5, img.naturalHeight / img.naturalWidth))
  const prev = imageRatios.get(itemId)
  imageRatios.set(itemId, ratio)
  const col = columnAssignment.get(itemId)
  if (col !== undefined && columnHeights.value[col] !== undefined) {
    columnHeights.value[col] += ratio - (prev ?? 1.25)
  }
}

function onThumbError(id: string) {
  failedThumbs.value.add(id)
  failedThumbs.value = new Set(failedThumbs.value)
}

function updateURL() {
  const q: Record<string, string> = {}
  if (currentSource.value && currentSource.value !== 'pektino') q.source = currentSource.value
  if (currentRange.value && currentRange.value !== 'daily') q.range = currentRange.value
  router.replace({ path: '/waterfall', query: q })
}

function clampStateToSource() {
  const info = activeSourceInfo.value
  if (!info.ranges.includes(currentRange.value)) {
    currentRange.value = info.ranges.includes('daily') ? 'daily' : info.ranges[0] || 'daily'
  }
  if (!info.supports_category) {
    selectedCategory.value = ''
  }
  if (!info.supports_sort.includes(sortMode.value)) {
    sortMode.value = 'default'
  }
}

async function resetAndLoad() {
  const seq = ++requestSeq
  loading.value = true
  loadingMore.value = false
  loadError.value = ''
  loadMoreError.value = ''
  selectedIds.value = new Set()
  failedThumbs.value = new Set()
  items.value = []
  imageRatios.clear()
  resetMasonry()
  loadedPage.value = 0
  hasNext.value = true
  clampStateToSource()
  if (currentRange.value === 'random') {
    randomSeed.value = String(Date.now())
  }

  try {
    const data = await waterfallApi.list({
      page: 1,
      source: currentSource.value,
      range: currentRange.value,
      category: selectedCategory.value || undefined,
      sort: serverSort.value,
      seed: currentRange.value === 'random' ? randomSeed.value : undefined,
    })
    if (seq !== requestSeq) return
    if (data.sources?.length) {
      sources.value = data.sources
    }
    if (data.source) {
      currentSource.value = data.source
    }
    items.value = data.items || []
    categories.value = data.categories || []
    if (data.config?.per_page) {
      perPage.value = data.config.per_page
      settingsPerPage.value = data.config.per_page
    }
    loadedPage.value = data.pagination?.page || 1
    hasNext.value = Boolean(data.pagination?.has_next)
    updateURL()
    await nextTick()
    setupObserver()
  } catch (e: any) {
    if (seq !== requestSeq) return
    items.value = []
    hasNext.value = false
    loadError.value = e?.response?.data?.error || e?.message || '加载失败'
  } finally {
    if (seq === requestSeq) {
      loading.value = false
    }
  }
}

async function loadMore(isManualRetry = false) {
  if (loading.value || loadingMore.value || !hasNext.value) return
  if (!isManualRetry && (loadMoreError.value || searchStore.keyword.trim())) return

  const seq = requestSeq
  const nextPage = loadedPage.value + 1
  loadingMore.value = true
  loadMoreError.value = ''

  try {
    const data = await waterfallApi.list({
      page: nextPage,
      source: currentSource.value,
      range: currentRange.value,
      category: selectedCategory.value || undefined,
      sort: serverSort.value,
      seed: currentRange.value === 'random' ? randomSeed.value : undefined,
    })
    if (seq !== requestSeq) return

    const incoming = data.items || []
    const existingIds = new Set(items.value.map((i) => i.id))
    const uniqueNew = incoming.filter((i) => !existingIds.has(i.id))

    if (uniqueNew.length > 0) {
      items.value = [...items.value, ...uniqueNew]
    }
    if (data.config?.per_page) {
      perPage.value = data.config.per_page
      settingsPerPage.value = data.config.per_page
    }
    loadedPage.value = data.pagination?.page || nextPage
    hasNext.value = incoming.length > 0 && uniqueNew.length > 0 && Boolean(data.pagination?.has_next)
  } catch (e: any) {
    if (seq !== requestSeq) return
    loadMoreError.value = e?.response?.data?.error || e?.message || '加载更多失败'
  } finally {
    if (seq === requestSeq) {
      loadingMore.value = false
    }
  }
}

function switchSource(srcId: string) {
  if (srcId === currentSource.value && !loadError.value) return
  currentSource.value = srcId
  localStorage.setItem(PREF_SOURCE, srcId)
  clampStateToSource()
  window.scrollTo({ top: 0, behavior: 'smooth' })
  resetAndLoad()
}

function switchRange(r: string) {
  if (r === currentRange.value && !loadError.value) return
  currentRange.value = r
  localStorage.setItem(PREF_RANGE, r)
  window.scrollTo({ top: 0, behavior: 'smooth' })
  resetAndLoad()
}

function onCategoryChange() {
  window.scrollTo({ top: 0, behavior: 'smooth' })
  resetAndLoad()
}

function onSortChange() {
  localStorage.setItem(PREF_SORT, sortMode.value)
  resetMasonry()
  if (
    sortMode.value === 'favorite' ||
    sortMode.value === 'pv' ||
    (currentSource.value === 'twiclip' &&
      (sortMode.value === 'newest' || sortMode.value === 'duration_desc'))
  ) {
    resetAndLoad()
  }
}

function onMinDurChange() {
  localStorage.setItem(PREF_MIN_DUR, String(minDuration.value))
  resetMasonry()
}

function toggleUndownloadedFilter() {
  onlyUndownloaded.value = !onlyUndownloaded.value
  localStorage.setItem(PREF_UNDOWNLOADED, onlyUndownloaded.value ? '1' : '0')
  resetMasonry()
}

function toggleFollowedFilter() {
  onlyFollowed.value = !onlyFollowed.value
  resetMasonry()
}

function toggleShowHidden() {
  showHidden.value = !showHidden.value
  resetMasonry()
}

function filterByAuthor(handle: string) {
  authorFilter.value = authorFilter.value === handle ? '' : handle
  resetMasonry()
}

function refresh() {
  window.scrollTo({ top: 0, behavior: 'smooth' })
  resetAndLoad()
}

function scrollToTop() {
  window.scrollTo({ top: 0, behavior: 'smooth' })
}

async function resolveSource(item: WaterfallItem) {
  const src = item.source || currentSource.value || 'pektino'
  const clipId = item.source_clip_id || ''
  const urlCd = item.url_cd || ''
  if ((!urlCd && !clipId) || resolvingIds.value.has(item.id)) return
  resolvingIds.value.add(item.id)
  resolvingIds.value = new Set(resolvingIds.value)
  try {
    const r = await waterfallApi.getSource(urlCd, src, clipId)
    if (r.ok && (r.tweet_url || r.author_url)) {
      items.value = items.value.map((x) =>
        x.id === item.id
          ? {
              ...x,
              tweet_url: r.tweet_url || x.tweet_url,
              tweet_account: r.tweet_account || x.tweet_account,
              author_url: r.author_url || x.author_url,
            }
          : x
      )
      ElMessage.success('已补全原帖与作者链接')
    } else {
      ElMessage.info(r.error || '未找到原帖或作者链接')
    }
  } catch {
    // handled
  } finally {
    resolvingIds.value.delete(item.id)
    resolvingIds.value = new Set(resolvingIds.value)
  }
}

async function setAuthorRelation(handle: string | null | undefined, relation: 'follow' | 'block' | 'none') {
  const clean = (handle || '').trim().replace(/^@/, '')
  if (!clean) return
  try {
    await authorsApi.set(clean, relation)
    const lower = clean.toLowerCase()
    const nextRel = relation === 'none' ? null : relation
    items.value = items.value.map((x) =>
      (x.tweet_account || '').toLowerCase() === lower ? { ...x, author_relation: nextRel } : x
    )
    if (relation === 'block') {
      resetMasonry()
      ElMessage.success(`已屏蔽 @${clean}`)
    } else if (relation === 'follow') {
      ElMessage.success(`已关注 @${clean}`)
    } else {
      resetMasonry()
      ElMessage.info(`已取消对 @${clean} 的标记`)
    }
  } catch {
    // handled
  }
}

async function ignoreItem(item: WaterfallItem) {
  const nextIgnored = !item.ignored
  try {
    await historyApi.setIgnored({
      id: item.id,
      ignored: nextIgnored,
      title: item.title,
      tweet_url: item.tweet_url,
      tweet_account: item.tweet_account,
      author_url: item.author_url,
      url_cd: item.url_cd,
      duration: item.duration,
      pv: item.pv,
      favorite: item.favorite_count,
      posted_at: item.posted_at,
    })
    items.value = items.value.map((x) => (x.id === item.id ? { ...x, ignored: nextIgnored } : x))
    if (nextIgnored) {
      selectedIds.value.delete(item.id)
      selectedIds.value = new Set(selectedIds.value)
      if (previewOpen.value && previewItemId.value === item.id) {
        previewOpen.value = false
      }
      resetMasonry()
      ElMessage.success('已忽略（可在历史中恢复）')
    } else {
      resetMasonry()
      ElMessage.success('已恢复显示')
    }
  } catch {
    // handled
  }
}

function toggleSelect(item: WaterfallItem) {
  if (selectedIds.value.has(item.id)) selectedIds.value.delete(item.id)
  else selectedIds.value.add(item.id)
  selectedIds.value = new Set(selectedIds.value)
}

function toggleSelectAll() {
  if (allSelected.value) {
    for (const i of visibleItems.value) selectedIds.value.delete(i.id)
  } else {
    for (const i of visibleItems.value) selectedIds.value.add(i.id)
  }
  selectedIds.value = new Set(selectedIds.value)
}

function selectUndownloaded() {
  const next = new Set(selectedIds.value)
  for (const i of visibleItems.value) {
    if (!i.downloaded) next.add(i.id)
  }
  selectedIds.value = next
}

function clearSelection() {
  selectedIds.value = new Set()
}

function openPreview(item: WaterfallItem) {
  previewItemId.value = item.id
  previewOpen.value = true
}

function openFeedMode() {
  if (visibleItems.value.length === 0) return
  feedStartIndex.value = previewIndex.value >= 0 ? previewIndex.value : 0
  feedOpen.value = true
}

function stepPreview(delta: number) {
  const nextIdx = previewIndex.value + delta
  if (nextIdx >= 0 && nextIdx < visibleItems.value.length) {
    previewItemId.value = visibleItems.value[nextIdx].id
  }
}

async function downloadSingleItem(item: WaterfallItem, force = false) {
  if (item.downloaded && !force) return
  downloadingSingle.value = true
  downloadingFeedId.value = item.id
  try {
    const r = await waterfallApi.download([item], force)
    if (r.ok) {
      if (r.success > 0 || r.skipped > 0) {
        items.value = items.value.map((x) =>
          x.id === item.id ? { ...x, downloaded: true, deleted_before: false } : x
        )
        selectedIds.value.delete(item.id)
        selectedIds.value = new Set(selectedIds.value)
        ElMessage.success(r.skipped > 0 ? '已在历史或磁盘中，已跳过' : '下载成功')
      } else {
        ElMessage.error('下载失败，请检查日志或代理')
      }
    } else {
      ElMessage.error(r.error || '下载失败')
    }
  } catch {
    // handled
  } finally {
    downloadingSingle.value = false
    downloadingFeedId.value = null
  }
}

async function downloadFromFeed(slide: FeedSlideItem) {
  const target = items.value.find((i) => i.id === slide.id)
  if (target) await downloadSingleItem(target, Boolean(target.deleted_before))
}

async function ignoreFromFeed(slide: FeedSlideItem) {
  const target = items.value.find((i) => i.id === slide.id)
  if (target) await ignoreItem(target)
}

async function setAuthorFromFeed(slide: FeedSlideItem, relation: 'follow' | 'block' | 'none') {
  await setAuthorRelation(slide.tweetAccount, relation)
}

async function downloadSelected() {
  const selected = items.value.filter((i) => selectedIds.value.has(i.id))
  if (!selected.length || loading.value) return
  try {
    const r = await waterfallApi.download(selected)
    if (r.ok) {
      ElMessage.success(`成功 ${r.success}，跳过 ${r.skipped}，失败 ${r.failed}`)
      if (r.failed === 0) {
        const doneIds = new Set(selected.map((i) => i.id))
        items.value = items.value.map((x) =>
          doneIds.has(x.id) ? { ...x, downloaded: true } : x
        )
      }
      selectedIds.value = new Set()
    } else {
      ElMessage.error(r.error || '下载失败')
    }
  } catch {
    // handled
  }
}

async function saveSettings() {
  try {
    const r = await api.saveWaterfallSettings(settingsPerPage.value)
    if (r.ok) {
      perPage.value = r.config?.per_page || settingsPerPage.value
      settingsOpen.value = false
      window.scrollTo({ top: 0, behavior: 'smooth' })
      await resetAndLoad()
    }
  } catch {
    // handled
  }
}

function setupObserver() {
  if (observer) {
    observer.disconnect()
    observer = null
  }
  if (!sentinelEl.value || typeof IntersectionObserver === 'undefined') return
  observer = new IntersectionObserver(
    (entries) => {
      if (window.scrollY > 80 && entries.some((entry) => entry.isIntersecting)) {
        loadMore(false)
      }
    },
    { rootMargin: '320px 0px' }
  )
  observer.observe(sentinelEl.value)
}

function handleScroll() {
  showBackTop.value = window.scrollY > 560
}

function handleResize() {
  const next = computeColumnCount(window.innerWidth)
  if (next !== columnCount.value) {
    columnCount.value = next
    resetMasonry()
  }
}

watch(() => searchStore.keyword, () => {
  resetMasonry()
})

watch(sentinelEl, () => {
  setupObserver()
})

async function initSourcesAndLoad() {
  try {
    const res = await waterfallApi.sources()
    if (res.sources?.length) {
      sources.value = res.sources
      const enabled = res.sources.filter((s) => s.enabled)
      const qSource = route.query.source as string
      const saved = localStorage.getItem(PREF_SOURCE) || ''
      const pick = [qSource, saved, res.default_source].find((cand) =>
        enabled.some((s) => s.id === cand)
      )
      currentSource.value = pick || enabled[0]?.id || 'pektino'
    }
  } catch {
    // fallback to default source
  }
  await resetAndLoad()
}

onMounted(() => {
  window.addEventListener('scroll', handleScroll, { passive: true })
  window.addEventListener('resize', handleResize, { passive: true })
  initSourcesAndLoad()
})

onBeforeUnmount(() => {
  requestSeq += 1
  if (observer) {
    observer.disconnect()
    observer = null
  }
  window.removeEventListener('scroll', handleScroll)
  window.removeEventListener('resize', handleResize)
})
</script>

<template>
  <div class="waterfall-page" :class="{ 'has-dock': selectedIds.size > 0 }">
    <!-- Source Switcher Bar -->
    <div v-if="enabledSources.length > 1 || activeSourceInfo.note" class="source-bar">
      <div v-if="enabledSources.length > 1" class="source-pills" role="tablist" aria-label="数据源">
        <button
          v-for="src in enabledSources"
          :key="src.id"
          type="button"
          class="source-pill"
          role="tab"
          :aria-selected="src.id === currentSource"
          @click="switchSource(src.id)"
        >
          {{ src.label }}
        </button>
      </div>
      <span v-if="activeSourceInfo.note" class="source-note">
        {{ activeSourceInfo.note }}
      </span>
    </div>

    <!-- Primary Channel Tabs Bar -->
    <div class="channel-bar">
      <div class="channel-tabs" role="tablist" aria-label="榜单范围">
        <button
          v-for="r in rankRanges"
          :key="r.code"
          type="button"
          class="channel-tab"
          role="tab"
          :aria-selected="r.code === currentRange"
          @click="switchRange(r.code)"
        >
          {{ r.name }}
        </button>

        <span v-if="discoverRanges.length > 0" class="tab-divider" aria-hidden="true" />

        <button
          v-for="r in discoverRanges"
          :key="r.code"
          type="button"
          class="channel-tab"
          role="tab"
          :aria-selected="r.code === currentRange"
          @click="switchRange(r.code)"
        >
          {{ r.name }}
        </button>
      </div>

      <div class="rank-bar-actions">
        <el-button type="primary" :disabled="visibleItems.length === 0" @click="openFeedMode">
          <AppIcon name="play-fill" :size="16" />
          沉浸刷片
        </el-button>
        <el-button title="设置" @click="settingsOpen = true">
          <AppIcon name="settings" :size="16" />设置
        </el-button>
        <el-button @click="refresh">
          <AppIcon name="refresh" :size="16" :class="{ spin: loading }" />
          {{ currentRange === 'random' ? '换一批' : '刷新' }}
        </el-button>
      </div>
    </div>

    <!-- Compact Secondary Filter & Action Bar -->
    <div class="sub-filter-bar" :class="{ 'is-mobile-open': mobileFiltersOpen }">
      <div class="mobile-filter-head">
        <button
          type="button"
          class="filter-chip mobile-filter-toggle"
          :aria-expanded="mobileFiltersOpen"
          :class="{ 'is-active': mobileFiltersOpen || activeFilterCount > 0 }"
          @click="mobileFiltersOpen = !mobileFiltersOpen"
        >
          <AppIcon name="sliders" :size="16" />
          <span>筛选{{ activeFilterCount > 0 ? ` (${activeFilterCount})` : '' }}</span>
          <AppIcon :name="mobileFiltersOpen ? 'chevron-up' : 'chevron-down'" :size="12" />
        </button>
        <span class="mobile-head-meta">
          <template v-if="loading">加载中…</template>
          <span v-else-if="loadError" class="err-inline">{{ loadError }}</span>
          <template v-else>{{ visibleItems.length }} / {{ items.length }}</template>
        </span>
      </div>

      <div class="sub-filters">
        <el-select
          v-if="activeSourceInfo.supports_category && categories.length > 0"
          v-model="selectedCategory"
          size="small"
          style="width: 112px;"
          @change="onCategoryChange"
        >
          <el-option v-for="c in categories" :key="c.slug" :label="c.label" :value="c.slug" />
        </el-select>

        <el-select v-model="sortMode" size="small" style="width: 116px;" @change="onSortChange">
          <el-option v-for="opt in availableSortOptions" :key="opt.value" :label="opt.label" :value="opt.value" />
        </el-select>

        <el-select v-model="minDuration" size="small" style="width: 100px;" @change="onMinDurChange">
          <el-option :value="0" label="全部时长" />
          <el-option :value="10" label="≥ 10 秒" />
          <el-option :value="30" label="≥ 30 秒" />
          <el-option :value="60" label="≥ 60 秒" />
        </el-select>

        <button type="button" class="filter-chip" :class="{ 'is-active': onlyUndownloaded }" @click="toggleUndownloadedFilter">
          未下载
        </button>
        <button type="button" class="filter-chip" :class="{ 'is-active': onlyFollowed }" @click="toggleFollowedFilter">
          仅看关注
        </button>
        <button v-if="hiddenCount > 0" type="button" class="filter-chip" :class="{ 'is-active': showHidden }" @click="toggleShowHidden">
          已隐藏 {{ hiddenCount }}
        </button>
        <button v-if="authorFilter" type="button" class="filter-chip is-active" @click="filterByAuthor(authorFilter)">
          @{{ authorFilter }} ×
        </button>

        <span class="channel-meta">
          <template v-if="loading">加载中…</template>
          <template v-else-if="loadError"><span class="err-inline">{{ loadError }}</span></template>
          <template v-else>{{ visibleItems.length }} / {{ items.length }} · 已入库 {{ downloadedTotalCount }}</template>
        </span>
      </div>

      <div class="sub-actions">
        <el-button
          v-if="undownloadedVisibleCount > 0 && undownloadedVisibleCount < visibleItems.length"
          class="select-undownloaded"
          size="small"
          @click="selectUndownloaded"
        >
          选未下载 ({{ undownloadedVisibleCount }})
        </el-button>
        <el-button size="small" :disabled="visibleItems.length === 0" @click="toggleSelectAll">
          {{ allSelected ? '取消全选' : '全选' }}
        </el-button>
      </div>
    </div>

    <!-- Zero-Jump JS Shortest-Column Masonry -->
    <div v-loading="loading" class="feed-stage">
      <div v-if="visibleItems.length === 0 && !loading" class="dy-empty">
        <div class="dy-empty-icon">
          <AppIcon name="flame" :size="40" />
        </div>
        <div class="dy-empty-title">暂无符合条件的远程视频</div>
        <div class="dy-empty-desc">
          <template v-if="onlyUndownloaded || onlyFollowed || authorFilter || minDuration > 0">
            可尝试放宽筛选条件，或继续下滑加载更多
          </template>
          <template v-else>当前配置下没有可预览的视频</template>
        </div>
        <el-button v-if="onlyUndownloaded || onlyFollowed || authorFilter || minDuration > 0" size="small" @click="onlyUndownloaded = false; onlyFollowed = false; authorFilter = ''; minDuration = 0; resetMasonry()">
          清空筛选
        </el-button>
        <el-button v-else size="small" @click="refresh">重试</el-button>
      </div>

      <div
        v-else
        class="masonry-grid"
        :style="{ gridTemplateColumns: `repeat(${columnCount}, minmax(0, 1fr))` }"
      >
        <div v-for="(col, colIdx) in masonryColumns" :key="colIdx" class="masonry-col">
          <article
            v-for="item in col"
            :key="item.id"
            class="wf-card"
            :class="{ 'is-selected': selectedIds.has(item.id), 'is-dim': item.ignored || item.author_relation === 'block' }"
          >
            <div class="dy-cover wf-cover">
              <button
                type="button"
                class="media-check wf-check"
                :class="{ 'is-checked': selectedIds.has(item.id) }"
                :aria-pressed="selectedIds.has(item.id)"
                :aria-label="selectedIds.has(item.id) ? '取消选择' : '选择视频'"
                @click.stop="toggleSelect(item)"
              >
                <AppIcon v-if="selectedIds.has(item.id)" name="check" :size="12" :stroke-width="2.8" />
              </button>

              <button
                type="button"
                class="wf-ignore-btn"
                :title="item.ignored ? '恢复显示' : '不感兴趣（忽略）'"
                @click.stop="ignoreItem(item)"
              >
                <AppIcon :name="item.ignored ? 'refresh' : 'x'" :size="12" />
              </button>

              <div class="wf-top-right">
                <span v-if="item.author_relation === 'follow'" class="follow-badge">已关注</span>
                <span v-if="item.downloaded" class="dl-badge">已下载</span>
                <span v-else-if="item.deleted_before" class="del-badge">曾删除</span>
                <span class="hot-rank" :class="getRankClass(getRank(item.id))">
                  {{ getRank(item.id) }}
                </span>
              </div>

              <img
                v-if="item.thumbnail && !failedThumbs.has(item.id)"
                :src="item.thumbnail"
                :alt="item.title || item.id"
                loading="lazy"
                @load="onThumbLoad(item.id, $event)"
                @error="onThumbError(item.id)"
              />
              <div v-else class="wf-placeholder">
                <AppIcon name="film" :size="28" />
              </div>

              <div class="wf-metrics">
                <div class="metric-left">
                  <span
                    v-if="item.favorite_count != null"
                    class="metric"
                    :title="item.likes_estimated ? `估算点赞数：${item.favorite_count}` : `${item.favorite_count} 次收藏/点赞`"
                  >
                    <AppIcon name="heart" :size="16" />
                    <span>{{ item.likes_estimated ? '≈' : '' }}{{ fmtCount(item.favorite_count) }}</span>
                  </span>
                  <span v-if="item.pv != null" class="metric metric-pv" :title="`${item.pv} 次播放`">
                    <AppIcon name="play-fill" :size="15" />{{ fmtCount(item.pv) }}
                  </span>
                </div>
                <span v-if="fmtDuration(item.duration)" class="dy-duration">
                  {{ fmtDuration(item.duration) }}
                </span>
              </div>

              <button type="button" class="dy-play-overlay" :aria-label="`播放 ${item.title || item.id}`" @click="openPreview(item)">
                <AppIcon name="play-fill" :size="40" />
              </button>
            </div>

            <div class="wf-info">
              <div class="dy-card-title" :title="item.title || item.id">
                {{ item.title || item.id }}
              </div>
              <div class="wf-author-row">
                <div class="wf-author-left">
                  <a
                    v-if="safeHttpUrl(item.author_url)"
                    :href="safeHttpUrl(item.author_url)!"
                    target="_blank"
                    rel="noopener noreferrer"
                    class="wf-author is-link"
                    :title="`打开 @${item.tweet_account || '作者'} 主页`"
                    @click.stop
                  >@{{ item.tweet_account || '作者' }}</a>
                  <span v-else class="wf-author" :title="item.id">@{{ item.tweet_account || item.id }}</span>
                  <button
                    v-if="item.tweet_account"
                    type="button"
                    class="mini-inline-btn"
                    title="只看该作者"
                    @click.stop="filterByAuthor(item.tweet_account)"
                  >
                    <AppIcon name="sliders" :size="14" />
                  </button>
                  <span v-if="fmtRelativeTime(item.posted_at)" class="wf-date">
                    · {{ fmtRelativeTime(item.posted_at) }}
                  </span>
                </div>

                <div class="wf-source-actions">
                  <span v-if="item.comment_count && item.comment_count > 0" class="wf-comment" title="评论数">
                    <AppIcon name="message" :size="14" />
                    {{ fmtCount(item.comment_count) }}
                  </span>
                  <a
                    v-if="safeHttpUrl(item.tweet_url)"
                    :href="safeHttpUrl(item.tweet_url)!"
                    target="_blank"
                    rel="noopener noreferrer"
                    class="wf-ext"
                    title="打开原帖"
                    @click.stop
                  >
                    <AppIcon name="share" :size="16" />
                  </a>
                  <button
                    v-else-if="item.url_cd || item.source_clip_id"
                    type="button"
                    class="wf-ext is-btn"
                    :disabled="resolvingIds.has(item.id)"
                    title="补全原帖与作者链接"
                    @click.stop="resolveSource(item)"
                  >
                    <AppIcon v-if="resolvingIds.has(item.id)" name="loader" :size="12" class="spin" />
                    <span>{{ resolvingIds.has(item.id) ? '获取中' : '来源' }}</span>
                  </button>
                </div>
              </div>
            </div>
          </article>
        </div>
      </div>
    </div>

    <!-- Infinite Scroll Sentinel & Footer Status -->
    <div v-if="items.length > 0" ref="sentinelEl" class="feed-footer">
      <div v-if="loadingMore" class="feed-status">
        <AppIcon name="loader" :size="15" class="spin" />
        <span>正在加载更多…</span>
      </div>
      <div v-else-if="loadMoreError" class="feed-status is-error">
        <span>{{ loadMoreError }}</span>
        <el-button size="small" @click="loadMore(true)">重试</el-button>
      </div>
      <div v-else-if="hasNext" class="feed-status">
        <el-button size="small" @click="loadMore(true)">
          {{ searchStore.keyword.trim() ? '继续加载更多视频' : '加载更多' }}
        </el-button>
      </div>
      <div v-else class="feed-status is-end">已经到底了，没有更多视频了</div>
    </div>

    <button
      v-if="showBackTop"
      type="button"
      class="back-top-btn"
      title="回到顶部"
      aria-label="回到顶部"
      @click="scrollToTop"
    >
      <AppIcon name="chevron-up" :size="18" />
    </button>

    <Transition name="dock-slide">
      <div v-if="selectedIds.size > 0" class="floating-action-dock" role="toolbar" aria-label="下载选中视频">
        <div class="dock-count">
          <span class="dock-count-badge">{{ selectedIds.size }}</span>
          <span>已选视频</span>
        </div>
        <div class="dock-actions">
          <el-button size="small" @click="clearSelection">取消</el-button>
          <el-button size="small" @click="toggleSelectAll">
            {{ allSelected ? '取消全选' : '全选已加载' }}
          </el-button>
          <el-button size="small" type="primary" :disabled="loading" @click="downloadSelected">
            <AppIcon name="download" :size="14" />立即下载
          </el-button>
        </div>
      </div>
    </Transition>

    <el-dialog v-model="settingsOpen" title="远程视频设置" width="min(400px, 94vw)">
      <el-form label-width="96px">
        <el-form-item label="每次加载数量">
          <el-select v-model="settingsPerPage" style="width: 100%;">
            <el-option :value="10" label="10 条 / 批" />
            <el-option :value="20" label="20 条 / 批" />
            <el-option :value="30" label="30 条 / 批（推荐）" />
            <el-option :value="50" label="50 条 / 批" />
            <el-option :value="100" label="100 条 / 批" />
          </el-select>
          <span v-if="isFixedPageSize" class="ssr-note">当前数据源/发现 tab 按站点固定每页返回（约 20–50 条）</span>
        </el-form-item>
      </el-form>
      <template #footer>
        <div class="dialog-footer">
          <el-button @click="settingsOpen = false">取消</el-button>
          <el-button type="primary" @click="saveSettings">保存</el-button>
        </div>
      </template>
    </el-dialog>

    <VideoPreviewDialog
      v-model="previewOpen"
      :title="previewItem?.title || previewItem?.id || '视频预览'"
      :meta="previewItem ? (previewItem.tweet_account ? `@${previewItem.tweet_account}` : `@${previewItem.id}`) : ''"
      :position-label="previewIndex >= 0 ? `${previewIndex + 1} / ${visibleItems.length}` : ''"
      :video-url="playableVideoUrl(previewItem?.preview_url || previewItem?.url)"
      :poster-url="previewItem?.thumbnail || ''"
      :pv="previewItem?.pv"
      :favorite-count="previewItem?.favorite_count"
      :comment-count="previewItem?.comment_count"
      :duration="previewItem?.duration"
      :posted-at="previewItem?.posted_at"
      :tweet-url="previewItem?.tweet_url"
      :tweet-account="previewItem?.tweet_account"
      :author-url="previewItem?.author_url"
      :author-relation="previewItem?.author_relation"
      :url-cd="previewItem?.url_cd"
      :source-clip-id="previewItem?.source_clip_id"
      :resolving-source="previewItem ? resolvingIds.has(previewItem.id) : false"
      :has-prev="previewIndex > 0"
      :has-next="previewIndex >= 0 && previewIndex < visibleItems.length - 1"
      :show-download="true"
      :show-ignore="true"
      :show-author-actions="true"
      :downloaded="Boolean(previewItem?.downloaded)"
      :downloading="downloadingSingle"
      @prev="stepPreview(-1)"
      @next="stepPreview(1)"
      @download="previewItem && downloadSingleItem(previewItem, Boolean(previewItem.deleted_before))"
      @resolve-source="previewItem && resolveSource(previewItem)"
      @set-author="(rel) => previewItem && setAuthorRelation(previewItem.tweet_account, rel)"
      @ignore="previewItem && ignoreItem(previewItem)"
    />

    <FeedPlayerOverlay
      v-model="feedOpen"
      :items="feedSlides"
      :start-index="feedStartIndex"
      :show-download="true"
      :show-ignore="true"
      :show-author-actions="true"
      :downloading-id="downloadingFeedId"
      @download="downloadFromFeed"
      @ignore="ignoreFromFeed"
      @set-author="setAuthorFromFeed"
      @need-more="loadMore(false)"
    />
  </div>
</template>

<style scoped>
.waterfall-page {
  display: flex;
  flex-direction: column;
  gap: 14px;
}

.source-bar {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 10px 14px;
  flex-wrap: wrap;
}
.source-pills {
  display: inline-flex;
  align-items: center;
  gap: 24px;
  border-bottom: 1px solid var(--dy-line);
  max-width: 100%;
  overflow-x: auto;
  scrollbar-width: none;
}
.source-pills::-webkit-scrollbar {
  display: none;
}
.source-pill {
  position: relative;
  height: 40px;
  padding: 0 2px;
  border: none;
  background: transparent;
  color: var(--dy-text-2);
  font-family: inherit;
  font-size: 17px;
  font-weight: 500;
  cursor: pointer;
  white-space: nowrap;
}
.source-pill:hover {
  color: #fff;
}
.source-pill[aria-selected="true"]::after {
  content: '';
  position: absolute;
  bottom: 0;
  left: 50%;
  transform: translateX(-50%);
  width: 26px;
  height: 3px;
  border-radius: 2px;
  background: var(--dy-red);
}
.source-pill[aria-selected="true"] {
  color: #fff;
  font-weight: 600;
}
.source-note {
  font-size: 12px;
  color: var(--dy-text-3);
}

.channel-bar {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 12px;
  flex-wrap: wrap;
}

.channel-tabs {
  display: flex;
  align-items: center;
  gap: 6px;
  flex-wrap: wrap;
}

.channel-tab {
  height: 34px;
  padding: 0 14px;
  border: none;
  border-radius: 8px;
  background: var(--dy-fill);
  color: var(--dy-text-2);
  font-family: inherit;
  font-size: 15px;
  font-weight: 500;
  cursor: pointer;
  white-space: nowrap;
}
.channel-tab:hover {
  color: #fff;
  background: var(--dy-fill-hover);
}
.channel-tab[aria-selected="true"] {
  background: white;
  color: var(--dy-bg);
  font-weight: 600;
}

.tab-divider {
  width: 1px;
  height: 16px;
  background: var(--dy-line-strong);
  margin: 0 2px;
  flex-shrink: 0;
}

.mobile-filter-head {
  display: none;
}

.rank-bar-actions,
.sub-actions {
  display: flex;
  align-items: center;
  gap: 8px;
  flex-wrap: wrap;
}
.sub-actions :deep(.el-button + .el-button) {
  margin-left: 0;
}

/* Secondary Filter Bar */
.sub-filter-bar {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 10px;
  flex-wrap: wrap;
  padding-bottom: 10px;
  border-bottom: 1px solid var(--dy-line);
}
.sub-filters {
  display: flex;
  align-items: center;
  gap: 8px;
  flex-wrap: wrap;
}
.sub-filters :deep(.el-select__wrapper) { min-height: 30px; }
.filter-chip {
  height: 30px;
  padding: 0 10px;
  border: 1px solid transparent;
  border-radius: 8px;
  background: var(--dy-fill);
  color: var(--dy-text-2);
  font-family: inherit;
  font-size: 12px;
  cursor: pointer;
  white-space: nowrap;
}
.filter-chip:hover {
  background: var(--dy-fill-hover);
  color: #fff;
}
.filter-chip.is-active {
  background: rgba(254, 44, 85, 0.15);
  border-color: var(--dy-red);
  color: #fff;
}
.channel-meta {
  font-size: 12px;
  color: var(--dy-text-3);
}
.err-inline {
  color: var(--dy-red);
}

.feed-stage {
  min-height: 240px;
}

.masonry-grid {
  display: grid;
  gap: 16px;
  align-items: start;
}
.masonry-col {
  display: flex;
  flex-direction: column;
  gap: 20px;
  min-width: 0;
}

.wf-card {
  container-type: inline-size;
}
.wf-card.is-dim {
  opacity: 0.55;
}

.wf-placeholder {
  padding: 72px 0;
  display: flex;
  align-items: center;
  justify-content: center;
  color: rgba(255, 255, 255, 0.2);
}

.wf-check {
  opacity: 0;
}
.wf-card:hover .wf-check,
.wf-check:focus-visible,
.wf-check.is-checked {
  opacity: 1;
}

.wf-ignore-btn {
  position: absolute;
  top: 8px;
  left: 36px;
  z-index: 4;
  width: 22px;
  height: 22px;
  border-radius: 50%;
  border: none;
  background: rgba(0, 0, 0, 0.52);
  color: rgba(255, 255, 255, 0.85);
  display: inline-flex;
  align-items: center;
  justify-content: center;
  cursor: pointer;
  opacity: 0;
}
.wf-card:hover .wf-ignore-btn,
.wf-ignore-btn:focus-visible {
  opacity: 1;
}
.wf-ignore-btn:hover {
  background: var(--dy-red);
  color: #fff;
}

@media (hover: none) {
  .wf-check,
  .wf-ignore-btn {
    opacity: 0.9;
    width: 26px;
    height: 26px;
  }
  .wf-ignore-btn {
    left: 40px;
  }
}

.wf-top-right {
  position: absolute;
  top: 8px;
  right: 8px;
  z-index: 4;
  display: flex;
  pointer-events: none;
  align-items: center;
  gap: 4px;
}
.dl-badge,
.del-badge,
.follow-badge {
  height: 20px;
  padding: 0 5px;
  border-radius: 4px;
  font-size: 10px;
  font-weight: 600;
  display: inline-flex;
  align-items: center;
  color: #fff;
}
.dl-badge {
  background: rgba(0, 196, 140, 0.88);
}
.del-badge {
  background: rgba(255, 171, 0, 0.85);
  color: #161823;
}
.follow-badge {
  background: rgba(254, 44, 85, 0.88);
}

.hot-rank {
  min-width: 20px;
  height: 20px;
  padding: 0 6px;
  border-radius: 4px;
  font-size: 11px;
  font-weight: 700;
  display: inline-flex;
  align-items: center;
  justify-content: center;
  color: #fff;
  background: rgba(0, 0, 0, 0.52);
  font-variant-numeric: tabular-nums;
}
.hot-rank.is-rank-1 {
  background: var(--dy-red);
}
.hot-rank.is-rank-2 {
  background: var(--dy-orange);
}
.hot-rank.is-rank-3 {
  background: var(--dy-amber);
  color: #161823;
}

.wf-metrics {
  position: absolute;
  left: 9px;
  right: 9px;
  bottom: 7px;
  z-index: 3;
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 6px;
  pointer-events: none;
}
.metric-left {
  display: inline-flex;
  align-items: center;
  gap: 8px;
}
.metric {
  display: inline-flex;
  align-items: center;
  gap: 3px;
  font-size: 12px;
  font-weight: 500;
  color: rgba(255, 255, 255, 0.94);
  font-variant-numeric: tabular-nums;
}
.metric-pv {
  color: rgba(255, 255, 255, 0.82);
}
.wf-info { padding-top: 8px; }

.wf-author-row {
  margin-top: 6px;
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 6px;
}
.wf-author-left {
  min-width: 0;
  display: inline-flex;
  align-items: center;
  gap: 4px;
  overflow: hidden;
}
.wf-author {
  font-size: 13px;
  color: var(--dy-text-3);
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
  text-decoration: none;
}
.wf-author.is-link:hover {
  color: #fff;
}
.mini-inline-btn {
  flex-shrink: 0;
  border: none;
  border-radius: 3px;
  padding: 0 4px;
  height: 24px;
  background: transparent;
  color: rgba(255, 255, 255, 0.65);
  cursor: pointer;
}
.mini-inline-btn:hover {
  background: rgba(255, 255, 255, 0.18);
  color: #fff;
}
.wf-date {
  flex-shrink: 0;
  font-size: 11px;
  color: var(--dy-text-3);
  white-space: nowrap;
}

.wf-source-actions {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  flex-shrink: 0;
}
.wf-comment {
  display: inline-flex;
  align-items: center;
  gap: 2px;
  font-size: 11px;
  color: var(--dy-text-3);
}
.wf-ext {
  color: rgba(255, 255, 255, 0.55);
  display: inline-flex;
  align-items: center;
  gap: 3px;
  font-size: 11.5px;
  text-decoration: none;
  flex-shrink: 0;
}
.wf-ext.is-btn {
  border: none;
  background: transparent;
  padding: 0;
  font-family: inherit;
  cursor: pointer;
}
.wf-ext:hover {
  color: #fff;
}

.feed-footer {
  padding: 12px 0 36px;
  display: flex;
  justify-content: center;
}
.waterfall-page.has-dock .feed-footer {
  padding-bottom: 96px;
}
.feed-status {
  display: inline-flex;
  align-items: center;
  gap: 8px;
  font-size: 13px;
  color: var(--dy-text-2);
}
.feed-status.is-error {
  color: var(--dy-red);
}
.feed-status.is-end {
  color: var(--dy-text-3);
  font-size: 12.5px;
}

.back-top-btn {
  position: fixed;
  right: 24px;
  bottom: 24px;
  z-index: 32;
  width: 40px;
  height: 40px;
  border-radius: 50%;
  border: 1px solid var(--dy-line-strong);
  background: var(--dy-surface);
  color: rgba(255, 255, 255, 0.85);
  display: inline-flex;
  align-items: center;
  justify-content: center;
  cursor: pointer;
}
.back-top-btn:hover {
  background: var(--dy-surface-hover);
  color: #fff;
}

.ssr-note {
  display: block;
  margin-top: 6px;
  font-size: 12px;
  color: var(--dy-text-3);
}

.dialog-footer {
  display: flex;
  justify-content: flex-end;
  gap: 8px;
}

@container (max-width: 226px) {
  .wf-top-right {
    top: 6px;
    right: 6px;
    flex-direction: column-reverse;
    align-items: flex-end;
    gap: 2px;
  }
  .wf-cover > img { min-height: 104px; object-fit: cover; }
  .wf-metrics { left: 6px; right: 6px; }
  .metric-left { gap: 4px; }
  .metric { font-size: 11px; gap: 2px; }
  .wf-date { display: none; }
}
@container (max-width: 185px) {
  .metric-pv:not(:only-child), .wf-comment { display: none; }
}
@media (max-width: 640px) {
  .waterfall-page { gap: 10px; }
  .source-pills { gap: 20px; }
  .source-pill { height: 34px; font-size: 16px; }
  .channel-bar { gap: 8px; }
  .channel-tabs {
    flex-wrap: nowrap;
    overflow-x: auto;
    width: 100%;
    padding-bottom: 2px;
    scrollbar-width: none;
  }
  .channel-tabs::-webkit-scrollbar {
    display: none;
  }
  .channel-tab {
    font-size: 14px;
    padding: 0 10px;
    height: 32px;
  }
  .rank-bar-actions {
    width: 100%;
    flex-wrap: nowrap;
    overflow-x: auto;
    scrollbar-width: none;
  }
  .rank-bar-actions::-webkit-scrollbar {
    display: none;
  }
  .rank-bar-actions :deep(.el-button) {
    flex: 1;
  }
  .mobile-filter-head {
    display: flex;
    align-items: center;
    gap: 10px;
  }
  .mobile-filter-toggle {
    display: inline-flex;
    align-items: center;
    gap: 5px;
    height: 28px;
    padding: 0 10px;
  }
  .mobile-head-meta {
    font-size: 12px;
    color: var(--dy-text-3);
  }
  .sub-filters {
    display: none;
    width: 100%;
  }
  .sub-filter-bar.is-mobile-open .sub-filters {
    display: flex;
  }
  .sub-actions { margin-left: auto; }
  .sub-filter-bar { gap: 6px; padding-bottom: 0; border: none; }
  .sub-filters { order: 3; padding-top: 4px; }
  .sub-filters :deep(.el-select) { flex: 1 1 95px; }
  .sub-filter-bar:not(.is-mobile-open) .select-undownloaded { display: none; }
  .mini-inline-btn {
    height: 22px;
    padding: 0 7px;
    font-size: 11px;
  }
  .masonry-grid {
    gap: 8px;
  }
  .masonry-col {
    gap: 14px;
  }
  .waterfall-page.has-dock .feed-footer {
    padding-bottom: calc(var(--dy-bottomnav-h) + env(safe-area-inset-bottom, 0px) + 84px);
  }
  .back-top-btn {
    right: 14px;
    bottom: calc(var(--dy-bottomnav-h) + env(safe-area-inset-bottom, 0px) + 14px);
    width: 36px;
    height: 36px;
  }
}
</style>
