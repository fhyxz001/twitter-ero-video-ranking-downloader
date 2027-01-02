<script setup lang="ts">
import { computed, onBeforeUnmount, onMounted, ref, watch } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { ElMessage, ElMessageBox } from 'element-plus'
import type { AxiosError } from 'axios'
import { ROOT_FOLDER_TOKEN, errorText, posterApi, type PosterFolder, type PosterItem, type PosterSort } from '@/api'
import { useIsPhone } from '@/composables/useMediaQuery'
import { useSelection } from '@/composables/useSelection'
import { useLibraryStore } from '@/stores/library'
import { usePhoneStore } from '@/stores/phone'
import { useQueueStore } from '@/stores/queue'
import { useSearchStore } from '@/stores/search'
import { cleanHandle } from '@/utils/format'
import { posterPhoneRef } from '@/utils/media'
import { prefersReducedMotion } from '@/utils/motion'
import { readPref, writePref } from '@/utils/storage'
import AppIcon from '@/components/AppIcon.vue'
import PosterCard from '@/components/PosterCard.vue'
import ReplaceCoverDialog from '@/components/ReplaceCoverDialog.vue'
import StatePanel from '@/components/common/StatePanel.vue'
import UnderlineTabs from '@/components/common/UnderlineTabs.vue'
import FeedPlayerOverlay from '@/components/player/FeedPlayerOverlay.vue'
import type { FeedItem } from '@/components/player/types'

const ALL = '__all__'
const PAGE_SIZES = [10, 20, 30, 50]
const SORTS: { value: PosterSort; label: string }[] = [
  { value: 'time_desc', label: '最近添加' },
  { value: 'time_asc', label: '最早添加' },
  { value: 'name_asc', label: '名称 A–Z' },
  { value: 'name_desc', label: '名称 Z–A' },
  { value: 'size_desc', label: '从大到小' },
  { value: 'size_asc', label: '从小到大' },
]

const route = useRoute()
const router = useRouter()
const search = useSearchStore()
const queue = useQueueStore()
const phone = usePhoneStore()
const library = useLibraryStore()
const isPhone = useIsPhone()

const text = (value: unknown) => (typeof value === 'string' ? value : '')

// 目录、排序和页码写进地址，刷新后还在原处
const folder = ref(text(route.query.folder))
const sort = ref<PosterSort>(SORTS.find((s) => s.value === route.query.sort)?.value ?? 'time_desc')
const page = ref(Math.max(1, parseInt(text(route.query.page)) || 1))
const pageSize = ref(PAGE_SIZES.find((n) => String(n) === readPref('poster_page_size')) ?? 20)

const items = ref<PosterItem[]>([])
const folders = ref<PosterFolder[]>([])
const total = ref(0)
const ready = ref(false)
const loading = ref(false)
const loadError = ref('')
let seq = 0

const keyword = computed(() => search.keyword.trim())
const title = computed(() => (folder.value === ROOT_FOLDER_TOKEN ? '根目录' : folder.value || '本地视频'))
const folderTabs = computed(() => {
  const root = folders.value.find((f) => !f.folder)
  const subs = folders.value.filter((f) => f.folder)
  return [
    { id: ALL, label: '全部', count: folders.value.reduce((sum, f) => sum + f.count, 0) },
    ...(root && subs.length ? [{ id: ROOT_FOLDER_TOKEN, label: '根目录', count: root.count }] : []),
    ...subs.map((f) => ({ id: f.folder, label: f.folder, count: f.count })),
  ]
})

// stem 不唯一：同目录可以有 a.mp4 和 a.mkv
const keyOf = (i: PosterItem) => `${i.folder}::${i.video}`

function syncUrl() {
  const query: Record<string, string> = {}
  if (folder.value) query.folder = folder.value
  if (sort.value !== 'time_desc') query.sort = sort.value
  if (page.value > 1) query.page = String(page.value)
  router.replace({ path: '/poster', query })
}

const fetchPage = (target: number) =>
  posterApi.list({
    folder: folder.value || undefined,
    q: keyword.value || undefined,
    page: target,
    page_size: pageSize.value,
    sort: sort.value,
  })

async function load(): Promise<void> {
  const current = ++seq
  loading.value = true
  loadError.value = ''
  try {
    let data = await fetchPage(page.value)
    // 删完最后一页，或地址里的页码太大
    const lastPage = Math.max(1, Math.ceil((data.pagination?.total ?? 0) / pageSize.value))
    if (current === seq && !data.items?.length && page.value > lastPage) {
      page.value = lastPage
      data = await fetchPage(lastPage)
    }
    if (current !== seq) return
    items.value = data.items || []
    folders.value = data.folders || []
    total.value = data.pagination?.total ?? items.value.length
    selection.clear()
    ready.value = true
    syncUrl()
  } catch (e) {
    if (current !== seq) return
    loadError.value = errorText(e, '加载失败')
    items.value = []
    total.value = 0
  } finally {
    if (current === seq) loading.value = false
  }
}

function reset() {
  page.value = 1
  load()
}
function setFolder(id: string) {
  const next = id === ALL ? '' : id
  if (next === folder.value) return
  folder.value = next
  reset()
}
function setPageSize(size: number) {
  pageSize.value = size
  writePref('poster_page_size', String(size))
  reset()
}
function setPage(next: number) {
  page.value = next
  load()
  window.scrollTo({ top: 0, behavior: prefersReducedMotion() ? 'auto' : 'smooth' })
}

let searchTimer: number | null = null
watch(keyword, () => {
  if (searchTimer !== null) window.clearTimeout(searchTimer)
  searchTimer = window.setTimeout(reset, 260)
})

// 队列里有视频下载完就刷新第一页；正在多选或播放时不打断
watch(
  () => queue.completed.size,
  (now, before) => {
    if (now > before && page.value === 1 && !selection.active && !playerOpen.value) load()
  }
)

// ---- 选择与删除 ----

const selection = useSelection(() => items.value.map(keyOf))
const deleting = ref(false)

/** 返回真正删掉的文件名。部分失败时服务端给错误状态码，但仍会列出已删除的 */
async function deleteFiles(name: string, videos: string[]): Promise<string[]> {
  try {
    return (await posterApi.delete(name, videos)).deleted || []
  } catch (e) {
    // 提示已由拦截器给出
    return (e as AxiosError<{ deleted?: string[] }>).response?.data?.deleted ?? []
  }
}

async function remove(targets: PosterItem[]) {
  if (!targets.length || deleting.value) return
  const what = targets.length === 1 ? `「${targets[0].meta_title || targets[0].video}」` : `选中的 ${targets.length} 个视频`
  try {
    await ElMessageBox.confirm('视频文件和封面会从 NAS 上彻底删除，无法恢复。', `删除${what}？`, {
      confirmButtonText: '删除',
      cancelButtonText: '取消',
    })
  } catch {
    return
  }
  deleting.value = true
  const groups = new Map<string, PosterItem[]>()
  for (const i of targets) groups.set(i.folder, [...(groups.get(i.folder) || []), i])
  const removed = new Set<string>()
  try {
    for (const [name, group] of groups) {
      const gone = new Set(await deleteFiles(name, group.map((i) => i.video)))
      for (const i of group.filter((one) => gone.has(one.video))) {
        removed.add(keyOf(i))
        const id = i.video_id || i.stem
        queue.forget(id)
        library.notify({ type: 'deleted', id })
      }
    }
    if (removed.size === targets.length) ElMessage.success(removed.size === 1 ? '已删除' : `已删除 ${removed.size} 个视频`)
    else if (removed.size) ElMessage.warning(`删除了 ${removed.size} 个，还有 ${targets.length - removed.size} 个没有删掉`)
  } finally {
    deleting.value = false
    extra.value = extra.value.filter((i) => !removed.has(keyOf(i)))
    items.value = items.value.filter((i) => !removed.has(keyOf(i)))
    if (!playerOpen.value) load()
  }
}

// ---- 封面 ----

const replaceOpen = ref(false)
const replaceItem = ref<PosterItem | null>(null)
const capturing = ref(false)

function openReplace(item: PosterItem) {
  replaceItem.value = item
  replaceOpen.value = true
}

function applyThumb(target: PosterItem, thumb: string) {
  const query = new URLSearchParams({ folder: target.folder, name: thumb, t: String(Date.now()) })
  // 同名视频共用一张封面
  const update = (i: PosterItem) =>
    i.folder === target.folder && i.stem === target.stem ? { ...i, thumb, thumbnail_url: `/api/poster-thumb?${query}` } : i
  items.value = items.value.map(update)
  extra.value = extra.value.map(update)
}

async function capture(id: string, file: File) {
  const target = feedItems.value.find((i) => keyOf(i) === id)
  if (!target || capturing.value) return
  capturing.value = true
  try {
    const r = await posterApi.replaceCover(target.folder, target.stem, file)
    if (r.ok && r.thumb) {
      applyThumb(target, r.thumb)
      ElMessage.success('已设为封面')
    } else ElMessage.error(r.error || '设置封面失败')
  } catch {
    // 提示已由拦截器给出
  } finally {
    capturing.value = false
  }
}

// ---- 播放器：刷到本页末尾时接着取后面几页，不影响网格分页 ----

const playerOpen = ref(false)
const startId = ref<string | null>(null)
const extra = ref<PosterItem[]>([])
const extraPage = ref(0)
let extraLoading = false

const feedItems = computed(() => [...items.value, ...extra.value])
const feedHasMore = computed(() => Math.max(page.value, extraPage.value) * pageSize.value < total.value)
const slides = computed<FeedItem[]>(() =>
  feedItems.value.map((i) => ({
    id: keyOf(i),
    title: i.meta_title || i.video,
    videoUrls: [i.video_url],
    posterUrls: i.thumbnail_url ? [i.thumbnail_url] : [],
    origin: i.folder || '本地视频',
    duration: i.duration,
    postedAt: i.posted_at,
    commentCount: i.comment_count,
    tweetUrl: i.tweet_url,
    tweetAccount: cleanHandle(i.tweet_account),
    authorUrl: i.author_url,
    phone: posterPhoneRef(i),
  }))
)

async function loadExtra() {
  if (extraLoading || !feedHasMore.value) return
  extraLoading = true
  const current = seq
  const next = Math.max(page.value, extraPage.value) + 1
  try {
    const data = await fetchPage(next)
    if (current !== seq || !playerOpen.value) return
    const known = new Set(feedItems.value.map(keyOf))
    extra.value = [...extra.value, ...(data.items || []).filter((i) => !known.has(keyOf(i)))]
    extraPage.value = next
  } catch {
    // 提示已由拦截器给出，继续往下滑会再试
  } finally {
    extraLoading = false
  }
}

function play(id?: string) {
  extra.value = []
  extraPage.value = 0
  startId.value = id ?? (items.value[0] ? keyOf(items.value[0]) : null)
  playerOpen.value = true
}
watch(playerOpen, (open) => {
  // 播放期间删过视频，关闭后补齐本页
  if (!open && items.value.length < Math.min(pageSize.value, total.value - (page.value - 1) * pageSize.value)) load()
})

const grid = ref<HTMLElement | null>(null)
const coverOf = (id: string) => grid.value?.querySelector<HTMLElement>(`[data-media-id="${CSS.escape(id)}"] [data-cover]`) ?? null

function removeFromPlayer(id: string) {
  const target = feedItems.value.find((i) => keyOf(i) === id)
  if (target) remove([target])
}

function send(item: PosterItem) {
  const ref = posterPhoneRef(item)
  if (ref) phone.sendToPhone(ref.id, ref.body)
}
const isSent = (item: PosterItem) => phone.laterIds.has(item.video_id || item.stem)

onMounted(() => {
  load()
  phone.ensureLoaded()
})
onBeforeUnmount(() => {
  seq += 1
  if (searchTimer !== null) window.clearTimeout(searchTimer)
})
</script>

<template>
  <div class="local-page" :class="{ 'has-dock': selection.active, 'hide-checks': selection.touch && !selection.active }">
    <header class="profile">
      <div class="avatar" aria-hidden="true"><AppIcon name="library" :size="30" filled /></div>
      <div class="who">
        <h1>{{ title }}</h1>
        <p>{{ ready ? total : '—' }} 个作品<template v-if="keyword"> · 搜索“{{ keyword }}”</template></p>
      </div>
      <div class="actions">
        <el-button type="primary" :disabled="!items.length" @click="play()"><AppIcon name="play-fill" :size="15" />沉浸刷片</el-button>
        <el-button v-if="selection.touch" :disabled="!items.length" @click="selection.active ? selection.clear() : (selection.mode = true)">{{ selection.active ? '完成' : '选择' }}</el-button>
        <el-button v-else :disabled="!items.length" @click="selection.toggleAll">{{ selection.all ? '取消全选' : '全选本页' }}</el-button>
        <button type="button" class="icon-btn" title="刷新" aria-label="刷新" :disabled="loading" @click="load"><AppIcon name="refresh" :size="19" :class="{ spin: loading }" /></button>
      </div>
    </header>

    <div class="bar">
      <UnderlineTabs :model-value="folder || ALL" :items="folderTabs" label="文件夹" @update:model-value="setFolder" />
      <div class="selects">
        <el-select v-model="sort" size="small" aria-label="排序" @change="reset"><el-option v-for="s in SORTS" :key="s.value" :label="s.label" :value="s.value" /></el-select>
        <el-select :model-value="pageSize" size="small" aria-label="每页数量" class="size" @change="setPageSize"><el-option v-for="n in PAGE_SIZES" :key="n" :value="n" :label="`${n} 个`" /></el-select>
      </div>
    </div>

    <div class="stage" :aria-busy="loading">
      <div v-if="!ready && loading" class="grid" aria-label="正在加载">
        <div v-for="n in 12" :key="n"><div class="dy-skeleton ghost" /><div class="dy-skeleton ghost-line" /></div>
      </div>
      <StatePanel v-else-if="loadError" icon="alert-circle" title="没能读取本地视频" :text="loadError" error><el-button type="primary" @click="load">重试</el-button></StatePanel>
      <StatePanel
        v-else-if="!items.length"
        icon="film"
        :title="keyword ? '没有找到相关视频' : '这里还没有视频'"
        :text="keyword ? '换个关键词试试，文件名、标题、作者都能搜' : '下载完成的视频会出现在这里，放进目录的视频文件也会自动识别'"
      >
        <el-button v-if="keyword" @click="search.clear()">清空搜索</el-button>
        <el-button v-else type="primary" @click="router.push('/waterfall')">去看看远程视频</el-button>
      </StatePanel>
      <div v-else ref="grid" class="grid" :class="{ 'is-loading': loading }">
        <PosterCard
          v-for="(item, index) in items"
          :key="keyOf(item)"
          :style="{ '--i': index }"
          :item="item"
          :media-id="keyOf(item)"
          :selected="selection.has(keyOf(item))"
          :sent="isSent(item)"
          :can-send="Boolean(item.media_key)"
          @open="selection.mode ? selection.toggle(keyOf(item)) : play(keyOf(item))"
          @toggle-select="selection.toggle(keyOf(item))"
          @send="send(item)"
          @replace-cover="openReplace(item)"
          @delete="remove([item])"
        />
      </div>
    </div>

    <div v-if="total > pageSize" class="pager">
      <el-pagination
        :current-page="page"
        :page-size="pageSize"
        :total="total"
        :pager-count="isPhone ? 5 : 7"
        :layout="isPhone ? 'prev, pager, next' : 'prev, pager, next, jumper'"
        @current-change="setPage"
      />
    </div>

    <Transition name="dock">
      <div v-if="selection.active" class="action-dock" role="toolbar" aria-label="批量操作">
        <div class="dock-count"><b>{{ selection.ids.size }}</b><span>已选视频</span></div>
        <div class="dock-actions">
          <el-button size="small" @click="selection.clear">取消</el-button>
          <el-button size="small" @click="selection.toggleAll">{{ selection.all ? '取消全选' : '全选本页' }}</el-button>
          <el-button size="small" type="danger" :loading="deleting" :disabled="!selection.ids.size" @click="remove(items.filter((i) => selection.has(keyOf(i))))"><AppIcon v-if="!deleting" name="trash" :size="14" />删除</el-button>
        </div>
      </div>
    </Transition>

    <FeedPlayerOverlay
      v-model="playerOpen"
      local
      :items="slides"
      :start-id="startId"
      :has-more="feedHasMore"
      :capturing="capturing"
      :cover-of="coverOf"
      @need-more="loadExtra"
      @capture-cover="capture"
      @delete="removeFromPlayer"
    />
    <ReplaceCoverDialog v-model="replaceOpen" :item="replaceItem" @replaced="(thumb) => replaceItem && applyThumb(replaceItem, thumb)" />
  </div>
</template>

<style scoped>
.profile { display: flex; align-items: center; gap: 16px; padding: 4px 0 12px; }
.avatar { display: grid; place-items: center; flex-shrink: 0; width: 68px; height: 68px; border-radius: 50%; background: linear-gradient(var(--dy-surface), var(--dy-surface)) padding-box, linear-gradient(135deg, var(--dy-cyan), var(--dy-red)) border-box; border: 2px solid transparent; }
.who { flex: 1; min-width: 0; }
h1 { margin: 0; overflow: hidden; font-size: 24px; font-weight: 700; line-height: 32px; text-overflow: ellipsis; white-space: nowrap; }
.who p { margin: 2px 0 0; overflow: hidden; font-size: 14px; color: var(--dy-text-2); text-overflow: ellipsis; white-space: nowrap; font-variant-numeric: tabular-nums; }
.actions { display: flex; align-items: center; gap: 8px; flex-shrink: 0; }
.actions .el-button + .el-button { margin-left: 0; }
.actions .icon-btn { width: 36px; height: 36px; color: var(--dy-text-2); }
.bar { display: flex; align-items: center; justify-content: space-between; gap: 24px; margin-bottom: 16px; border-bottom: 1px solid var(--dy-line); }
.selects { display: flex; gap: 8px; flex-shrink: 0; }
.selects .el-select { width: 122px; }
.selects .size { width: 84px; }
.stage { min-height: 50vh; }
.grid { display: grid; grid-template-columns: repeat(auto-fill, minmax(212px, 1fr)); gap: 18px 16px; transition: opacity .2s; }
.grid.is-loading { opacity: .5; }
.ghost { aspect-ratio: 3 / 4; border-radius: var(--dy-radius-lg); }
.ghost-line { width: 70%; height: 13px; margin: 10px 0 20px; border-radius: 6px; }
.pager { display: flex; justify-content: center; padding: 26px 0 8px; }
.has-dock { padding-bottom: 76px; }
@media (max-width: 640px) {
  .profile { flex-wrap: wrap; gap: 12px; padding: 4px 2px 6px; }
  .avatar { width: 56px; height: 56px; }
  h1 { font-size: 20px; line-height: 28px; }
  .who p { font-size: 13px; }
  .actions { width: 100%; }
  .actions .el-button { flex: 1; }
  .actions .icon-btn { width: 40px; height: 40px; }
  .bar { flex-direction: column; align-items: stretch; gap: 0; margin-bottom: 10px; border: 0; }
  .selects { padding-top: 8px; }
  .selects .el-select { flex: 1; width: auto; }
  .grid { grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 12px 8px; }
}
</style>
