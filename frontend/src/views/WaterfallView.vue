<script setup lang="ts">
import { computed, nextTick, onActivated, onBeforeUnmount, onDeactivated, onMounted, ref, watch } from 'vue'
import { onBeforeRouteLeave } from 'vue-router'
import { ElMessage, ElMessageBox } from 'element-plus'
import { api, authorsApi, historyApi, waterfallApi, type WaterfallItem } from '@/api'
import { useMasonry } from '@/composables/useMasonry'
import { useRemoteFeed } from '@/composables/useRemoteFeed'
import { useSelection } from '@/composables/useSelection'
import { useLibraryStore } from '@/stores/library'
import { usePhoneStore } from '@/stores/phone'
import { useQueueStore } from '@/stores/queue'
import { useSearchStore } from '@/stores/search'
import { useSourcesStore } from '@/stores/sources'
import { useStatusStore } from '@/stores/status'
import { cleanHandle } from '@/utils/format'
import { downloadStateOf, remoteCoverUrls, remoteVideoUrls, toVideoObject } from '@/utils/media'
import { flyToQueue, prefersReducedMotion } from '@/utils/motion'
import AppIcon from '@/components/AppIcon.vue'
import StatePanel from '@/components/common/StatePanel.vue'
import FeedPlayerOverlay from '@/components/player/FeedPlayerOverlay.vue'
import type { FeedItem } from '@/components/player/types'
import RemoteCard from '@/components/remote/RemoteCard.vue'
import RemoteToolbar from '@/components/remote/RemoteToolbar.vue'

const PAGE_SIZES = [10, 20, 30, 50, 100]
const PRELOAD_PX = 900
const GHOST_RATIOS = [1.5, 1.1, 1.35, 0.9, 1.25, 1.5, 1, 1.4, 1.2, 1.5]

const statusStore = useStatusStore()
const sources = useSourcesStore()
const search = useSearchStore()
const queue = useQueueStore()
const phone = usePhoneStore()
const library = useLibraryStore()

const stateOf = (item: WaterfallItem) =>
  downloadStateOf(item, queue.byId.get(item.id), queue.completed.has(item.id), queue.submitting.has(item.id))
const feed = useRemoteFeed((item) => stateOf(item).kind === 'done')

// ---- 布局 ----

function columnsFor(width: number) {
  if (width >= 1680) return 6
  if (width >= 1360) return 5
  if (width >= 1040) return 4
  if (width > 700) return 3
  return 2
}
const columnCount = ref(columnsFor(window.innerWidth))
const masonry = useMasonry(() => feed.visible, () => columnCount.value)
const columns = masonry.columns
const ghostColumns = computed(() =>
  Array.from({ length: columnCount.value }, (_, c) => [0, 1, 2].map((r) => GHOST_RATIOS[(c * 3 + r * 4) % GHOST_RATIOS.length]))
)

const stage = ref<HTMLElement | null>(null)
const sentinel = ref<HTMLElement | null>(null)
const showBackTop = ref(false)
let observer: IntersectionObserver | null = null
let scrollTop = 0

/** 底部一直可见时 IntersectionObserver 不会再通知，加载完要主动再看一次 */
function fill() {
  const el = sentinel.value
  if (el?.isConnected && el.getBoundingClientRect().top < window.innerHeight + PRELOAD_PX) feed.loadMore()
}
watch(
  () => [feed.loading, feed.loadingMore],
  async () => {
    if (feed.loading || feed.loadingMore) return
    await nextTick()
    fill()
  }
)
watch(sentinel, (el) => {
  observer?.disconnect()
  if (el) observer?.observe(el)
})
watch(
  () => feed.loading,
  (loading) => loading && masonry.clear()
)

const onScroll = () => {
  showBackTop.value = window.scrollY > 900
}
const onResize = () => {
  columnCount.value = columnsFor(window.innerWidth)
}
const toTop = () => window.scrollTo({ top: 0, behavior: prefersReducedMotion() ? 'auto' : 'smooth' })

// ---- 选择 ----

const selection = useSelection(() => feed.visible.map((i) => i.id))
const batching = ref(false)
const undownloaded = computed(() => feed.visible.filter((i) => ['none', 'failed'].includes(stateOf(i).kind)))
const downloadedCount = computed(() => feed.items.filter((i) => stateOf(i).kind === 'done').length)

// 换榜单后旧的选择不再可见，不能留着被误下载
watch(
  () => feed.loading,
  (loading) => loading && selection.clear()
)

// ---- 下载 ----

const cardOf = (id: string) =>
  stage.value?.querySelector<HTMLElement>(`[data-media-id="${CSS.escape(id)}"] [data-cover]`) ?? null

/** 被下载历史或屏蔽名单拦下的，用户确认后可以强制下载 */
const FORCIBLE = new Set(['downloaded', 'deleted', 'ignored', 'blocked'])

async function confirmForce(message: string) {
  try {
    await ElMessageBox.confirm(message, '仍要下载？', { confirmButtonText: '仍要下载', cancelButtonText: '不下载' })
    return true
  } catch {
    return false
  }
}

async function download(item: WaterfallItem) {
  if (!['none', 'failed'].includes(stateOf(item).kind)) return
  if (!playerOpen.value) flyToQueue(cardOf(item.id))
  const video = toVideoObject(item, feed.sourceId)
  try {
    // 卡片上已经标了「曾删除」，按钮写的是「重新下载」，不必再问
    let [result] = await queue.submit([video], Boolean(item.deleted_before))
    if (result?.code && FORCIBLE.has(result.code) && (await confirmForce(result.error || '这个视频之前处理过。'))) {
      ;[result] = await queue.submit([video], true)
    } else if (result?.code && FORCIBLE.has(result.code)) return
    if (!result) return
    if (!result.ok) ElMessage.error(result.error || '提交失败')
    else if (result.task?.status === 'success') ElMessage.success('NAS 里已经有了')
    else ElMessage.success('已加入下载队列')
  } catch {
    // 提示已由拦截器给出
  }
}

async function downloadSelected() {
  const targets = feed.items.filter((i) => selection.has(i.id) && ['none', 'failed'].includes(stateOf(i).kind))
  if (!targets.length) {
    ElMessage.info('选中的视频都已下载或在队列里')
    return
  }
  batching.value = true
  try {
    const videos = targets.map((i) => toVideoObject(i, feed.sourceId))
    let results = await queue.submit(videos)
    const held = new Set(results.filter((r) => !r.ok && r.code && FORCIBLE.has(r.code)).map((r) => r.video_id))
    if (held.size && (await confirmForce(`有 ${held.size} 个之前下载或删除过，或者作者已被屏蔽，没有加入队列。`))) {
      const forced = await queue.submit(videos.filter((v) => held.has(v.video_id)), true)
      results = [...results.filter((r) => !held.has(r.video_id)), ...forced]
    }
    const failed = results.filter((r) => !r.ok)
    const exists = results.filter((r) => r.ok && r.task?.status === 'success').length
    const added = results.length - failed.length - exists
    const parts = [added && `已加入队列 ${added} 个`, exists && `${exists} 个已在 NAS`, failed.length && `${failed.length} 个未提交`].filter(Boolean)
    const message = parts.join('，') + (failed[0]?.error ? `：${failed[0].error}` : '')
    // 没成功的留在选中状态，方便再试
    selection.clear()
    selection.set(failed.map((r) => r.video_id))
    if (failed.length) ElMessage.warning(message)
    else ElMessage.success(message)
  } catch {
    // 提示已由拦截器给出
  } finally {
    batching.value = false
  }
}

// ---- 卡片与播放器共用的操作 ----

const resolving = ref<Set<string>>(new Set())
const itemOf = (id: string) => feed.items.find((i) => i.id === id)

async function setAuthor(id: string, relation: 'follow' | 'block' | 'none') {
  const handle = cleanHandle(itemOf(id)?.tweet_account)
  if (!handle) return
  try {
    await authorsApi.set(handle, relation)
    feed.patchAuthor(handle, relation === 'none' ? null : relation)
    ElMessage.success({ follow: `已关注 @${handle}`, block: `已屏蔽 @${handle}`, none: `已取消 @${handle} 的标记` }[relation])
  } catch {
    // 提示已由拦截器给出
  }
}

async function ignore(id: string) {
  const item = itemOf(id)
  if (!item) return
  const ignored = !item.ignored
  try {
    await historyApi.setIgnored({
      id,
      ignored,
      title: item.title,
      tweet_url: item.tweet_url ?? '',
      tweet_account: item.tweet_account ?? '',
      author_url: item.author_url ?? '',
      url_cd: item.url_cd ?? '',
      duration: item.duration,
      pv: item.pv,
      favorite: item.favorite_count,
      posted_at: item.posted_at ?? '',
    })
    feed.patch(id, { ignored })
    if (ignored && selection.has(id)) selection.toggle(id)
    ElMessage.success(ignored ? '不再显示，可在历史里恢复' : '已恢复显示')
  } catch {
    // 提示已由拦截器给出
  }
}

async function resolve(id: string) {
  const item = itemOf(id)
  if (!item || resolving.value.has(id)) return
  resolving.value = new Set(resolving.value).add(id)
  try {
    const r = await waterfallApi.getSource(item.url_cd || '', item.source || feed.sourceId, item.source_clip_id || '')
    if (r.tweet_url || r.author_url) {
      feed.patch(id, {
        tweet_url: r.tweet_url || item.tweet_url,
        tweet_account: r.tweet_account || item.tweet_account,
        author_url: r.author_url || item.author_url,
      })
    } else ElMessage.info(r.error || '没有找到原帖')
  } catch {
    // 提示已由拦截器给出
  } finally {
    const next = new Set(resolving.value)
    next.delete(id)
    resolving.value = next
  }
}

const send = (item: WaterfallItem) => phone.sendToPhone(item.id, { item: toVideoObject(item, feed.sourceId) })

// 关注面板里的改动就地生效，不重新加载，保住滚动位置
watch(
  () => library.change,
  (change) => {
    if (!change) return
    if (change.type === 'author') feed.patchAuthor(change.handle, change.relation)
    else if (change.type === 'deleted') feed.patch(change.id, { downloaded: false, deleted_before: true, media_key: null })
    else feed.patch(change.id, { ignored: false, deleted_before: false })
  },
  // 批量删除会在同一轮里连续通知多次，异步监听只能看到最后一次
  { flush: 'sync' }
)

// ---- 播放器 ----

const playerOpen = ref(false)
const startId = ref<string | null>(null)
const slides = computed<FeedItem[]>(() =>
  feed.visible.map((i) => ({
    id: i.id,
    title: i.title || i.id,
    videoUrls: remoteVideoUrls(i, statusStore.hasProxy, queue.byId.get(i.id)?.stream_url),
    posterUrls: remoteCoverUrls(i.thumbnail, statusStore.hasProxy),
    origin: sources.label(i.source || feed.sourceId),
    pv: i.pv,
    favoriteCount: i.favorite_count,
    likesEstimated: i.likes_estimated,
    commentCount: i.comment_count,
    duration: i.duration,
    postedAt: i.posted_at,
    tweetUrl: i.tweet_url,
    tweetAccount: cleanHandle(i.tweet_account),
    authorUrl: i.author_url,
    authorRelation: i.author_relation,
    canResolve: Boolean(i.url_cd || i.source_clip_id),
    resolving: resolving.value.has(i.id),
    phone: { id: i.id, body: { item: toVideoObject(i, feed.sourceId) } },
    download: stateOf(i),
  }))
)

function play(id?: string) {
  startId.value = id ?? feed.visible[0]?.id ?? null
  playerOpen.value = true
}

// ---- 加载设置 ----

const settingsOpen = ref(false)
const pageSize = ref(30)
const savingSettings = ref(false)

function openSettings() {
  pageSize.value = feed.perPage
  settingsOpen.value = true
}
async function saveSettings() {
  savingSettings.value = true
  try {
    await api.saveWaterfallSettings(pageSize.value)
    settingsOpen.value = false
    feed.reload()
  } catch {
    // 提示已由拦截器给出
  } finally {
    savingSettings.value = false
  }
}

// ---- 生命周期：页面会被保留，离开时只停掉监听 ----

const filtered = computed(() => feed.items.length > 0)

let started = false
onMounted(() => {
  observer = new IntersectionObserver(fill, { rootMargin: `${PRELOAD_PX}px 0px` })
})
onActivated(async () => {
  window.addEventListener('scroll', onScroll, { passive: true })
  window.addEventListener('resize', onResize, { passive: true })
  onResize()
  phone.ensureLoaded()
  if (!started) {
    started = true
    await feed.init()
    return
  }
  await nextTick()
  if (sentinel.value) observer?.observe(sentinel.value)
  window.scrollTo({ top: scrollTop })
  feed.resume()
})
onDeactivated(() => {
  window.removeEventListener('scroll', onScroll)
  window.removeEventListener('resize', onResize)
  observer?.disconnect()
})
onBeforeRouteLeave(() => {
  scrollTop = window.scrollY
})
onBeforeUnmount(() => {
  feed.dispose()
  observer?.disconnect()
})
</script>

<template>
  <div class="remote-page" :class="{ 'has-dock': selection.active, 'hide-checks': selection.touch && !selection.active }">
    <h1 class="sr-only">远程视频</h1>
    <RemoteToolbar
      :feed="feed"
      :selection="selection"
      :undownloaded-count="undownloaded.length"
      :downloaded-count="downloadedCount"
      @play="play()"
      @settings="openSettings"
      @select-undownloaded="selection.set(undownloaded.map((i) => i.id))"
    />

    <div ref="stage" class="stage" :aria-busy="feed.loading">
      <div v-if="feed.loading" class="masonry" aria-label="正在加载">
        <div v-for="(col, c) in ghostColumns" :key="c" class="column">
          <div v-for="(ratio, r) in col" :key="r">
            <div class="dy-skeleton ghost" :style="{ aspectRatio: 1 / ratio }" />
            <div class="dy-skeleton ghost-line" /><div class="dy-skeleton ghost-line is-short" />
          </div>
        </div>
      </div>

      <StatePanel v-else-if="feed.error" icon="alert-circle" title="没能加载出来" :text="feed.error" error>
        <el-button type="primary" @click="feed.sourceId ? feed.reload(true) : feed.init()">重试</el-button>
      </StatePanel>

      <StatePanel
        v-else-if="!feed.visible.length"
        icon="flame"
        :title="filtered ? '没有符合条件的视频' : '这个榜单暂时没有视频'"
        :text="filtered ? (search.keyword.trim() ? '搜索只在已加载的视频里进行' : '放宽筛选条件，或者再往后找找') : '换个榜单看看，或稍后再来'"
      >
        <template v-if="filtered">
          <el-button v-if="search.keyword.trim()" @click="search.clear()">清空搜索</el-button>
          <el-button v-else @click="feed.clearFilters">清空筛选</el-button>
          <el-button v-if="feed.hasNext" type="primary" :loading="feed.loadingMore" @click="feed.loadMore(true)">继续找</el-button>
        </template>
        <el-button v-else @click="feed.reload(true)">刷新</el-button>
      </StatePanel>

      <div v-else class="masonry">
        <div v-for="(col, c) in columns" :key="c" class="column">
          <RemoteCard
            v-for="(item, r) in col"
            :key="item.id"
            :style="{ '--i': r * columnCount + c }"
            :item="item"
            :rank="feed.activeSort === 'default' ? feed.ranks.get(item.id) : undefined"
            :ratio="masonry.ratioOf(item.id)"
            :selected="selection.has(item.id)"
            :download="stateOf(item)"
            :sent="phone.laterIds.has(item.id)"
            :via-proxy="statusStore.hasProxy"
            :resolving="resolving.has(item.id)"
            @open="selection.mode ? selection.toggle(item.id) : play(item.id)"
            @toggle-select="selection.toggle(item.id)"
            @ignore="ignore(item.id)"
            @download="download(item)"
            @send="send(item)"
            @author="feed.filters.author = cleanHandle(item.tweet_account)"
            @resolve="resolve(item.id)"
            @ratio="masonry.setRatio(item.id, $event)"
          />
        </div>
      </div>
    </div>

    <div v-if="!feed.loading && feed.visible.length" ref="sentinel" class="end">
      <span v-if="feed.loadingMore" class="end-loading" role="status"><i /><i /><span class="sr-only">正在加载更多</span></span>
      <template v-else-if="feed.moreError"><span class="end-error" role="alert">{{ feed.moreError }}</span><el-button size="small" @click="feed.loadMore(true)">重试</el-button></template>
      <el-button v-else-if="feed.hasNext" size="small" @click="feed.loadMore(true)">加载更多</el-button>
      <span v-else>没有更多了</span>
    </div>

    <div class="floats">
      <Transition name="fade">
        <button v-if="showBackTop" type="button" class="float" aria-label="回到顶部" title="回到顶部" @click="toTop"><AppIcon name="chevron-up" :size="22" /></button>
      </Transition>
      <button v-if="feed.visible.length" type="button" class="float is-play" aria-label="沉浸刷片" @click="play()"><AppIcon name="play-fill" :size="24" /></button>
    </div>

    <Transition name="dock">
      <div v-if="selection.active" class="action-dock" role="toolbar" aria-label="批量下载">
        <div class="dock-count"><b>{{ selection.ids.size }}</b><span>已选视频</span></div>
        <div class="dock-actions">
          <el-button size="small" @click="selection.clear">取消</el-button>
          <el-button size="small" @click="selection.toggleAll">{{ selection.all ? '取消全选' : '全选' }}</el-button>
          <el-button size="small" type="primary" :loading="batching" :disabled="!selection.ids.size" @click="downloadSelected"><AppIcon v-if="!batching" name="download" :size="15" />下载</el-button>
        </div>
      </div>
    </Transition>

    <el-dialog v-model="settingsOpen" title="加载设置" width="min(400px, 94vw)" align-center>
      <label class="setting">每次加载<el-select v-model="pageSize"><el-option v-for="n in PAGE_SIZES" :key="n" :value="n" :label="`${n} 条`" /></el-select></label>
      <p class="setting-note">部分榜单每页的数量由来源站点决定，不受这里影响</p>
      <template #footer>
        <div class="dialog-footer">
          <el-button @click="settingsOpen = false">取消</el-button>
          <el-button type="primary" :loading="savingSettings" @click="saveSettings">保存</el-button>
        </div>
      </template>
    </el-dialog>

    <FeedPlayerOverlay
      v-model="playerOpen"
      :items="slides"
      :start-id="startId"
      :has-more="feed.hasNext"
      :cover-of="cardOf"
      @download="(id) => { const item = itemOf(id); item && download(item) }"
      @set-author="setAuthor"
      @ignore="ignore"
      @resolve="resolve"
      @need-more="feed.loadMore(true)"
    />
  </div>
</template>

<style scoped>
.stage { min-height: 50vh; }
.masonry { display: flex; align-items: flex-start; gap: 16px; }
.column { flex: 1; display: grid; gap: 18px; min-width: 0; }
.ghost { border-radius: var(--dy-radius-lg); }
.ghost-line { height: 13px; margin-top: 10px; border-radius: 6px; }
.ghost-line.is-short { width: 56%; margin-top: 8px; }

.end { display: flex; align-items: center; justify-content: center; gap: 12px; min-height: 84px; font-size: 13px; color: var(--dy-text-3); }
.end-error { color: var(--dy-red-ink); overflow-wrap: anywhere; }
.has-dock .end { padding-bottom: 72px; }
/* 抖音的红青双点 */
.end-loading { position: relative; width: 34px; height: 14px; }
.end-loading i { position: absolute; top: 0; left: 10px; width: 14px; height: 14px; border-radius: 50%; background: var(--dy-cyan); mix-blend-mode: screen; animation: dots .6s ease-in-out infinite alternate; }
.end-loading i + i { background: var(--dy-red); animation-direction: alternate-reverse; }
@keyframes dots { from { transform: translateX(-10px); } to { transform: translateX(10px); } }

.floats { position: fixed; right: 24px; bottom: calc(24px + var(--dy-safe-bottom)); z-index: 32; display: grid; gap: 12px; }
.float { display: grid; place-items: center; width: 46px; height: 46px; padding: 0; border: 0; border-radius: 50%; background: var(--dy-surface-high); color: #fff; box-shadow: 0 8px 24px rgba(0, 0, 0, .5); cursor: pointer; transition: transform .24s var(--dy-ease), background-color .2s, opacity .2s; }
.float:hover { background: #303036; transform: translateY(-2px); }
.float:active { transform: scale(.9); }
.float.is-play { display: none; }
.setting { display: flex; align-items: center; justify-content: space-between; gap: 20px; font-size: 14px; }
.setting .el-select { width: 150px; }
.setting-note { margin: 12px 0 0; font-size: 12px; color: var(--dy-text-3); }

@media (max-width: 640px) {
  .masonry { gap: 8px; }
  .column { gap: 12px; }
  .floats { right: 14px; bottom: calc(var(--dy-bottomnav-h) + var(--dy-safe-bottom) + 16px); transition: bottom .3s var(--dy-ease); }
  .has-dock .floats { bottom: calc(var(--dy-bottomnav-h) + var(--dy-safe-bottom) + 78px); }
  .float.is-play { display: grid; width: 54px; height: 54px; background: var(--dy-red); }
}
</style>
