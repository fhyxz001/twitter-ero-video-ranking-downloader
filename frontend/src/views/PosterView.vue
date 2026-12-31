<script setup lang="ts">
import { computed, onBeforeUnmount, onMounted, ref, watch } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { ElMessage, ElMessageBox } from 'element-plus'
import {
  ROOT_FOLDER_TOKEN,
  posterApi,
  type PosterFolder,
  type PosterItem,
  type PosterSort,
} from '@/api'
import { useSearchStore } from '@/stores/search'
import PosterCard from '@/components/PosterCard.vue'
import VideoPreviewDialog from '@/components/VideoPreviewDialog.vue'
import ReplaceCoverDialog from '@/components/ReplaceCoverDialog.vue'
import FeedPlayerOverlay, { type FeedSlideItem } from '@/components/FeedPlayerOverlay.vue'
import AppIcon from '@/components/AppIcon.vue'

const route = useRoute()
const router = useRouter()
const searchStore = useSearchStore()

const items = ref<PosterItem[]>([])
const folders = ref<PosterFolder[]>([])
const folderFilter = ref<string>((route.query.folder as string) || '')
const sortSelect = ref<PosterSort>('time_desc')
const pageSize = ref<number>(Number(localStorage.getItem('poster_page_size')) || 20)
const currentPage = ref(1)
const total = ref(0)
const selectedKeys = ref<Set<string>>(new Set())
const loading = ref(false)
const loadError = ref('')

const previewOpen = ref(false)
const previewKey = ref<string | null>(null)
const replaceOpen = ref(false)
const replaceItem = ref<PosterItem | null>(null)
const capturingCover = ref(false)
const feedOpen = ref(false)
const feedStartIndex = ref(0)

let searchTimer: number | null = null
let requestSeq = 0

const totalPages = computed(() => Math.max(1, Math.ceil(total.value / pageSize.value)))
const totalFolderCount = computed(() => folders.value.reduce((acc, f) => acc + f.count, 0))
const rootFolderEntry = computed(() => folders.value.find((f) => f.folder === '') || null)
const subFolders = computed(() => folders.value.filter((f) => Boolean(f.folder)))

const displayTitle = computed(() => {
  if (!folderFilter.value) return '本地视频'
  if (folderFilter.value === ROOT_FOLDER_TOKEN) return '根目录'
  return folderFilter.value
})

function itemKey(i: PosterItem): string {
  return i.folder + '::' + i.stem
}

const previewIndex = computed(() => {
  if (!previewKey.value) return -1
  return items.value.findIndex((i) => itemKey(i) === previewKey.value)
})

const previewItem = computed<PosterItem | null>(() => {
  if (previewIndex.value < 0) return null
  return items.value[previewIndex.value] ?? null
})

const feedSlides = computed<FeedSlideItem[]>(() =>
  items.value.map((i) => ({
    id: itemKey(i),
    title: i.meta_title || i.video,
    videoUrl: i.video_url,
    posterUrl: i.thumbnail_url || undefined,
    duration: i.duration,
    postedAt: i.posted_at,
    commentCount: i.comment_count,
    tweetUrl: i.tweet_url,
    tweetAccount: i.tweet_account,
    authorUrl: i.author_url,
  }))
)

const allSelected = computed(
  () => items.value.length > 0 && items.value.every((i) => selectedKeys.value.has(itemKey(i)))
)

function syncURL() {
  const q: Record<string, string> = {}
  if (folderFilter.value) q.folder = folderFilter.value
  router.replace({ path: '/poster', query: q })
}

async function loadItems() {
  const seq = ++requestSeq
  loading.value = true
  loadError.value = ''
  try {
    const data = await posterApi.list({
      folder: folderFilter.value || undefined,
      q: searchStore.keyword.trim() || undefined,
      page: currentPage.value,
      page_size: pageSize.value,
      sort: sortSelect.value,
    })
    if (seq !== requestSeq) return
    if ((!data.items || data.items.length === 0) && currentPage.value > 1) {
      loading.value = false
      currentPage.value -= 1
      return loadItems()
    }
    items.value = data.items || []
    folders.value = data.folders || []
    total.value = data.pagination?.total ?? items.value.length
    selectedKeys.value = new Set()
  } catch (e: any) {
    if (seq !== requestSeq) return
    loadError.value = e?.message || '加载失败'
    items.value = []
    total.value = 0
  } finally {
    if (seq === requestSeq) {
      loading.value = false
    }
  }
}

function selectFolder(folder: string) {
  if (folderFilter.value === folder && !loading.value) return
  folderFilter.value = folder
  onFolderChange()
}

function onFolderChange() {
  syncURL()
  currentPage.value = 1
  loadItems()
}

function onSortChange() {
  currentPage.value = 1
  loadItems()
}

function onPageSizeChange() {
  localStorage.setItem('poster_page_size', String(pageSize.value))
  currentPage.value = 1
  loadItems()
}

function onPageChange(p: number) {
  currentPage.value = p
  loadItems()
  window.scrollTo({ top: 0, behavior: 'smooth' })
}

function toggleSelect(item: PosterItem) {
  const k = itemKey(item)
  if (selectedKeys.value.has(k)) selectedKeys.value.delete(k)
  else selectedKeys.value.add(k)
  selectedKeys.value = new Set(selectedKeys.value)
}

function toggleSelectAll() {
  if (allSelected.value) {
    for (const i of items.value) selectedKeys.value.delete(itemKey(i))
  } else {
    for (const i of items.value) selectedKeys.value.add(itemKey(i))
  }
  selectedKeys.value = new Set(selectedKeys.value)
}

function clearSelection() {
  selectedKeys.value = new Set()
}

function openPreview(item: PosterItem) {
  previewKey.value = itemKey(item)
  previewOpen.value = true
}

function openFeedMode() {
  if (items.value.length === 0) return
  feedStartIndex.value = previewIndex.value >= 0 ? previewIndex.value : 0
  feedOpen.value = true
}

async function captureCoverForItem(target: PosterItem, file: File) {
  if (capturingCover.value) return
  capturingCover.value = true
  try {
    const r = await posterApi.replaceCover(target.folder, target.stem, file)
    if (r.ok && r.thumb) {
      const updated: PosterItem = {
        ...target,
        thumb: r.thumb,
        thumbnail_url: `/api/poster-thumb?folder=${encodeURIComponent(target.folder)}&name=${encodeURIComponent(r.thumb)}&t=${Date.now()}`,
      }
      items.value = items.value.map((c) => (itemKey(c) === itemKey(target) ? updated : c))
      ElMessage.success('已截取当前帧设为封面')
    } else {
      ElMessage.error(r.error || '设置封面失败')
    }
  } catch {
    // handled
  } finally {
    capturingCover.value = false
  }
}

async function captureFromFeed(slide: FeedSlideItem, file: File) {
  const target = items.value.find((i) => itemKey(i) === slide.id)
  if (target) await captureCoverForItem(target, file)
}

function stepPreview(delta: number) {
  const nextIdx = previewIndex.value + delta
  if (nextIdx >= 0 && nextIdx < items.value.length) {
    previewKey.value = itemKey(items.value[nextIdx])
  }
}

function openReplace(item: PosterItem) {
  replaceItem.value = item
  replaceOpen.value = true
}

async function deleteItem(item: PosterItem) {
  try {
    await ElMessageBox.confirm(`确认删除 ${item.video} 吗？`, '提示', { type: 'warning' })
  } catch {
    return
  }
  try {
    const r = await posterApi.delete(item.folder, [item.stem])
    if (r.ok) {
      selectedKeys.value.delete(itemKey(item))
      selectedKeys.value = new Set(selectedKeys.value)
      ElMessage.success('已删除')
      await loadItems()
    }
  } catch {
    // handled
  }
}

async function batchDelete() {
  if (selectedKeys.value.size === 0) return
  try {
    await ElMessageBox.confirm(`确认删除选中的 ${selectedKeys.value.size} 个视频吗？`, '提示', { type: 'warning' })
  } catch {
    return
  }
  const groups = new Map<string, string[]>()
  for (const i of items.value) {
    if (selectedKeys.value.has(itemKey(i))) {
      const arr = groups.get(i.folder) || []
      arr.push(i.stem)
      groups.set(i.folder, arr)
    }
  }
  try {
    for (const [folder, stems] of groups) {
      const r = await posterApi.delete(folder, stems)
      if (!r.ok) {
        ElMessage.error('删除失败')
        return
      }
    }
    selectedKeys.value.clear()
    selectedKeys.value = new Set(selectedKeys.value)
    ElMessage.success('批量删除完成')
    await loadItems()
  } catch {
    // handled
  }
}

function onCoverReplaced(newThumb: string) {
  if (replaceItem.value) {
    const item = replaceItem.value
    const updated: PosterItem = {
      ...item,
      thumb: newThumb,
      thumbnail_url: `/api/poster-thumb?folder=${encodeURIComponent(item.folder)}&name=${encodeURIComponent(newThumb)}&t=${Date.now()}`,
    }
    items.value = items.value.map((c) => (itemKey(c) === itemKey(item) ? updated : c))
  }
}

// Debounced server-side keyword search across all folders & pages
watch(
  () => searchStore.keyword,
  () => {
    if (searchTimer !== null) {
      window.clearTimeout(searchTimer)
    }
    searchTimer = window.setTimeout(() => {
      currentPage.value = 1
      loadItems()
    }, 260)
  }
)

onMounted(async () => {
  await loadItems()
})

onBeforeUnmount(() => {
  requestSeq += 1
  if (searchTimer !== null) {
    window.clearTimeout(searchTimer)
  }
})
</script>

<template>
  <div class="poster-page" :class="{ 'has-dock': selectedKeys.size > 0 }">
    <!-- Douyin User Profile-Style Header -->
    <header class="profile-head">
      <div class="profile-left">
        <div class="profile-avatar" aria-hidden="true">
          <AppIcon name="library" :size="32" filled />
        </div>
        <div class="profile-info">
          <h1 class="profile-name">{{ displayTitle }}</h1>
          <div class="profile-stats">
            <span>作品 <strong>{{ total }}</strong></span>
            <span class="stat-sep">·</span>
            <span>目录 <strong>{{ subFolders.length }}</strong></span>
            <span v-if="loadError" class="err-inline">{{ loadError }}</span>
            <span v-else-if="searchStore.keyword.trim()" class="stat-filter">
              · 搜索 “{{ searchStore.keyword.trim() }}”
            </span>
          </div>
        </div>
      </div>

      <div class="hero-actions">
        <el-button type="primary" :disabled="items.length === 0" @click="openFeedMode">
          <AppIcon name="play-fill" :size="16" />
          沉浸刷片
        </el-button>
        <el-button @click="loadItems">
          <AppIcon name="refresh" :size="16" :class="{ spin: loading }" />
          刷新
        </el-button>
        <el-button :disabled="items.length === 0" @click="toggleSelectAll">
          {{ allSelected ? '取消全选' : '全选本页' }}
        </el-button>
      </div>
    </header>

    <!-- Douyin Underline Tabs + Compact Controls -->
    <div class="underline-bar">
      <div class="folder-tabs" role="tablist" aria-label="文件夹分类">
        <button
          type="button"
          class="u-tab"
          role="tab"
          :aria-selected="folderFilter === ''"
          @click="selectFolder('')"
        >
          <span>全部</span>
          <span class="u-count">{{ totalFolderCount }}</span>
        </button>
        <button
          v-if="rootFolderEntry && subFolders.length > 0"
          type="button"
          class="u-tab"
          role="tab"
          :aria-selected="folderFilter === ROOT_FOLDER_TOKEN"
          @click="selectFolder(ROOT_FOLDER_TOKEN)"
        >
          <span>根目录</span>
          <span class="u-count">{{ rootFolderEntry.count }}</span>
        </button>
        <button
          v-for="f in subFolders"
          :key="f.folder"
          type="button"
          class="u-tab"
          role="tab"
          :aria-selected="folderFilter === f.folder"
          @click="selectFolder(f.folder)"
        >
          <span>{{ f.folder }}</span>
          <span class="u-count">{{ f.count }}</span>
        </button>
      </div>

      <div class="bar-controls">
        <el-select v-model="sortSelect" size="small" style="width: 124px;" @change="onSortChange">
          <el-option label="最新修改" value="time_desc" />
          <el-option label="最早修改" value="time_asc" />
          <el-option label="名称降序" value="name_desc" />
          <el-option label="名称升序" value="name_asc" />
          <el-option label="大小从大到小" value="size_desc" />
          <el-option label="大小从小到大" value="size_asc" />
        </el-select>
        <el-select v-model="pageSize" size="small" style="width: 82px;" @change="onPageSizeChange">
          <el-option :value="10" label="10/页" />
          <el-option :value="15" label="15/页" />
          <el-option :value="20" label="20/页" />
          <el-option :value="25" label="25/页" />
          <el-option :value="30" label="30/页" />
          <el-option :value="50" label="50/页" />
        </el-select>
      </div>
    </div>

    <!-- Poster Grid -->
    <div v-loading="loading" class="grid-stage">
      <div v-if="items.length === 0 && !loading" class="dy-empty">
        <div class="dy-empty-icon">
          <AppIcon name="film" :size="40" />
        </div>
        <div class="dy-empty-title">暂无本地视频</div>
        <div class="dy-empty-desc">
          {{ searchStore.keyword.trim() ? '跨目录搜索未找到匹配的作品' : '当前筛选条件下未找到视频或 .strm 条目' }}
        </div>
      </div>
      <div v-else class="poster-grid">
        <PosterCard
          v-for="item in items"
          :key="itemKey(item)"
          :item="item"
          :selected="selectedKeys.has(itemKey(item))"
          @toggle-select="toggleSelect(item)"
          @preview="openPreview(item)"
          @replace-cover="openReplace(item)"
          @delete="deleteItem(item)"
        />
      </div>
    </div>

    <!-- Pagination -->
    <div v-if="total > 0" class="pager-wrap">
      <span class="pager-summary muted">第 {{ currentPage }} / {{ totalPages }} 页</span>
      <el-pagination
        :current-page="currentPage"
        :page-size="pageSize"
        :total="total"
        layout="prev, pager, next, jumper, total"
        @current-change="onPageChange"
      />
    </div>

    <!-- Flat Selection Action Bar -->
    <Transition name="dock-slide">
      <div v-if="selectedKeys.size > 0" class="floating-action-dock" role="toolbar" aria-label="批量操作">
        <div class="dock-count">
          <span class="dock-count-badge">{{ selectedKeys.size }}</span>
          <span>已选视频</span>
        </div>
        <div class="dock-actions">
          <el-button size="small" @click="clearSelection">取消</el-button>
          <el-button size="small" @click="toggleSelectAll">
            {{ allSelected ? '取消全选' : '全选本页' }}
          </el-button>
          <el-button size="small" type="primary" @click="batchDelete"><AppIcon name="trash" :size="14" />批量删除</el-button>
        </div>
      </div>
    </Transition>

    <VideoPreviewDialog
      v-model="previewOpen"
      :title="previewItem?.meta_title || previewItem?.video || '视频预览'"
      :meta="previewItem ? previewItem.folder || '根目录' : ''"
      :position-label="previewIndex >= 0 ? `${previewIndex + 1} / ${items.length}` : ''"
      :video-url="previewItem?.video_url || ''"
      :poster-url="previewItem?.thumbnail_url || ''"
      :duration="previewItem?.duration"
      :posted-at="previewItem?.posted_at"
      :comment-count="previewItem?.comment_count"
      :tweet-url="previewItem?.tweet_url"
      :tweet-account="previewItem?.tweet_account"
      :author-url="previewItem?.author_url"
      :url-cd="previewItem?.url_cd"
      :show-capture-cover="true"
      :capturing-cover="capturingCover"
      :has-prev="previewIndex > 0"
      :has-next="previewIndex >= 0 && previewIndex < items.length - 1"
      @prev="stepPreview(-1)"
      @next="stepPreview(1)"
      @capture-cover="(file) => previewItem && captureCoverForItem(previewItem, file)"
    />

    <FeedPlayerOverlay
      v-model="feedOpen"
      :items="feedSlides"
      :start-index="feedStartIndex"
      :show-capture-cover="true"
      :capturing-cover="capturingCover"
      @capture-cover="captureFromFeed"
    />

    <ReplaceCoverDialog
      v-model="replaceOpen"
      :item="replaceItem"
      @replaced="onCoverReplaced"
    />
  </div>
</template>

<style scoped>
.poster-page {
  display: flex;
  flex-direction: column;
  gap: 16px;
}

.profile-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 16px;
  flex-wrap: wrap;
  padding: 6px 0 4px;
}

.profile-left {
  display: flex;
  align-items: center;
  gap: 14px;
  min-width: 0;
}

.profile-avatar {
  width: 72px;
  height: 72px;
  border: 2px solid var(--dy-line-strong);
  border-radius: 50%;
  background: var(--dy-surface);
  color: rgba(255, 255, 255, 0.8);
  display: flex;
  align-items: center;
  justify-content: center;
  flex-shrink: 0;
}

.profile-info {
  min-width: 0;
  overflow-wrap: anywhere;
}

.profile-name {
  margin: 0;
  font-size: 22px;
  font-weight: 600;
  color: #fff;
  line-height: 1.3;
  white-space: nowrap;
  overflow: hidden;
  text-overflow: ellipsis;
}

.profile-stats {
  margin-top: 4px;
  display: flex;
  align-items: center;
  gap: 6px;
  font-size: 13px;
  color: var(--dy-text-2);
  flex-wrap: wrap;
}
.profile-stats strong {
  color: #fff;
  font-weight: 600;
}
.stat-sep {
  color: var(--dy-text-3);
}
.stat-filter {
  color: var(--dy-text-2);
}
.err-inline {
  color: var(--dy-red);
}

.hero-actions {
  display: flex;
  align-items: center;
  gap: 8px;
  flex-wrap: wrap;
}

.underline-bar {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 16px;
  flex-wrap: wrap;
  border-bottom: 1px solid var(--dy-line);
}

.folder-tabs {
  display: flex;
  align-items: center;
  gap: 24px;
  flex: 1;
  overflow-x: auto;
  min-width: 0;
  scrollbar-width: none;
}
@media (max-width: 640px) {
  .folder-tabs {
    flex: 0 0 100%;
    gap: 18px;
    scrollbar-width: none;
  }
  .folder-tabs::-webkit-scrollbar {
    display: none;
  }
}

.u-tab {
  position: relative;
  border: none;
  background: transparent;
  padding: 10px 0 12px;
  display: inline-flex;
  align-items: center;
  gap: 5px;
  font-family: inherit;
  font-size: 16px;
  font-weight: 500;
  color: var(--dy-text-3);
  cursor: pointer;
  white-space: nowrap;
  flex-shrink: 0;
}
.u-tab:hover {
  color: rgba(255, 255, 255, 0.85);
}
.u-tab[aria-selected="true"] {
  color: #fff;
  font-weight: 600;
}
.u-tab[aria-selected="true"]::after {
  content: '';
  position: absolute;
  left: 50%;
  transform: translateX(-50%);
  width: 26px;
  bottom: 0;
  height: 3px;
  background: var(--dy-red);
  border-radius: 2px;
}

.u-count {
  font-size: 13px;
  color: rgba(255, 255, 255, 0.42);
  font-weight: 400;
}
.u-tab[aria-selected="true"] .u-count {
  color: rgba(255, 255, 255, 0.72);
}

.bar-controls {
  display: flex;
  align-items: center;
  gap: 8px;
  padding-bottom: 6px;
}

.grid-stage {
  min-height: 220px;
}

.pager-wrap {
  margin-top: 10px;
  padding-bottom: 18px;
  display: flex;
  flex-direction: column;
  align-items: center;
  gap: 10px;
  overflow-x: auto;
}
.poster-page.has-dock .pager-wrap {
  padding-bottom: 86px;
}
.pager-summary {
  font-size: 12px;
}

@media (max-width: 640px) {
  .poster-page { gap: 12px; }
  .profile-head { gap: 12px; padding: 0; }
  .profile-avatar { width: 54px; height: 54px; }
  .profile-name { font-size: 18px; }
  .stat-filter, .err-inline { overflow-wrap: anywhere; }
  .hero-actions { width: 100%; }
  .hero-actions :deep(.el-button) { flex: 1; }
  .underline-bar { gap: 8px; border: 0; }
  .folder-tabs { border-bottom: 1px solid var(--dy-line); }
  .bar-controls { padding-bottom: 0; }
  .pager-wrap :deep(.el-pagination) { justify-content: center; flex-wrap: wrap; row-gap: 8px; }
  .pager-wrap :deep(.el-pager li) { min-width: 26px; margin-inline: 0; }
  .poster-page.has-dock .pager-wrap {
    padding-bottom: calc(var(--dy-bottomnav-h) + 84px);
  }
}
</style>
