<script setup lang="ts">
import { computed, ref } from 'vue'
import type { RemoteFeed } from '@/composables/useRemoteFeed'
import type { Selection } from '@/composables/useSelection'
import { useSourcesStore } from '@/stores/sources'
import AppIcon from '@/components/AppIcon.vue'
import UnderlineTabs from '@/components/common/UnderlineTabs.vue'

const props = defineProps<{ feed: RemoteFeed; selection: Selection; undownloadedCount: number; downloadedCount: number }>()
const emit = defineEmits<{
  (e: 'play'): void
  (e: 'settings'): void
  (e: 'select-undownloaded'): void
}>()

const sources = useSourcesStore()
const filtersOpen = ref(false)

const ranges = computed(() => props.feed.source?.ranges ?? [])
const groups = computed(() => [
  ranges.value.filter((r) => r.group === 'rank'),
  ranges.value.filter((r) => r.group !== 'rank'),
].filter((g) => g.length))
const durations = [
  { value: 0, label: '不限时长' },
  { value: 10, label: '10 秒以上' },
  { value: 30, label: '30 秒以上' },
  { value: 60, label: '1 分钟以上' },
]
const count = computed(() => {
  const { loading, visible, items } = props.feed
  if (loading) return '加载中…'
  const shown = visible.length === items.length ? `${items.length} 条` : `${visible.length} / ${items.length} 条`
  return props.downloadedCount ? `${shown} · 已下载 ${props.downloadedCount}` : shown
})
</script>

<template>
  <div class="bar-top">
    <UnderlineTabs v-if="sources.enabled.length" :model-value="feed.sourceId" :items="sources.enabled" label="数据源" @update:model-value="feed.setSource" />
    <div class="actions">
      <el-button type="primary" class="play" :disabled="!feed.visible.length" @click="emit('play')"><AppIcon name="play-fill" :size="15" />沉浸刷片</el-button>
      <button type="button" class="icon-btn" title="刷新" aria-label="刷新榜单" :disabled="feed.loading" @click="feed.sourceId ? feed.reload(true) : feed.init()"><AppIcon name="refresh" :size="19" :class="{ spin: feed.loading }" /></button>
      <button type="button" class="icon-btn settings" title="加载设置" aria-label="加载设置" @click="emit('settings')"><AppIcon name="settings" :size="19" /></button>
    </div>
  </div>

  <div v-if="ranges.length" class="ranges" role="group" aria-label="榜单">
    <template v-for="(group, index) in groups" :key="index">
      <span v-if="index" class="divider" aria-hidden="true" />
      <button v-for="r in group" :key="r.id" type="button" class="range" :aria-pressed="r.id === feed.rangeId" @click="feed.setRange(r.id)">{{ r.label }}</button>
    </template>
  </div>

  <div class="filters">
    <button type="button" class="chip toggle" :class="{ 'is-active': feed.filterCount > 0 }" :aria-expanded="filtersOpen" @click="filtersOpen = !filtersOpen">
      <AppIcon name="sliders" :size="15" />筛选{{ feed.filterCount ? ` ${feed.filterCount}` : '' }}
    </button>
    <div class="options" :class="{ 'is-open': filtersOpen }">
      <el-select v-if="(feed.source?.categories.length ?? 0) > 1" :model-value="feed.categoryId" size="small" aria-label="分类" :empty-values="[null, undefined]" @change="feed.setCategory">
        <el-option v-for="c in feed.source!.categories" :key="c.id" :label="c.label" :value="c.id" />
      </el-select>
      <el-select v-if="feed.sortable" :model-value="feed.sortId" size="small" aria-label="排序" @change="feed.setSort">
        <el-option v-for="s in feed.source!.sorts" :key="s.id" :label="s.label" :value="s.id" />
      </el-select>
      <el-select :model-value="feed.filters.minDuration" size="small" aria-label="最短时长" @change="feed.setMinDuration">
        <el-option v-for="d in durations" :key="d.value" :label="d.label" :value="d.value" />
      </el-select>
      <button type="button" class="chip" :aria-pressed="feed.filters.onlyUndownloaded" @click="feed.toggleUndownloaded">未下载</button>
      <button type="button" class="chip" :aria-pressed="feed.filters.onlyFollowed" @click="feed.filters.onlyFollowed = !feed.filters.onlyFollowed">已关注</button>
      <button v-if="feed.hiddenCount || feed.filters.showHidden" type="button" class="chip" :aria-pressed="feed.filters.showHidden" @click="feed.filters.showHidden = !feed.filters.showHidden">已隐藏 {{ feed.hiddenCount }}</button>
      <button type="button" class="chip settings-chip" @click="emit('settings')"><AppIcon name="settings" :size="14" />加载设置</button>
    </div>
    <button v-if="feed.filters.author" type="button" class="chip is-active" :aria-label="`取消只看 @${feed.filters.author}`" @click="feed.filters.author = ''">@{{ feed.filters.author }}<AppIcon name="x" :size="13" /></button>
    <span class="count" role="status">{{ count }}</span>
    <button v-if="undownloadedCount > 0 && undownloadedCount < feed.visible.length" type="button" class="chip pick" @click="emit('select-undownloaded')">选未下载 {{ undownloadedCount }}</button>
    <button v-if="selection.touch" type="button" class="chip" :aria-pressed="selection.active" :disabled="!feed.visible.length" @click="selection.active ? selection.clear() : (selection.mode = true)">{{ selection.active ? '完成' : '选择' }}</button>
    <button v-else type="button" class="chip" :disabled="!feed.visible.length" @click="selection.toggleAll">{{ selection.all ? '取消全选' : '全选' }}</button>
  </div>
  <p v-if="feed.source?.note" class="source-note">{{ feed.source.note }}</p>
</template>

<style scoped>
.bar-top { display: flex; align-items: center; justify-content: space-between; gap: 20px; }
.actions { display: flex; align-items: center; gap: 6px; flex-shrink: 0; }
.actions .play { margin-right: 6px; }
.actions .icon-btn { width: 36px; height: 36px; color: var(--dy-text-2); }
.ranges {
  position: sticky;
  top: var(--dy-header-h);
  z-index: 20;
  display: flex;
  align-items: center;
  gap: 8px;
  margin: 2px -24px 0;
  padding: 10px 24px;
  overflow-x: auto;
  scrollbar-width: none;
  background: linear-gradient(#000 82%, transparent);
}
.ranges::-webkit-scrollbar { display: none; }
.range { flex-shrink: 0; height: 36px; padding: 0 16px; border: 0; border-radius: 10px; background: var(--dy-surface-high); color: var(--dy-text-2); font-family: inherit; font-size: 15px; font-weight: 500; white-space: nowrap; cursor: pointer; transition: background-color .22s, color .22s, transform .2s var(--dy-ease); }
.range:hover { color: #fff; background: #303036; }
.range:active { transform: scale(.94); }
.range[aria-pressed='true'] { background: #fff; color: #000; font-weight: 700; }
.divider { flex-shrink: 0; width: 1px; height: 16px; background: var(--dy-line-strong); }
.filters { display: flex; align-items: center; flex-wrap: wrap; gap: 8px; padding: 2px 0 14px; }
.toggle, .settings-chip { display: none; }
.options { display: contents; }
.options .el-select { width: 122px; }
.count { margin-left: auto; font-size: 13px; color: var(--dy-text-3); font-variant-numeric: tabular-nums; }
.source-note { margin: -4px 0 14px; font-size: 12px; color: var(--dy-text-3); }
@media (max-width: 1000px) { .pick { display: none; } }
@media (max-width: 800px) { .ranges { margin-inline: -16px; padding-inline: 16px; } }
@media (max-width: 640px) {
  .bar-top { gap: 8px; }
  /* 手机上改用右下角的红色按钮 */
  .actions .play, .actions .settings { display: none; }
  .settings-chip { display: inline-flex; }
  .bar-top :deep(.u-tabs) { gap: 18px; }
  .bar-top :deep(.u-tab) { font-size: 15px; }
  .actions { gap: 0; }
  .actions .icon-btn { width: 40px; height: 40px; }
  .ranges { top: calc(52px + var(--dy-safe-top)); margin: 0 -10px; padding: 8px 10px; }
  .range { padding: 0 14px; font-size: 14px; }
  .toggle { display: inline-flex; }
  .options { order: 3; display: none; flex-wrap: wrap; gap: 8px; flex-basis: 100%; }
  .options.is-open { display: flex; animation: dy-rise .3s var(--dy-ease); }
  .options .el-select { flex: 1 1 30%; width: auto; }
  .count { font-size: 12px; }
  .source-note { display: none; }
}
</style>
