<script setup lang="ts">
import { computed, ref, watch } from 'vue'
import type { PosterItem } from '@/api'
import { fmtDuration, fmtRelativeTime, safeHttpUrl } from '@/utils/format'
import AppIcon from '@/components/AppIcon.vue'

const props = defineProps<{
  item: PosterItem
  selected: boolean
}>()

const emit = defineEmits<{
  (e: 'toggle-select'): void
  (e: 'preview'): void
  (e: 'replace-cover'): void
  (e: 'delete'): void
}>()

const thumbFailed = ref(false)

watch(
  () => props.item.thumbnail_url,
  () => {
    thumbFailed.value = false
  }
)

const safeTweetUrl = computed(() => safeHttpUrl(props.item.tweet_url))
const safeAuthorUrl = computed(() => safeHttpUrl(props.item.author_url))
const durationLabel = computed(() => fmtDuration(props.item.duration))
const relativeTimeLabel = computed(() => fmtRelativeTime(props.item.posted_at))

const isStrm = computed(() => props.item.video.toLowerCase().endsWith('.strm'))

function fmtSize(b: number): string {
  if (b >= 1073741824) return (b / 1073741824).toFixed(2) + ' GB'
  if (b >= 1048576) return (b / 1048576).toFixed(1) + ' MB'
  if (b >= 1024) return (b / 1024).toFixed(0) + ' KB'
  return b + ' B'
}
</script>

<template>
  <article class="poster-card" :class="{ 'is-selected': selected }">
    <div class="cover-box" @click="emit('preview')">
      <button
        type="button"
        class="media-check card-check"
        :class="{ 'is-checked': selected }"
        :aria-label="selected ? '取消选择' : '选择视频'"
        @click.stop="emit('toggle-select')"
      >
        <AppIcon v-if="selected" name="check" :size="12" :stroke-width="2.8" />
      </button>

      <img
        v-if="item.thumbnail_url && !thumbFailed"
        :src="item.thumbnail_url"
        :alt="item.video"
        loading="lazy"
        @error="thumbFailed = true"
      />
      <div v-else class="cover-placeholder">
        <AppIcon name="film" :size="28" />
      </div>

      <div class="cover-scrim" aria-hidden="true" />

      <div class="cover-bottom">
        <span class="cover-stat">
          <AppIcon name="play" :size="11" />
          <span>{{ fmtSize(item.size) }}</span>
        </span>
        <div class="cover-right-tags">
          <span v-if="durationLabel" class="cover-strm text-monospace">{{ durationLabel }}</span>
          <span v-if="isStrm" class="cover-strm">STRM</span>
        </div>
      </div>

      <div class="play-overlay" aria-hidden="true">
        <AppIcon name="play-fill" :size="30" class="play-glyph" />
      </div>
    </div>

    <div class="card-info">
      <div class="card-title" :title="item.video">{{ item.video }}</div>
      <div class="card-meta">
        <div class="card-source">
          <a
            v-if="safeAuthorUrl"
            :href="safeAuthorUrl"
            target="_blank"
            rel="noopener noreferrer"
            class="source-link"
            :title="`打开 @${item.tweet_account || '作者'} 主页`"
            @click.stop
          >@{{ item.tweet_account || '作者' }}</a>
          <span v-else class="card-folder" :title="item.folder || '根目录'">{{ item.folder || '根目录' }}</span>
          <a
            v-if="safeTweetUrl"
            :href="safeTweetUrl"
            target="_blank"
            rel="noopener noreferrer"
            class="source-icon"
            title="打开原帖"
            @click.stop
          >
            <AppIcon name="external" :size="12" />
          </a>
          <span v-if="relativeTimeLabel" class="source-time">· {{ relativeTimeLabel }}</span>
        </div>
        <div class="card-ops">
          <button type="button" class="op-link" @click="emit('replace-cover')">换封面</button>
          <span class="op-sep" aria-hidden="true">·</span>
          <button type="button" class="op-link is-danger" @click="emit('delete')">删除</button>
        </div>
      </div>
    </div>
  </article>
</template>

<style scoped>
.poster-card {
  display: flex;
  flex-direction: column;
  background: transparent;
}

.cover-box {
  position: relative;
  aspect-ratio: 16 / 10;
  border-radius: 12px;
  background: var(--dy-surface);
  cursor: pointer;
  overflow: hidden;
  border: 2px solid transparent;
  transition: border-color 0.14s ease;
}
.poster-card.is-selected .cover-box {
  border-color: var(--dy-red);
}
.cover-box img {
  width: 100%;
  height: 100%;
  object-fit: cover;
  display: block;
  transition: transform 0.28s ease;
}
.cover-box:hover img {
  transform: scale(1.04);
}

.cover-placeholder {
  width: 100%;
  height: 100%;
  display: flex;
  align-items: center;
  justify-content: center;
  color: rgba(255, 255, 255, 0.22);
}

.cover-scrim {
  position: absolute;
  inset: auto 0 0 0;
  height: 46%;
  background: linear-gradient(to top, rgba(0, 0, 0, 0.68) 0%, rgba(0, 0, 0, 0) 100%);
  pointer-events: none;
}

.card-check {
  opacity: 0;
}
.poster-card:hover .card-check,
.card-check.is-checked {
  opacity: 1;
}
@media (hover: none) {
  .card-check {
    opacity: 0.9;
    width: 26px;
    height: 26px;
  }
  .op-link {
    padding: 4px 2px;
    font-size: 12px;
  }
  .source-icon {
    padding: 4px;
  }
}

.cover-bottom {
  position: absolute;
  left: 10px;
  right: 10px;
  bottom: 8px;
  z-index: 3;
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 8px;
  pointer-events: none;
}

.cover-stat {
  display: inline-flex;
  align-items: center;
  gap: 4px;
  font-size: 12px;
  font-weight: 500;
  color: rgba(255, 255, 255, 0.94);
  font-variant-numeric: tabular-nums;
}

.cover-right-tags {
  display: inline-flex;
  align-items: center;
  gap: 4px;
}

.cover-strm {
  font-size: 10px;
  font-weight: 600;
  padding: 1px 5px;
  border-radius: 3px;
  background: rgba(0, 0, 0, 0.56);
  color: rgba(255, 255, 255, 0.9);
  letter-spacing: 0.03em;
}

.play-overlay {
  position: absolute;
  inset: 0;
  z-index: 2;
  display: flex;
  align-items: center;
  justify-content: center;
  background: rgba(0, 0, 0, 0.22);
  opacity: 0;
  transition: opacity 0.16s ease;
}
.cover-box:hover .play-overlay {
  opacity: 1;
}
.play-glyph {
  color: rgba(255, 255, 255, 0.92);
}

.card-info {
  padding: 9px 2px 2px;
}

.card-title {
  font-size: 14px;
  font-weight: 400;
  line-height: 20px;
  color: var(--dy-text-1);
  word-break: break-all;
  display: -webkit-box;
  -webkit-line-clamp: 2;
  -webkit-box-orient: vertical;
  overflow: hidden;
  min-height: 40px;
}

.card-meta {
  margin-top: 6px;
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 8px;
  font-size: 12px;
  color: var(--dy-text-2);
}

.card-source {
  min-width: 0;
  display: inline-flex;
  align-items: center;
  gap: 5px;
}

.source-link {
  color: var(--dy-text-2);
  text-decoration: none;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}
.source-link:hover {
  color: #fff;
}

.source-icon {
  color: var(--dy-text-3);
  display: inline-flex;
  align-items: center;
  flex-shrink: 0;
}
.source-icon:hover {
  color: #fff;
}

.source-time {
  font-size: 11px;
  color: var(--dy-text-3);
  white-space: nowrap;
}

.card-folder {
  min-width: 0;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}

.card-ops {
  display: inline-flex;
  align-items: center;
  gap: 5px;
  flex-shrink: 0;
}

.op-link {
  border: none;
  background: transparent;
  padding: 0;
  font-family: inherit;
  font-size: 12px;
  color: var(--dy-text-2);
  cursor: pointer;
}
.op-link:hover {
  color: #fff;
}
.op-link.is-danger:hover {
  color: var(--dy-red);
}
.op-sep {
  color: var(--dy-text-3);
}
</style>
