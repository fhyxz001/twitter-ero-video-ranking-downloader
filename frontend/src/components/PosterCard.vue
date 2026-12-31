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
    <div class="dy-cover cover-box">
      <button
        type="button"
        class="media-check card-check"
        :class="{ 'is-checked': selected }"
        :aria-pressed="selected"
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

      <div class="cover-bottom">
        <span class="cover-stat">
          <AppIcon name="drive" :size="14" />
          <span>{{ fmtSize(item.size) }}</span>
        </span>
        <div class="cover-right-tags">
          <span v-if="durationLabel" class="dy-duration">{{ durationLabel }}</span>
          <span v-if="isStrm" class="cover-strm">STRM</span>
        </div>
      </div>

      <button type="button" class="dy-play-overlay" :aria-label="`播放 ${item.video}`" @click="emit('preview')">
        <AppIcon name="play-fill" :size="40" />
      </button>
    </div>

    <div class="card-info">
      <div class="dy-card-title" :title="item.video">{{ item.meta_title || item.video }}</div>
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
            <AppIcon name="share" :size="15" />
          </a>
          <span v-if="relativeTimeLabel" class="source-time">· {{ relativeTimeLabel }}</span>
        </div>
        <div class="card-ops">
          <button type="button" class="op-link" title="换封面" aria-label="换封面" @click="emit('replace-cover')">
            <AppIcon name="image" :size="16" />
          </button>
          <button type="button" class="op-link is-danger" title="删除" aria-label="删除" @click="emit('delete')">
            <AppIcon name="trash" :size="16" />
          </button>
        </div>
      </div>
    </div>
  </article>
</template>

<style scoped>
.poster-card {
  min-width: 0;
  display: flex;
  flex-direction: column;
  background: transparent;
}

.cover-box { aspect-ratio: 3 / 4; }
.cover-box img { height: 100%; object-fit: cover; }

.cover-placeholder {
  width: 100%;
  height: 100%;
  display: flex;
  align-items: center;
  justify-content: center;
  color: rgba(255, 255, 255, 0.22);
}

.card-check {
  opacity: 0;
}
.poster-card:hover .card-check,
.card-check:focus-visible,
.card-check.is-checked {
  opacity: 1;
}
@media (hover: none) {
  .card-check {
    opacity: 0.9;
    width: 26px;
    height: 26px;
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

.card-info { padding: 8px 0 0; }

.card-meta {
  margin-top: 2px;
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
  width: 28px;
  height: 30px;
  color: var(--dy-text-3);
  cursor: pointer;
}
.op-link:hover {
  color: #fff;
}
.op-link.is-danger:hover {
  color: var(--dy-red);
}
@media (max-width: 640px) {
  .source-time { display: none; }
  .card-ops { gap: 0; }
  .card-meta { gap: 2px; }
  .cover-bottom { left: 6px; right: 6px; gap: 3px; }
  .cover-stat { font-size: 11px; }
  .cover-strm { position: absolute; right: 0; bottom: 22px; }
}
</style>
