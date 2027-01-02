<script setup lang="ts">
import { computed } from 'vue'
import type { PosterItem } from '@/api'
import { cleanHandle, fmtDuration, fmtRelativeTime, fmtSize, safeHttpUrl } from '@/utils/format'
import AppIcon from '@/components/AppIcon.vue'
import CoverMedia from '@/components/common/CoverMedia.vue'

const props = defineProps<{ item: PosterItem; mediaId: string; selected: boolean; sent: boolean; canSend: boolean }>()
const emit = defineEmits<{
  (e: 'open'): void
  (e: 'toggle-select'): void
  (e: 'send'): void
  (e: 'replace-cover'): void
  (e: 'delete'): void
}>()

const name = computed(() => props.item.meta_title || props.item.video)
const handle = computed(() => cleanHandle(props.item.tweet_account))
const authorUrl = computed(() => safeHttpUrl(props.item.author_url))
const tweetUrl = computed(() => safeHttpUrl(props.item.tweet_url))
const isStrm = computed(() => props.item.video.toLowerCase().endsWith('.strm'))
const when = computed(() => fmtRelativeTime(props.item.posted_at))
</script>

<template>
  <article class="media-card" :class="{ 'is-selected': selected }" :data-media-id="mediaId">
    <CoverMedia class="cover" :cover-urls="item.thumbnail_url ? [item.thumbnail_url] : []" :video-urls="[item.video_url]" :alt="name" :frame-fallback="!isStrm">
      <button type="button" class="media-open" :aria-label="`播放 ${name}`" @click="emit('open')"><AppIcon name="play-fill" :size="42" /></button>
      <button
        type="button"
        class="media-check check"
        :class="{ 'is-checked': selected }"
        :aria-pressed="selected"
        :aria-label="`选择 ${name}`"
        @click="emit('toggle-select')"
      ><AppIcon v-if="selected" name="check" :size="15" :stroke-width="3" /></button>
      <button v-if="canSend" type="button" class="media-tool is-hover send" :title="sent ? '已发到手机' : '发到手机'" :aria-label="`把 ${name} 发到手机`" :disabled="sent" @click="emit('send')">
        <AppIcon :name="sent ? 'check' : 'send-phone'" :size="16" />
      </button>
      <div class="media-foot">
        <span>{{ isStrm ? 'STRM' : fmtSize(item.size) }}</span>
        <span>{{ fmtDuration(item.duration) }}</span>
      </div>
    </CoverMedia>

    <h3 class="media-title" :title="item.video">{{ name }}</h3>
    <div class="media-meta">
      <span class="media-who">
        <a v-if="authorUrl" :href="authorUrl" target="_blank" rel="noopener noreferrer">@{{ handle || '作者' }}</a>
        <span v-else>{{ handle ? `@${handle}` : item.folder || '根目录' }}</span>
        <span v-if="when" class="when">· {{ when }}</span>
      </span>
      <span class="ops">
        <a v-if="tweetUrl" class="icon-btn" :href="tweetUrl" target="_blank" rel="noopener noreferrer" title="打开原帖" aria-label="打开原帖"><AppIcon name="share" :size="16" /></a>
        <button type="button" class="icon-btn" title="换封面" :aria-label="`更换 ${name} 的封面`" @click="emit('replace-cover')"><AppIcon name="image" :size="16" /></button>
        <button type="button" class="icon-btn is-danger" title="删除" :aria-label="`删除 ${name}`" @click="emit('delete')"><AppIcon name="trash" :size="16" /></button>
      </span>
    </div>
  </article>
</template>

<style scoped>
.cover { aspect-ratio: 3 / 4; }
.check, .send { position: absolute; top: 8px; z-index: 3; }
.check { left: 8px; }
.send { right: 8px; }
.send:disabled { color: var(--dy-cyan); cursor: default; }
@media (hover: none) { .send { display: none; } }
.ops { display: inline-flex; flex-shrink: 0; margin-right: -6px; }
.ops .icon-btn { width: 28px; height: 28px; }
.when { flex-shrink: 0; }
@container (max-width: 210px) { .when { display: none; } }
@container (max-width: 190px) { .ops a { display: none; } }
@media (max-width: 640px) { .ops .icon-btn { width: 32px; height: 32px; } }
</style>
