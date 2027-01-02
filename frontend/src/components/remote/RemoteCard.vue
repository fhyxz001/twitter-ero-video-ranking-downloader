<script setup lang="ts">
import { computed } from 'vue'
import type { WaterfallItem } from '@/api'
import { cleanHandle, fmtCount, fmtDuration, fmtRelativeTime, safeHttpUrl } from '@/utils/format'
import { remoteCoverUrls, remoteVideoUrls, type DownloadState } from '@/utils/media'
import AppIcon from '@/components/AppIcon.vue'
import CoverMedia from '@/components/common/CoverMedia.vue'
import ProgressRing from '@/components/common/ProgressRing.vue'

const props = defineProps<{
  item: WaterfallItem
  /** 名次；随机、最新等榜单没有 */
  rank?: number
  ratio: number
  selected: boolean
  download: DownloadState
  sent: boolean
  viaProxy: boolean
  resolving: boolean
}>()
const emit = defineEmits<{
  (e: 'open'): void
  (e: 'toggle-select'): void
  (e: 'ignore'): void
  (e: 'download'): void
  (e: 'send'): void
  (e: 'author'): void
  (e: 'resolve'): void
  (e: 'ratio', value: number): void
}>()

const name = computed(() => props.item.title || props.item.id)
const handle = computed(() => cleanHandle(props.item.tweet_account))
const authorUrl = computed(() => safeHttpUrl(props.item.author_url))
const tweetUrl = computed(() => safeHttpUrl(props.item.tweet_url))
const covers = computed(() => remoteCoverUrls(props.item.thumbnail, props.viaProxy))
const videos = computed(() => remoteVideoUrls(props.item, props.viaProxy))
const canDownload = computed(() => props.download.kind === 'none' || props.download.kind === 'failed')
</script>

<template>
  <article class="media-card remote" :class="{ 'is-selected': selected, 'is-dim': item.ignored || item.author_relation === 'block' }" :data-media-id="item.id">
    <CoverMedia :cover-urls="covers" :video-urls="videos" :alt="name" :style="{ aspectRatio: 1 / ratio }" @ratio="emit('ratio', $event)">
      <button type="button" class="media-open" :aria-label="`播放 ${name}`" @click="emit('open')"><AppIcon name="play-fill" :size="42" /></button>

      <div class="corner is-left">
        <button
          type="button"
          class="media-check"
          :class="{ 'is-checked': selected }"
          :aria-pressed="selected"
          :aria-label="`选择 ${name}`"
          @click="emit('toggle-select')"
        ><AppIcon v-if="selected" name="check" :size="15" :stroke-width="3" /></button>
      </div>

      <div class="corner is-right">
        <span v-if="item.author_relation === 'follow'" class="tag is-follow">已关注</span>
        <span v-if="download.kind === 'done'" class="tag is-done"><AppIcon name="check" :size="11" :stroke-width="3.4" />已下载</span>
        <span v-else-if="download.kind === 'pending' || download.kind === 'running'" class="tag is-busy">
          <ProgressRing :progress="download.progress" :size="13" :stroke="3.6" />{{ download.label }}
        </span>
        <span v-else-if="download.kind === 'failed'" class="tag is-failed">下载失败</span>
        <span v-else-if="item.deleted_before" class="tag">曾删除</span>
        <span v-if="rank" class="rank" :class="`is-${rank}`" :aria-label="`第 ${rank} 名`">{{ rank }}</span>
      </div>

      <div class="tools">
        <button v-if="canDownload" type="button" class="media-tool is-hover" :title="download.label" :aria-label="`下载 ${name}`" @click="emit('download')">
          <AppIcon name="download" :size="16" :stroke-width="2.3" />
        </button>
        <button type="button" class="media-tool is-hover" :title="sent ? '已发到手机' : '发到手机'" :aria-label="`把 ${name} 发到手机`" :disabled="sent" @click="emit('send')">
          <AppIcon :name="sent ? 'check' : 'send-phone'" :size="16" />
        </button>
        <button type="button" class="media-tool is-hover" :title="item.ignored ? '恢复显示' : '不感兴趣'" :aria-label="item.ignored ? `恢复显示 ${name}` : `不感兴趣 ${name}`" @click="emit('ignore')">
          <AppIcon :name="item.ignored ? 'eye' : 'eye-off'" :size="15" />
        </button>
      </div>

      <div class="media-foot">
        <span>
          <template v-if="item.favorite_count != null"><AppIcon name="heart" :size="14" />{{ item.likes_estimated ? '≈' : '' }}{{ fmtCount(item.favorite_count) }}</template>
          <template v-else-if="item.pv != null"><AppIcon name="play-fill" :size="13" />{{ fmtCount(item.pv) }}</template>
        </span>
        <span v-if="item.favorite_count != null && item.pv != null" class="plays"><AppIcon name="play-fill" :size="13" />{{ fmtCount(item.pv) }}</span>
        <span>{{ fmtDuration(item.duration) }}</span>
      </div>
    </CoverMedia>

    <h3 class="media-title" :title="name">{{ name }}</h3>
    <div class="media-meta">
      <span class="media-who">
        <a v-if="authorUrl" :href="authorUrl" target="_blank" rel="noopener noreferrer">@{{ handle || '作者' }}</a>
        <span v-else>{{ handle ? `@${handle}` : '' }}</span>
        <span v-if="fmtRelativeTime(item.posted_at)" class="when">· {{ fmtRelativeTime(item.posted_at) }}</span>
      </span>
      <span class="links">
        <button v-if="handle" type="button" class="icon-btn" title="只看这位作者" :aria-label="`只看 @${handle}`" @click="emit('author')"><AppIcon name="sliders" :size="15" /></button>
        <a v-if="tweetUrl" class="icon-btn" :href="tweetUrl" target="_blank" rel="noopener noreferrer" title="打开原帖" aria-label="打开原帖"><AppIcon name="share" :size="16" /></a>
        <button v-else-if="item.url_cd || item.source_clip_id" type="button" class="icon-btn" :disabled="resolving" title="查询原帖和作者" aria-label="查询原帖和作者" @click="emit('resolve')">
          <AppIcon :name="resolving ? 'loader' : 'search'" :size="15" :class="{ spin: resolving }" />
        </button>
      </span>
    </div>
  </article>
</template>

<style scoped>
.corner { position: absolute; top: 8px; z-index: 3; display: flex; align-items: center; gap: 5px; }
.is-left { left: 8px; }
.is-right { right: 8px; pointer-events: none; }
.tag {
  display: inline-flex;
  align-items: center;
  gap: 3px;
  height: 21px;
  padding: 0 7px;
  border-radius: 6px;
  background: rgba(0, 0, 0, .58);
  color: #fff;
  font-size: 11px;
  font-weight: 600;
  white-space: nowrap;
  font-variant-numeric: tabular-nums;
}
.tag.is-done { background: rgba(37, 244, 238, .92); color: #002b2a; }
.tag.is-busy { color: var(--dy-cyan); }
.tag.is-failed { background: var(--dy-red-soft); color: #ff9db0; }
.rank { display: grid; place-items: center; min-width: 23px; height: 21px; padding: 0 5px; border-radius: 6px; background: rgba(0, 0, 0, .58); color: #fff; font-size: 12px; font-weight: 800; font-variant-numeric: tabular-nums; }
.rank.is-1 { background: var(--dy-red-solid); }
.rank.is-2 { background: var(--dy-orange); color: #1d0d00; }
.rank.is-3 { background: var(--dy-gold); color: #241a00; }
.tools { position: absolute; right: 8px; bottom: 34px; z-index: 3; display: flex; gap: 6px; }
.media-tool:disabled { color: var(--dy-cyan); cursor: default; }
.links { display: inline-flex; flex-shrink: 0; margin-right: -7px; }
.links .icon-btn { width: 28px; height: 28px; }
.when { flex-shrink: 0; }
/* 触屏没有悬停，这些操作在播放器右侧栏里都有 */
@media (hover: none) { .tools { display: none; } }
@container (max-width: 210px) {
  .plays, .when { display: none !important; }
  .is-follow:not(:only-child) { display: none; }
}
@container (max-width: 170px) { .links > button { display: none; } }
@media (max-width: 640px) { .links .icon-btn { width: 32px; height: 32px; } }
</style>
