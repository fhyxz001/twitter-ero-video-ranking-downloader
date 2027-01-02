<script setup lang="ts">
import { computed, ref, watch } from 'vue'
import type { QueueTask } from '@/api'
import { useSourcesStore } from '@/stores/sources'
import { fmtDuration, fmtSize, fmtUnixAgo } from '@/utils/format'
import AppIcon from '@/components/AppIcon.vue'

const props = defineProps<{ task: QueueTask; busy: boolean }>()
const emit = defineEmits<{
  (e: 'play'): void
  (e: 'cancel'): void
  (e: 'retry'): void
  (e: 'remove'): void
}>()

const sources = useSourcesStore()
const coverFailed = ref(false)
watch(() => props.task.cover_url, () => {
  coverFailed.value = false
})

const ORIGINS: Record<string, string> = { app: '手机', web: '网页', schedule: '定时' }
const active = computed(() => props.task.status === 'pending' || props.task.status === 'running')
const canPlay = computed(() => props.task.status === 'success' && props.task.playable && Boolean(props.task.stream_url))
const percent = computed(() => (props.task.progress == null ? null : Math.floor(props.task.progress * 100)))

const eta = computed(() => {
  const { total, received, speed } = props.task
  return total && speed ? fmtDuration((total - received) / speed) : ''
})

const detail = computed(() => {
  const t = props.task
  if (t.status === 'pending') return '排队中'
  if (t.status === 'running') {
    const size = t.total ? `${fmtSize(t.received)} / ${fmtSize(t.total)}` : fmtSize(t.received)
    return [size, t.speed ? `${fmtSize(t.speed)}/s` : ''].filter(Boolean).join(' · ')
  }
  if (t.status === 'failed') return t.error || '下载失败'
  if (t.status === 'canceled') return '已取消'
  return [fmtSize(t.size), t.playable ? '' : '文件已移走', fmtUnixAgo(t.updated_at)].filter(Boolean).join(' · ')
})
</script>

<template>
  <li class="task" :class="`is-${task.status}`">
    <component
      :is="canPlay ? 'button' : 'span'"
      class="cover"
      :type="canPlay ? 'button' : undefined"
      :aria-label="canPlay ? `播放 ${task.title || task.id}` : undefined"
      @click="canPlay && emit('play')"
    >
      <img v-if="task.cover_url && !coverFailed" :src="task.cover_url" alt="" loading="lazy" @error="coverFailed = true" />
      <AppIcon v-else name="film" :size="22" />
      <span v-if="canPlay" class="cover-play"><AppIcon name="play-fill" :size="18" /></span>
    </component>

    <div class="main">
      <div class="title" :title="task.title || task.id">{{ task.title || task.id }}</div>
      <div class="tags">
        <span v-if="task.origin" class="badge" :class="{ 'is-ok': task.origin === 'app' }">{{ ORIGINS[task.origin] || task.origin }}</span>
        <span>{{ [sources.label(task.source), task.author && `@${task.author}`].filter(Boolean).join(' · ') }}</span>
      </div>
      <div
        v-if="active"
        class="track"
        role="progressbar"
        aria-valuemin="0"
        aria-valuemax="100"
        :aria-valuenow="percent ?? undefined"
        :aria-label="`${task.title || task.id} 下载进度`"
      >
        <i :class="{ 'is-unknown': percent === null && task.status === 'running' }" :style="{ transform: `scaleX(${task.progress ?? 0})` }" />
      </div>
      <div class="detail" :class="{ 'is-error': task.status === 'failed' }">
        {{ detail }}<span v-if="task.status === 'running' && percent !== null"><i v-if="eta">剩余 {{ eta }}</i><b>{{ percent }}%</b></span>
      </div>
    </div>

    <div class="ops">
      <button v-if="active" type="button" class="icon-btn" title="取消" :aria-label="`取消 ${task.title || task.id}`" :disabled="busy" @click="emit('cancel')">
        <AppIcon name="x" :size="18" />
      </button>
      <template v-else>
        <button v-if="task.status !== 'success'" type="button" class="icon-btn" title="重试" :aria-label="`重试 ${task.title || task.id}`" :disabled="busy" @click="emit('retry')">
          <AppIcon name="refresh" :size="17" :class="{ spin: busy }" />
        </button>
        <button type="button" class="icon-btn" title="删除记录（不删文件）" :aria-label="`删除 ${task.title || task.id} 的记录`" :disabled="busy" @click="emit('remove')">
          <AppIcon name="trash" :size="17" />
        </button>
      </template>
    </div>
  </li>
</template>

<style scoped>
.task { display: flex; align-items: center; gap: 12px; padding: 10px; border-radius: 12px; transition: background-color .18s; }
.task:hover { background: var(--dy-fill-subtle); }
.cover {
  position: relative;
  display: grid;
  place-items: center;
  flex-shrink: 0;
  width: 56px;
  height: 74px;
  padding: 0;
  border: 0;
  border-radius: 9px;
  background: var(--dy-surface-high);
  color: var(--dy-text-4);
  overflow: hidden;
}
button.cover { cursor: pointer; }
.cover img { position: absolute; inset: 0; width: 100%; height: 100%; object-fit: cover; transition: transform .4s var(--dy-ease); }
.cover:hover img { transform: scale(1.08); }
.cover-play { position: absolute; inset: 0; display: grid; place-items: center; background: rgba(0, 0, 0, .28); color: #fff; }
.is-pending .cover img, .is-canceled .cover img, .is-failed .cover img { filter: brightness(.55); }
.main { flex: 1; min-width: 0; }
.title { overflow: hidden; font-size: 14px; font-weight: 500; line-height: 21px; color: #fff; text-overflow: ellipsis; white-space: nowrap; }
.tags { display: flex; align-items: center; gap: 6px; margin-top: 2px; font-size: 12px; color: var(--dy-text-3); overflow: hidden; white-space: nowrap; }
.tags .badge { height: 18px; }
.track { height: 3px; margin: 8px 0 0; overflow: hidden; border-radius: 2px; background: var(--dy-fill-strong); }
.track i { display: block; height: 100%; border-radius: 2px; background: var(--dy-cyan); transform-origin: left; transition: transform 1.5s linear; }
.track i.is-unknown { transform: none !important; width: 34%; animation: slide 1.3s ease-in-out infinite; }
@keyframes slide { from { margin-left: -34%; } to { margin-left: 100%; } }
.detail { display: flex; justify-content: space-between; gap: 8px; margin-top: 4px; font-size: 12px; line-height: 18px; color: var(--dy-text-3); font-variant-numeric: tabular-nums; overflow-wrap: anywhere; }
.detail span { flex-shrink: 0; white-space: nowrap; }
.detail i { margin-right: 8px; font-style: normal; }
.detail b { color: var(--dy-cyan); font-weight: 600; }
@media (max-width: 640px) { .detail i { display: none; } }
.detail.is-error { color: var(--dy-red-ink); }
.ops { display: flex; flex-shrink: 0; }
</style>
