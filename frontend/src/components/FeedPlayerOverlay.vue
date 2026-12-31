<script setup lang="ts">
import { computed, onBeforeUnmount, ref, watch } from 'vue'
import { ElMessage } from 'element-plus'
import type { AuthorRelation } from '@/api'
import { fmtCount, fmtDuration, fmtRelativeTime, safeHttpUrl } from '@/utils/format'
import AppIcon from '@/components/AppIcon.vue'
import ModernVideoPlayer from '@/components/ModernVideoPlayer.vue'

export interface FeedSlideItem {
  id: string
  title: string
  videoUrl: string
  posterUrl?: string
  pv?: number | null
  favoriteCount?: number | null
  commentCount?: number | null
  duration?: number | null
  postedAt?: string | null
  tweetUrl?: string | null
  tweetAccount?: string | null
  authorUrl?: string | null
  authorRelation?: AuthorRelation
  downloaded?: boolean
}

const PREF_MUTE = 'dy_player_muted'
const PREF_RATE = 'dy_player_rate'
const PREF_LOOP = 'dy_player_loop'
const SPEEDS = [1, 1.25, 1.5, 2]

const props = defineProps<{
  modelValue: boolean
  items: FeedSlideItem[]
  startIndex?: number
  showDownload?: boolean
  downloadingId?: string | null
  showCaptureCover?: boolean
  capturingCover?: boolean
  showIgnore?: boolean
  showAuthorActions?: boolean
}>()

const emit = defineEmits<{
  (e: 'update:modelValue', v: boolean): void
  (e: 'download', item: FeedSlideItem): void
  (e: 'set-author', item: FeedSlideItem, relation: 'follow' | 'block' | 'none'): void
  (e: 'ignore', item: FeedSlideItem): void
  (e: 'capture-cover', item: FeedSlideItem, file: File): void
  (e: 'need-more'): void
}>()

const currentIndex = ref(0)
const options = ref<HTMLDialogElement | null>(null)
const playerRef = ref<InstanceType<typeof ModernVideoPlayer> | null>(null)
const videoError = ref('')
const isMuted = ref(localStorage.getItem(PREF_MUTE) === '1')
const isLoop = ref(localStorage.getItem(PREF_LOOP) !== '0')
const playbackRate = ref(Number(localStorage.getItem(PREF_RATE)) || 1)
const dragOffsetY = ref(0)
const isDragging = ref(false)
let wheelLock = false
let touchStartY = 0
let touchStartX = 0
let touchTracking = false

const currentItem = computed(() => props.items[currentIndex.value] || null)
const nextItem = computed(() => props.items[currentIndex.value + 1] || null)
const hasPrev = computed(() => currentIndex.value > 0)
const hasNext = computed(() => currentIndex.value < props.items.length - 1)
const safeTweetUrl = computed(() => safeHttpUrl(currentItem.value?.tweetUrl))
const safeAuthorUrl = computed(() => safeHttpUrl(currentItem.value?.authorUrl))

function go(delta: number) {
  const next = currentIndex.value + delta
  if (next >= 0 && next < props.items.length) {
    currentIndex.value = next
    if (next >= props.items.length - 3) {
      emit('need-more')
    }
  }
}

function close() {
  emit('update:modelValue', false)
}

function toggleMute() {
  isMuted.value = !isMuted.value
  localStorage.setItem(PREF_MUTE, isMuted.value ? '1' : '0')
}

function toggleLoop() {
  isLoop.value = !isLoop.value
  localStorage.setItem(PREF_LOOP, isLoop.value ? '1' : '0')
}

function cycleSpeed() {
  const idx = SPEEDS.indexOf(playbackRate.value)
  playbackRate.value = SPEEDS[(idx + 1) % SPEEDS.length]
  localStorage.setItem(PREF_RATE, String(playbackRate.value))
}

function captureCurrent() {
  const el = playerRef.value?.getVideoEl()
  const item = currentItem.value
  if (!el || !item || !el.videoWidth || !el.videoHeight) {
    ElMessage.warning('视频画面尚未加载')
    return
  }
  try {
    const canvas = document.createElement('canvas')
    canvas.width = el.videoWidth
    canvas.height = el.videoHeight
    const ctx = canvas.getContext('2d')
    if (!ctx) return
    ctx.drawImage(el, 0, 0, canvas.width, canvas.height)
    canvas.toBlob(
      (blob) => {
        if (!blob) {
          ElMessage.error('截帧失败')
          return
        }
        emit('capture-cover', item, new File([blob], `cover-${Date.now()}.jpg`, { type: 'image/jpeg' }))
      },
      'image/jpeg',
      0.9
    )
  } catch {
    ElMessage.error('截帧失败：浏览器禁止读取跨域画面')
  }
}

function onWheel(e: WheelEvent) {
  if (options.value?.open || (e.target as Element)?.closest('.feed-rail')) return
  e.preventDefault()
  if (!props.modelValue || wheelLock || Math.abs(e.deltaY) < 24) return
  wheelLock = true
  go(e.deltaY > 0 ? 1 : -1)
  window.setTimeout(() => {
    wheelLock = false
  }, 360)
}

function onTouchStart(e: TouchEvent) {
  if (!props.modelValue || options.value?.open || e.touches.length !== 1) return
  const target = e.target as HTMLElement | null
  // 不劫持右侧按钮栏、顶部按钮、链接或播放器控件触摸
  if (
    target?.closest(
      '.feed-rail, .feed-close, .feed-nav, a, button, .art-bottom, .art-controls, .art-progress, .art-settings, .art-setting-panel, .art-contextmenus'
    )
  ) {
    return
  }
  const t = e.touches[0]
  // 若点在底部控制条区域（约 64px），保留给播放器拖动进度条
  if (t.clientY > window.innerHeight - 64) return
  touchStartY = t.clientY
  touchStartX = t.clientX
  touchTracking = true
  isDragging.value = false
  dragOffsetY.value = 0
}

function onTouchMove(e: TouchEvent) {
  if (!touchTracking || e.touches.length !== 1) return
  const t = e.touches[0]
  const dy = t.clientY - touchStartY
  const dx = t.clientX - touchStartX
  if (!isDragging.value) {
    if (Math.abs(dx) > Math.abs(dy) && Math.abs(dx) > 10) {
      touchTracking = false
      return
    }
    if (Math.abs(dy) < 12) return
    isDragging.value = true
  }
  e.preventDefault()
  // 边缘阻力阻尼，让滑动反馈更接近原生抖音
  const atEdge = (dy > 0 && !hasPrev.value) || (dy < 0 && !hasNext.value)
  dragOffsetY.value = Math.max(-180, Math.min(180, atEdge ? dy * 0.28 : dy * 0.72))
}

function onTouchEnd(e: TouchEvent) {
  if (!touchTracking) return
  touchTracking = false
  const endY = e.changedTouches[0]?.clientY ?? touchStartY
  const dy = endY - touchStartY
  const wasDragging = isDragging.value
  isDragging.value = false
  dragOffsetY.value = 0
  if (!wasDragging) return
  if (dy < -55 && hasNext.value) {
    go(1)
  } else if (dy > 55 && hasPrev.value) {
    go(-1)
  }
}

function onKeydown(e: KeyboardEvent) {
  if (!props.modelValue || options.value?.open) return
  if (e.key === 'Escape') {
    close()
  } else if (e.key === 'ArrowDown' || e.key === 'ArrowRight' || e.key === 'j') {
    e.preventDefault()
    go(1)
  } else if (e.key === 'ArrowUp' || e.key === 'ArrowLeft' || e.key === 'k') {
    e.preventDefault()
    go(-1)
  } else if (e.key.toLowerCase() === 'm') {
    toggleMute()
  } else if (e.key === ' ' && !(e.target as Element)?.closest('button, a')) {
    if (playerRef.value) {
      e.preventDefault()
      playerRef.value.togglePlay()
    }
  }
}

function onVolumeChange(muted: boolean) {
  isMuted.value = muted
  localStorage.setItem(PREF_MUTE, muted ? '1' : '0')
}

function onRateChange(rate: number) {
  playbackRate.value = rate
  localStorage.setItem(PREF_RATE, String(rate))
}

function onPlayerError(message: string) {
  videoError.value = message || (currentItem.value?.videoUrl ? '视频加载失败，请检查网络/代理或打开原帖查看' : '未获取到视频播放地址')
}

watch(
  () => props.modelValue,
  (open) => {
    if (open) {
      currentIndex.value = Math.min(Math.max(0, props.startIndex ?? 0), Math.max(0, props.items.length - 1))
      videoError.value = currentItem.value?.videoUrl ? '' : '未获取到视频播放地址'
      document.body.style.overflow = 'hidden'
      window.addEventListener('keydown', onKeydown)
    } else {
      document.body.style.overflow = ''
      window.removeEventListener('keydown', onKeydown)
      videoError.value = ''
      playerRef.value?.pause()
    }
  }
)

watch(currentItem, (item) => {
  if (!props.modelValue) return
  if (!props.items.length) return close()
  videoError.value = item?.videoUrl ? '' : '未获取到视频播放地址'
  if (currentIndex.value >= props.items.length && props.items.length > 0) {
    currentIndex.value = props.items.length - 1
  }
})

onBeforeUnmount(() => {
  document.body.style.overflow = ''
  window.removeEventListener('keydown', onKeydown)
})
</script>

<template>
  <Teleport to="body">
    <div
      v-if="modelValue && currentItem"
      class="feed-overlay"
      role="dialog"
      aria-label="沉浸播放"
      @wheel="onWheel"
      @touchstart.passive="onTouchStart"
      @touchmove="onTouchMove"
      @touchend.passive="onTouchEnd"
      @touchcancel.passive="onTouchEnd"
    >
      <button type="button" class="feed-close" aria-label="关闭沉浸播放" title="关闭 (Esc)" @click="close">
        <AppIcon name="x" :size="22" />
      </button>

      <div class="feed-counter text-monospace">
        {{ currentIndex + 1 }} / {{ items.length }}
      </div>

      <!-- Center Video Stage -->
      <div
        class="feed-stage"
        :class="{ 'is-dragging': isDragging }"
        :style="dragOffsetY ? { transform: `translate3d(0, ${dragOffsetY}px, 0)` } : undefined"
      >
        <ModernVideoPlayer
          v-if="currentItem.videoUrl"
          ref="playerRef"
          :src="currentItem.videoUrl"
          :poster="currentItem.posterUrl"
          :muted="isMuted"
          :loop="isLoop"
          :playback-rate="playbackRate"
          :autoplay="true"
          :hotkey="false"
          :fullscreen-web="false"
          :flip="false"
          preload="auto"
          @volume-change="onVolumeChange"
          @rate-change="onRateChange"
          @canplay="videoError = ''"
          @error="onPlayerError"
        />
        <div v-if="videoError" class="feed-error">
          <AppIcon name="alert-circle" :size="22" />
          <span>{{ videoError }}</span>
        </div>

        <!-- Hidden preload for next slide -->
        <video
          v-if="nextItem?.videoUrl"
          :key="nextItem.id"
          :src="nextItem.videoUrl"
          preload="metadata"
          muted
          class="feed-preload"
          aria-hidden="true"
        />

        <!-- Keep the caption clear of the player controls. -->
        <div class="feed-caption">
          <div class="feed-author-line">
            <a
              v-if="safeAuthorUrl"
              :href="safeAuthorUrl"
              target="_blank"
              rel="noopener noreferrer"
              class="feed-author-link"
            >@{{ currentItem.tweetAccount || currentItem.id }}</a>
            <span v-else class="feed-author-link">@{{ currentItem.tweetAccount || currentItem.id }}</span>
            <span v-if="fmtRelativeTime(currentItem.postedAt)" class="feed-time">
              · {{ fmtRelativeTime(currentItem.postedAt) }}
            </span>
            <span v-if="currentItem.pv != null" class="feed-time">
              · {{ fmtCount(currentItem.pv) }} 播放
            </span>
            <span v-if="fmtDuration(currentItem.duration)" class="feed-dur">
              {{ fmtDuration(currentItem.duration) }}
            </span>
          </div>
          <div class="feed-title">{{ currentItem.title }}</div>
        </div>
      </div>

      <div class="feed-rail" aria-label="视频信息与操作">
        <button
          v-if="showAuthorActions && currentItem.tweetAccount"
          type="button"
          class="rail-avatar"
          :aria-label="currentItem.authorRelation === 'follow' ? '取消关注作者' : '关注作者'"
          :aria-pressed="currentItem.authorRelation === 'follow'"
          @click="emit('set-author', currentItem, currentItem.authorRelation === 'follow' ? 'none' : 'follow')"
        >
          {{ Array.from(currentItem.tweetAccount)[0]?.toUpperCase() }}
          <span><AppIcon :name="currentItem.authorRelation === 'follow' ? 'check' : 'plus'" :size="16" :stroke-width="3" /></span>
        </button>
        <div v-if="currentItem.favoriteCount != null" class="rail-act" :aria-label="`点赞 ${currentItem.favoriteCount}`">
          <AppIcon name="heart" :size="36" />
          {{ fmtCount(currentItem.favoriteCount) }}
        </div>
        <div v-if="currentItem.commentCount != null" class="rail-act" :aria-label="`评论 ${currentItem.commentCount}`">
          <AppIcon name="message" :size="35" />
          {{ fmtCount(currentItem.commentCount) }}
        </div>
        <button
          v-if="showDownload"
          type="button"
          class="rail-act"
          :class="{ 'is-downloaded': currentItem.downloaded }"
          :disabled="currentItem.downloaded || downloadingId === currentItem.id"
          @click="emit('download', currentItem)"
        >
          <AppIcon v-if="downloadingId === currentItem.id" name="loader" :size="32" class="spin" />
          <AppIcon v-else-if="currentItem.downloaded" name="check-circle" :size="32" />
          <AppIcon v-else name="download" :size="32" filled />
          {{ currentItem.downloaded ? '已下载' : '下载' }}
        </button>
        <button v-if="showCaptureCover" type="button" class="rail-act" :disabled="capturingCover" @click="captureCurrent">
          <AppIcon name="camera" :size="32" />截封面
        </button>
        <a v-if="safeTweetUrl" :href="safeTweetUrl" target="_blank" rel="noopener noreferrer" class="rail-act">
          <AppIcon name="share" :size="34" />原帖
        </a>
        <button type="button" class="rail-act" aria-haspopup="dialog" @click="options?.showModal()">
          <AppIcon name="more" :size="32" />更多
        </button>
      </div>

      <dialog ref="options" class="feed-options" aria-label="更多操作" @click.self="options?.close()">
        <div class="option-list">
          <button type="button" @click="cycleSpeed">
            <strong>{{ playbackRate }}x</strong>倍速
          </button>
          <button type="button" :aria-pressed="isMuted" @click="toggleMute">
            <AppIcon :name="isMuted ? 'volume-mute' : 'volume'" :size="24" />{{ isMuted ? '取消静音' : '静音' }}
          </button>
          <button type="button" :aria-pressed="isLoop" @click="toggleLoop">
            <AppIcon name="repeat" :size="24" />{{ isLoop ? '取消循环' : '循环' }}
          </button>
          <button v-if="showIgnore" type="button" @click="options?.close(); emit('ignore', currentItem)">
            <AppIcon name="x" :size="24" />不感兴趣
          </button>
          <button
            v-if="showAuthorActions && currentItem.tweetAccount"
            type="button"
            @click="options?.close(); emit('set-author', currentItem, currentItem.authorRelation === 'block' ? 'none' : 'block')"
          >
            <AppIcon name="ban" :size="24" />{{ currentItem.authorRelation === 'block' ? '取消屏蔽' : '屏蔽作者' }}
          </button>
        </div>
        <button type="button" class="options-close" @click="options?.close()">关闭</button>
      </dialog>

      <!-- Prev / Next floating buttons -->
      <div class="feed-nav">
        <button type="button" class="nav-circle" :disabled="!hasPrev" title="上一条 (↑)" @click="go(-1)">
          <AppIcon name="chevron-up" :size="22" />
        </button>
        <button type="button" class="nav-circle" :disabled="!hasNext" title="下一条 (↓)" @click="go(1)">
          <AppIcon name="chevron-down" :size="22" />
        </button>
      </div>
    </div>
  </Teleport>
</template>

<style scoped>
.feed-overlay {
  position: fixed;
  inset: 0;
  z-index: 2500;
  height: 100vh;
  height: 100dvh;
  background: #090a0e;
  display: flex;
  align-items: center;
  justify-content: center;
  overscroll-behavior: contain;
}

.feed-close {
  position: fixed;
  top: calc(16px + env(safe-area-inset-top, 0px));
  left: 16px;
  z-index: 10;
  width: 42px;
  height: 42px;
  border-radius: 50%;
  border: none;
  background: rgba(255, 255, 255, 0.14);
  color: #fff;
  display: inline-flex;
  align-items: center;
  justify-content: center;
  cursor: pointer;
}
.feed-close:hover {
  background: rgba(255, 255, 255, 0.24);
}

.feed-counter {
  position: fixed;
  top: calc(26px + env(safe-area-inset-top, 0px));
  left: 72px;
  z-index: 10;
  font-size: 13px;
  color: rgba(255, 255, 255, 0.85);
  text-shadow: 0 1px 3px black;
}

.feed-stage {
  position: relative;
  /* Contain Artplayer’s z-indexes below the close button and action rail. */
  isolation: isolate;
  width: min(calc(100vw - 152px), 1440px);
  height: calc(100vh - 32px);
  height: calc(100dvh - 32px);
  border-radius: var(--dy-radius-lg);
  overflow: hidden;
  background: #000;
  display: flex;
  align-items: center;
  justify-content: center;
  transition: transform 0.22s ease;
  touch-action: pan-x;
}
.feed-stage.is-dragging {
  transition: none;
}
.feed-error {
  position: absolute;
  inset: 0;
  z-index: 70;
  display: flex;
  flex-direction: column;
  align-items: center;
  justify-content: center;
  gap: 8px;
  padding: 24px;
  background: rgba(12, 14, 22, 0.9);
  color: rgba(255, 255, 255, 0.78);
  font-size: 13.5px;
  text-align: center;
}
.feed-preload {
  position: absolute;
  width: 0;
  height: 0;
  opacity: 0;
  pointer-events: none;
}

.feed-stage::after {
  content: '';
  z-index: 11;
  position: absolute;
  inset: 0;
  pointer-events: none;
  background: linear-gradient(to top, rgba(0, 0, 0, .56), transparent 30%);
}
.feed-caption {
  position: absolute;
  left: 18px;
  right: 88px;
  bottom: 72px;
  z-index: 15;
  pointer-events: none;
  text-shadow: 0 1px 6px rgba(0, 0, 0, 0.85);
}
.feed-author-line {
  display: flex;
  align-items: center;
  gap: 6px;
  margin-bottom: 8px;
  flex-wrap: wrap;
}
.feed-author-link {
  max-width: 100%;
  overflow: hidden;
  white-space: nowrap;
  text-overflow: ellipsis;
  font-size: 18px;
  font-weight: 600;
  color: #fff;
  text-decoration: none;
  pointer-events: auto;
}
.feed-author-link:hover {
  text-decoration: underline;
}
.feed-time {
  font-size: 13px;
  color: rgba(255, 255, 255, 0.72);
}
.feed-dur {
  font-size: 11px;
  padding: 1px 6px;
  border-radius: 4px;
  background: rgba(0, 0, 0, 0.55);
  color: rgba(255, 255, 255, 0.9);
}
.feed-title {
  overflow-wrap: anywhere;
  font-size: 16px;
  line-height: 1.45;
  color: rgba(255, 255, 255, 0.92);
  display: -webkit-box;
  -webkit-line-clamp: 2;
  -webkit-box-orient: vertical;
  overflow: hidden;
}

.feed-rail {
  position: fixed;
  right: max(88px, calc(50vw - 708px));
  bottom: 104px;
  z-index: 10;
  display: flex;
  flex-direction: column;
  align-items: center;
  gap: clamp(12px, 2.4vh, 24px);
  max-height: calc(100dvh - 158px);
  overflow-y: auto;
  overscroll-behavior: contain;
  scrollbar-width: none;
  padding: 4px;
}
.feed-rail button,
.feed-options button {
  padding: 0;
  background: none;
  border: 0;
  color: white;
  font-family: inherit;
  cursor: pointer;
}
.rail-act {
  width: 54px;
  color: white;
  display: flex;
  flex-direction: column;
  align-items: center;
  gap: 4px;
  font-size: 13px;
  font-weight: 600;
  line-height: 16px;
  text-decoration: none;
  text-shadow: 0 1px 3px rgba(0, 0, 0, .6);
}
.rail-act :deep(svg) {
  filter: drop-shadow(0 2px 3px rgba(0, 0, 0, .25));
  transition: transform .15s;
}
:is(a, button:enabled).rail-act:hover :deep(svg) { transform: scale(1.12); }
.rail-act:disabled { cursor: default; }
.rail-act.is-downloaded :deep(svg) { color: var(--dy-cyan); }
.feed-rail .rail-avatar {
  position: relative;
  width: 46px;
  height: 46px;
  margin-bottom: 10px;
  flex: none;
  background: var(--dy-surface-hover);
  border: 2px solid white;
  border-radius: 50%;
  font-weight: 600;
  font-size: 21px;
}
.rail-avatar span {
  position: absolute;
  bottom: -11px;
  left: 50%;
  transform: translateX(-50%);
  width: 21px;
  height: 21px;
  border-radius: 50%;
  display: grid;
  place-items: center;
  background: var(--dy-red);
}
.rail-avatar[aria-pressed="true"] span { color: var(--dy-red); background: white; }
.feed-options {
  width: min(360px, 100%);
  max-width: 100%;
  max-height: 85dvh;
  color: white;
  background: var(--dy-surface);
  padding: 0;
  border: none;
  border-radius: 16px;
  overscroll-behavior: contain;
}
.feed-options::backdrop { background: rgba(0, 0, 0, .48); }
.option-list {
  display: grid;
  grid-template-columns: repeat(3, 1fr);
  gap: 12px;
  padding: 18px;
}
.option-list button {
  display: grid;
  justify-items: center;
  align-content: center;
  gap: 8px;
  min-height: 76px;
  border-radius: 10px;
  background: var(--dy-fill);
  font-size: 13px;
}
.option-list button:hover { background: var(--dy-fill-hover); }
.option-list strong { font-size: 18px; line-height: 24px; }
.feed-options .options-close {
  width: 100%;
  font-size: 16px;
  line-height: 48px;
  border-top: 1px solid var(--dy-line);
}

.feed-nav {
  position: fixed;
  right: 20px;
  top: 50%;
  transform: translateY(-50%);
  z-index: 10;
  display: flex;
  flex-direction: column;
  gap: 12px;
}
.nav-circle {
  width: 40px;
  height: 40px;
  border-radius: 50%;
  border: none;
  background: rgba(255, 255, 255, 0.12);
  color: #fff;
  display: inline-flex;
  align-items: center;
  justify-content: center;
  cursor: pointer;
}
.nav-circle:hover:not(:disabled) {
  background: rgba(255, 255, 255, 0.24);
}
.nav-circle:disabled {
  opacity: 0.25;
  cursor: not-allowed;
}

@media (max-width: 760px) {
  .feed-stage {
    width: 100vw;
    height: 100vh;
    height: 100dvh;
    border-radius: 0;
  }
  .feed-caption {
    left: 14px;
    right: 72px;
    bottom: calc(82px + env(safe-area-inset-bottom, 0px));
  }
  .feed-rail {
    right: 2px;
    bottom: calc(80px + env(safe-area-inset-bottom, 0px));
    max-height: calc(100dvh - 168px - env(safe-area-inset-top, 0px) - env(safe-area-inset-bottom, 0px));
    gap: clamp(12px, 2.5dvh, 24px);
  }
  .feed-options {
    margin: auto 0 0;
    width: 100%;
    border-radius: 16px 16px 0 0;
    padding-bottom: env(safe-area-inset-bottom, 0px);
  }
  .feed-close {
    background: transparent;
    filter: drop-shadow(0 1px 3px rgba(0, 0, 0, .5));
    left: 4px;
    top: calc(8px + env(safe-area-inset-top, 0px));
  }
  .feed-counter { left: 50px; top: calc(20px + env(safe-area-inset-top, 0px)); }
  .feed-title { font-size: 15px; }
  .feed-time { font-size: 12px; }
  .feed-dur { display: none; }
  .feed-nav {
    display: none;
  }
}
</style>
