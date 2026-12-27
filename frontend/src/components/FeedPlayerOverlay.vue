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
  if (!props.modelValue || wheelLock || Math.abs(e.deltaY) < 24) return
  wheelLock = true
  go(e.deltaY > 0 ? 1 : -1)
  window.setTimeout(() => {
    wheelLock = false
  }, 360)
}

function onTouchStart(e: TouchEvent) {
  if (!props.modelValue || e.touches.length !== 1) return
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
  if (!props.modelValue) return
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
  } else if (e.key === ' ') {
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
      @wheel.prevent="onWheel"
      @touchstart.passive="onTouchStart"
      @touchmove="onTouchMove"
      @touchend.passive="onTouchEnd"
      @touchcancel.passive="onTouchEnd"
    >
      <button type="button" class="feed-close" title="关闭 (Esc)" @click="close">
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

        <!-- Bottom-left authentic Douyin info caption -->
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
            <span v-if="fmtDuration(currentItem.duration)" class="feed-dur text-monospace">
              {{ fmtDuration(currentItem.duration) }}
            </span>
          </div>
          <div class="feed-title">{{ currentItem.title }}</div>
        </div>
      </div>

      <!-- Right-side Douyin vertical action rail -->
      <div class="feed-rail">
        <button
          v-if="currentItem.tweetAccount"
          type="button"
          class="rail-act"
          :class="{ 'is-red': currentItem.authorRelation === 'follow' }"
          :title="currentItem.authorRelation === 'follow' ? '已关注' : '关注作者'"
          @click="emit('set-author', currentItem, currentItem.authorRelation === 'follow' ? 'none' : 'follow')"
        >
          <span class="rail-circle">
            <AppIcon :name="currentItem.authorRelation === 'follow' ? 'user-check' : 'user-plus'" :size="20" />
          </span>
          <span>{{ currentItem.authorRelation === 'follow' ? '已关注' : '关注' }}</span>
        </button>

        <div v-if="currentItem.favoriteCount != null" class="rail-act is-static">
          <span class="rail-circle"><AppIcon name="heart-outline" :size="22" /></span>
          <span>{{ fmtCount(currentItem.favoriteCount) }}</span>
        </div>

        <div v-if="currentItem.pv != null" class="rail-act is-static">
          <span class="rail-circle"><AppIcon name="eye" :size="20" /></span>
          <span>{{ fmtCount(currentItem.pv) }}</span>
        </div>

        <div v-if="currentItem.commentCount != null && currentItem.commentCount > 0" class="rail-act is-static">
          <span class="rail-circle"><AppIcon name="message" :size="20" /></span>
          <span>{{ fmtCount(currentItem.commentCount) }}</span>
        </div>

        <button
          v-if="showDownload"
          type="button"
          class="rail-act"
          :class="{ 'is-red': !currentItem.downloaded, 'is-ok': currentItem.downloaded }"
          :disabled="currentItem.downloaded || downloadingId === currentItem.id"
          @click="emit('download', currentItem)"
        >
          <span class="rail-circle">
            <AppIcon v-if="downloadingId === currentItem.id" name="loader" :size="20" class="spin" />
            <AppIcon v-else-if="currentItem.downloaded" name="check" :size="20" />
            <AppIcon v-else name="download" :size="20" />
          </span>
          <span>{{ currentItem.downloaded ? '已下载' : '下载' }}</span>
        </button>

        <button v-if="showCaptureCover" type="button" class="rail-act" :disabled="capturingCover" @click="captureCurrent">
          <span class="rail-circle"><AppIcon name="camera" :size="20" /></span>
          <span>截封面</span>
        </button>

        <a v-if="safeTweetUrl" :href="safeTweetUrl" target="_blank" rel="noopener noreferrer" class="rail-act">
          <span class="rail-circle"><AppIcon name="external" :size="19" /></span>
          <span>原帖</span>
        </a>

        <button v-if="showIgnore" type="button" class="rail-act" title="不感兴趣" @click="emit('ignore', currentItem)">
          <span class="rail-circle"><AppIcon name="x" :size="18" /></span>
          <span>忽略</span>
        </button>

        <button
          v-if="currentItem.tweetAccount"
          type="button"
          class="rail-act"
          title="屏蔽作者"
          @click="emit('set-author', currentItem, currentItem.authorRelation === 'block' ? 'none' : 'block')"
        >
          <span class="rail-circle"><AppIcon name="ban" :size="18" /></span>
          <span>{{ currentItem.authorRelation === 'block' ? '已屏蔽' : '屏蔽' }}</span>
        </button>

        <button type="button" class="rail-act" @click="cycleSpeed">
          <span class="rail-circle text-monospace speed-txt">{{ playbackRate }}x</span>
          <span>倍速</span>
        </button>

        <button type="button" class="rail-act" :class="{ 'is-on': !isMuted }" @click="toggleMute">
          <span class="rail-circle"><AppIcon :name="isMuted ? 'volume-mute' : 'volume'" :size="19" /></span>
          <span>{{ isMuted ? '静音' : '声音' }}</span>
        </button>

        <button type="button" class="rail-act" :class="{ 'is-on': isLoop }" @click="toggleLoop">
          <span class="rail-circle"><AppIcon name="repeat" :size="18" /></span>
          <span>循环</span>
        </button>
      </div>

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
  background: #0d0e14;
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
  color: rgba(255, 255, 255, 0.72);
}

.feed-stage {
  position: relative;
  width: min(82vw, 1120px);
  height: 92vh;
  height: 92dvh;
  border-radius: 14px;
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
  z-index: 20;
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

.feed-caption {
  position: absolute;
  left: 18px;
  right: 84px;
  bottom: 72px;
  z-index: 15;
  pointer-events: none;
  text-shadow: 0 1px 6px rgba(0, 0, 0, 0.85);
}
.feed-author-line {
  display: flex;
  align-items: center;
  gap: 6px;
  margin-bottom: 6px;
}
.feed-author-link {
  font-size: 16px;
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
  font-size: 14px;
  line-height: 1.45;
  color: rgba(255, 255, 255, 0.92);
  display: -webkit-box;
  -webkit-line-clamp: 2;
  -webkit-box-orient: vertical;
  overflow: hidden;
}

/* Right vertical action rail */
.feed-rail {
  position: fixed;
  right: 76px;
  top: 50%;
  transform: translateY(-50%);
  z-index: 10;
  display: flex;
  flex-direction: column;
  align-items: center;
  gap: 10px;
  max-height: 92vh;
  overflow-y: auto;
  scrollbar-width: none;
}
.feed-rail::-webkit-scrollbar {
  display: none;
}

.rail-act {
  border: none;
  background: transparent;
  color: rgba(255, 255, 255, 0.88);
  font-family: inherit;
  font-size: 11px;
  display: flex;
  flex-direction: column;
  align-items: center;
  gap: 3px;
  cursor: pointer;
  text-decoration: none;
}
.rail-act.is-static {
  cursor: default;
}
.rail-act:disabled {
  opacity: 0.6;
  cursor: not-allowed;
}
.rail-circle {
  width: 40px;
  height: 40px;
  border-radius: 50%;
  background: rgba(255, 255, 255, 0.12);
  display: inline-flex;
  align-items: center;
  justify-content: center;
}
.rail-act:not(.is-static):hover .rail-circle {
  background: rgba(255, 255, 255, 0.22);
}
.rail-act.is-red .rail-circle {
  background: var(--dy-red);
  color: #fff;
}
.rail-act.is-ok .rail-circle {
  background: rgba(0, 196, 140, 0.8);
  color: #fff;
}
.rail-act.is-on .rail-circle {
  background: rgba(255, 255, 255, 0.24);
}
.speed-txt {
  font-size: 12px;
  font-weight: 600;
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
    right: 10px;
    bottom: calc(88px + env(safe-area-inset-bottom, 0px));
    top: auto;
    transform: none;
    max-height: calc(100dvh - 168px - env(safe-area-inset-top, 0px) - env(safe-area-inset-bottom, 0px));
    gap: 6px;
  }
  .rail-circle {
    width: 34px;
    height: 34px;
  }
  .feed-nav {
    display: none;
  }
}
</style>
