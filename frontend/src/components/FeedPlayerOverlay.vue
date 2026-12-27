<script setup lang="ts">
import { computed, nextTick, onBeforeUnmount, ref, watch } from 'vue'
import { ElMessage } from 'element-plus'
import type { AuthorRelation } from '@/api'
import { fmtCount, fmtDuration, fmtRelativeTime, safeHttpUrl } from '@/utils/format'
import AppIcon from '@/components/AppIcon.vue'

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
const videoEl = ref<HTMLVideoElement | null>(null)
const isMuted = ref(localStorage.getItem(PREF_MUTE) === '1')
const isLoop = ref(localStorage.getItem(PREF_LOOP) !== '0')
const playbackRate = ref(Number(localStorage.getItem(PREF_RATE)) || 1)
let wheelLock = false

const currentItem = computed(() => props.items[currentIndex.value] || null)
const nextItem = computed(() => props.items[currentIndex.value + 1] || null)
const hasPrev = computed(() => currentIndex.value > 0)
const hasNext = computed(() => currentIndex.value < props.items.length - 1)
const safeTweetUrl = computed(() => safeHttpUrl(currentItem.value?.tweetUrl))
const safeAuthorUrl = computed(() => safeHttpUrl(currentItem.value?.authorUrl))

function applyPrefs() {
  const el = videoEl.value
  if (!el) return
  el.muted = isMuted.value
  el.loop = isLoop.value
  el.playbackRate = playbackRate.value
}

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
  applyPrefs()
}

function toggleLoop() {
  isLoop.value = !isLoop.value
  localStorage.setItem(PREF_LOOP, isLoop.value ? '1' : '0')
  applyPrefs()
}

function cycleSpeed() {
  const idx = SPEEDS.indexOf(playbackRate.value)
  playbackRate.value = SPEEDS[(idx + 1) % SPEEDS.length]
  localStorage.setItem(PREF_RATE, String(playbackRate.value))
  applyPrefs()
}

function captureCurrent() {
  const el = videoEl.value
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
    if (videoEl.value) {
      e.preventDefault()
      if (videoEl.value.paused) videoEl.value.play().catch(() => {})
      else videoEl.value.pause()
    }
  }
}

watch(
  () => props.modelValue,
  async (open) => {
    if (open) {
      currentIndex.value = Math.min(Math.max(0, props.startIndex ?? 0), Math.max(0, props.items.length - 1))
      document.body.style.overflow = 'hidden'
      window.addEventListener('keydown', onKeydown)
      await nextTick()
      applyPrefs()
      videoEl.value?.play().catch(() => {})
    } else {
      document.body.style.overflow = ''
      window.removeEventListener('keydown', onKeydown)
      if (videoEl.value) {
        videoEl.value.pause()
        videoEl.value.src = ''
      }
    }
  }
)

watch(currentItem, async () => {
  if (!props.modelValue) return
  if (currentIndex.value >= props.items.length && props.items.length > 0) {
    currentIndex.value = props.items.length - 1
  }
  await nextTick()
  if (videoEl.value) {
    videoEl.value.load()
    applyPrefs()
    videoEl.value.play().catch(() => {})
  }
})

onBeforeUnmount(() => {
  document.body.style.overflow = ''
  window.removeEventListener('keydown', onKeydown)
})
</script>

<template>
  <Teleport to="body">
    <div v-if="modelValue && currentItem" class="feed-overlay" @wheel.prevent="onWheel">
      <button type="button" class="feed-close" title="关闭 (Esc)" @click="close">
        <AppIcon name="x" :size="22" />
      </button>

      <div class="feed-counter text-monospace">
        {{ currentIndex + 1 }} / {{ items.length }}
      </div>

      <!-- Center Video Stage -->
      <div class="feed-stage">
        <video
          ref="videoEl"
          controls
          playsinline
          crossorigin="anonymous"
          preload="auto"
          :poster="currentItem.posterUrl"
          :src="currentItem.videoUrl"
          :muted="isMuted"
          :loop="isLoop"
          class="feed-video"
          @loadedmetadata="applyPrefs"
        />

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
  background: #0d0e14;
  display: flex;
  align-items: center;
  justify-content: center;
}

.feed-close {
  position: fixed;
  top: 20px;
  left: 20px;
  z-index: 10;
  width: 42px;
  height: 42px;
  border-radius: 50%;
  border: none;
  background: rgba(255, 255, 255, 0.12);
  color: #fff;
  display: inline-flex;
  align-items: center;
  justify-content: center;
  cursor: pointer;
}
.feed-close:hover {
  background: rgba(255, 255, 255, 0.22);
}

.feed-counter {
  position: fixed;
  top: 26px;
  left: 76px;
  z-index: 10;
  font-size: 13px;
  color: rgba(255, 255, 255, 0.65);
}

.feed-stage {
  position: relative;
  width: min(82vw, 1120px);
  height: 92vh;
  border-radius: 14px;
  overflow: hidden;
  background: #000;
  display: flex;
  align-items: center;
  justify-content: center;
}
.feed-video {
  width: 100%;
  height: 100%;
  object-fit: contain;
  background: #000;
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
  bottom: 56px;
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
    border-radius: 0;
  }
  .feed-rail {
    right: 10px;
    bottom: 84px;
    top: auto;
    transform: none;
    max-height: 62vh;
  }
  .feed-nav {
    display: none;
  }
}
</style>
