<script setup lang="ts">
import { computed, nextTick, onBeforeUnmount, ref, shallowRef, watch } from 'vue'
import AppIcon from '@/components/AppIcon.vue'
import ProgressRing from '@/components/common/ProgressRing.vue'
import PlayerControls from '@/components/player/PlayerControls.vue'
import PlayerProgress from '@/components/player/PlayerProgress.vue'
import type { FeedItem, SlideAction } from '@/components/player/types'
import { usePlayerPrefs } from '@/composables/usePlayerPrefs'
import { fmtClock, fmtCount, fmtRelativeTime, safeHttpUrl } from '@/utils/format'
import { containBox } from '@/utils/motion'

const props = defineProps<{
  item: FeedItem
  active: boolean
  /** 相邻条目要等当前视频能播了再加载，避免抢带宽 */
  load: boolean
  liked: boolean
  sent: boolean
  /** 长按加速中 */
  boosting: boolean
  fullscreen: boolean
}>()
const emit = defineEmits<{
  (e: 'ready'): void
  (e: 'ended'): void
  (e: 'tap', event: MouseEvent): void
  (e: 'paused-change', paused: boolean): void
  (e: 'action', name: SlideAction): void
}>()

const prefs = usePlayerPrefs()
const root = ref<HTMLElement | null>(null)
const video = ref<HTMLVideoElement | null>(null)
const caption = ref<HTMLElement | null>(null)

// 播放中途下载完成会让地址列表变化，固定住初始值，避免视频从头重载
const urls = shallowRef(props.item.videoUrls)
const sourceIndex = ref(0)
const posterIndex = ref(0)
const shouldLoad = ref(props.load)
const started = ref(false)
const paused = ref(true)
const waiting = ref(false)
const failed = ref(false)
/** 浏览器不允许有声自动播放时临时静音，不改用户的静音偏好 */
const forcedMute = ref(false)
const fills = ref(false)
const time = ref(0)
const mediaDuration = ref(0)
const scrubTime = ref<number | null>(null)
const expanded = ref(false)
const clamped = ref(false)

const src = computed(() => (shouldLoad.value && !failed.value ? urls.value[sourceIndex.value] : undefined))
const poster = computed(() => props.item.posterUrls[posterIndex.value] || '')
const duration = computed(() => mediaDuration.value || props.item.duration || 0)
const handle = computed(() => props.item.tweetAccount || '')
const tweetUrl = computed(() => safeHttpUrl(props.item.tweetUrl))
const authorUrl = computed(() => safeHttpUrl(props.item.authorUrl))
const ago = computed(() => fmtRelativeTime(props.item.postedAt))
const likeLabel = computed(() => {
  if (props.item.favoriteCount == null) return props.liked ? '已赞' : '点赞'
  const count = fmtCount(props.item.favoriteCount + (props.liked ? 1 : 0))
  return props.item.likesEstimated ? `≈${count}` : count
})

watch(
  () => props.load,
  (load) => {
    if (load) shouldLoad.value = true
  }
)

watch(
  () => [prefs.muted, prefs.volume, prefs.rate, prefs.autoNext, props.boosting, forcedMute.value, video.value],
  applyPrefs,
  { flush: 'post' }
)

function applyPrefs() {
  const el = video.value
  if (!el) return
  const rate = props.boosting && props.active ? Math.max(2, prefs.rate) : prefs.rate
  el.muted = prefs.muted || forcedMute.value
  el.volume = prefs.volume
  el.loop = !prefs.autoNext
  el.defaultPlaybackRate = rate
  el.playbackRate = rate
}

async function play() {
  const el = video.value
  if (!el || failed.value) return
  try {
    await el.play()
  } catch (error) {
    if ((error as DOMException).name !== 'NotAllowedError' || el.muted || !props.active) return
    forcedMute.value = true
    el.muted = true
    el.play().catch(() => {})
  }
}

function toggle() {
  if (video.value?.paused) play()
  else video.value?.pause()
}

function seek(to: number) {
  const el = video.value
  if (!el || !duration.value) return
  const target = Math.min(Math.max(0, to), Math.max(0, duration.value - 0.05))
  el.currentTime = target
  time.value = target
}

watch(
  () => props.active,
  (active) => {
    const el = video.value
    if (active) {
      shouldLoad.value = true
      nextTick(() => {
        play()
        measure()
      })
    } else if (el) {
      el.pause()
      if (el.currentTime > 0) el.currentTime = 0
      expanded.value = false
      scrubTime.value = null
      if (document.pictureInPictureElement === el) document.exitPictureInPicture().catch(() => {})
    }
  },
  { immediate: true }
)

watch(paused, (value) => {
  if (props.active) emit('paused-change', value)
})

function onMetadata() {
  const el = video.value
  if (!el) return
  if (Number.isFinite(el.duration)) mediaDuration.value = el.duration
  applyPrefs()
  // 比例与屏幕相近时铺满，手机上才有沉浸感；差得多就完整显示
  const box = root.value?.getBoundingClientRect()
  if (box && el.videoWidth && el.videoHeight) {
    const fit = el.videoWidth / el.videoHeight / (box.width / box.height)
    fills.value = box.width <= 760 && fit > 0.8 && fit < 1.28
  }
}

function onCanPlay() {
  waiting.value = false
  emit('ready')
  if (props.active && video.value?.paused && !started.value) play()
}

function onPlaying() {
  started.value = true
  paused.value = false
  waiting.value = false
}

function onError() {
  if (!shouldLoad.value || failed.value) return
  waiting.value = false
  if (sourceIndex.value < urls.value.length - 1) {
    sourceIndex.value += 1
    started.value = false
    if (props.active) nextTick(play)
  } else {
    failed.value = true
    emit('ready')
  }
}

function retry() {
  urls.value = props.item.videoUrls
  failed.value = false
  started.value = false
  sourceIndex.value = 0
  nextTick(play)
}

function unmute() {
  forcedMute.value = false
  prefs.muted = false
  if (prefs.volume === 0) prefs.volume = 0.6
}

async function togglePip() {
  try {
    if (document.pictureInPictureElement) await document.exitPictureInPicture()
    else await video.value?.requestPictureInPicture()
  } catch {
    // 视频尚未就绪或浏览器拒绝
  }
}

function measure() {
  const el = caption.value
  clamped.value = Boolean(el && el.scrollHeight > el.clientHeight + 2)
}

/** 画面当前的位置与封面，供关闭时飞回卡片 */
function frame() {
  const box = root.value?.getBoundingClientRect()
  const img = root.value?.querySelector<HTMLImageElement>('.slide-poster')
  if (!box) return null
  const el = video.value
  const ratio = el?.videoWidth ? el.videoWidth / el.videoHeight : img?.naturalWidth ? img.naturalWidth / img.naturalHeight : 0
  if (!ratio) return null
  return { src: img?.currentSrc || poster.value, box: fills.value ? box : containBox(ratio, box) }
}

onBeforeUnmount(() => {
  const el = video.value
  if (!el) return
  // 断开未完成的下载并释放解码器，否则刷得越久占用越多
  el.pause()
  el.removeAttribute('src')
  el.load()
})

defineExpose({ toggle, play, seek, frame, time, duration, paused, video })
</script>

<template>
  <section
    ref="root"
    class="slide"
    :class="{ 'is-scrubbing': scrubTime !== null, 'is-filling': fills }"
    :inert="!active"
    :aria-label="item.title"
  >
    <img v-if="poster" class="slide-blur" :src="poster" alt="" referrerpolicy="no-referrer" aria-hidden="true" />
    <video
      ref="video"
      class="slide-video"
      :src="src"
      playsinline
      preload="auto"
      disableremoteplayback
      @loadedmetadata="onMetadata"
      @durationchange="onMetadata"
      @canplay="onCanPlay"
      @playing="onPlaying"
      @pause="paused = true"
      @waiting="waiting = true"
      @timeupdate="time = video?.currentTime ?? 0"
      @ended="emit('ended')"
      @error="onError"
    />
    <Transition name="fade">
      <img
        v-if="poster && !started"
        class="slide-poster"
        :src="poster"
        alt=""
        referrerpolicy="no-referrer"
        @error="posterIndex += 1"
      />
    </Transition>

    <div class="slide-tap" @click="emit('tap', $event)" />

    <Transition name="pause">
      <span v-if="active && paused && started && scrubTime === null && !waiting" class="slide-pause" aria-hidden="true">
        <AppIcon name="play-fill" :size="76" />
      </span>
    </Transition>

    <div v-if="failed" class="slide-error" role="alert">
      <AppIcon name="alert-circle" :size="34" />
      <strong>{{ item.videoUrls.length ? '视频加载失败' : '没有可播放的地址' }}</strong>
      <span>可能是网络或代理不通，也可能原视频已删除</span>
      <div>
        <button v-if="item.videoUrls.length" type="button" class="pill is-solid" @click="retry">重试</button>
        <a v-if="tweetUrl" class="pill" :href="tweetUrl" target="_blank" rel="noopener noreferrer">看原帖</a>
      </div>
    </div>

    <button v-if="forcedMute" type="button" class="slide-unmute pill is-solid" @click="unmute">
      <AppIcon name="volume-mute" :size="18" />点按开启声音
    </button>

    <div v-if="scrubTime !== null" class="slide-time" aria-hidden="true">
      {{ fmtClock(scrubTime) }}<i>/</i><span>{{ fmtClock(duration) }}</span>
    </div>

    <div class="slide-rail" aria-label="互动">
      <div v-if="handle" class="rail-author">
        <component
          :is="authorUrl ? 'a' : 'span'"
          class="rail-avatar"
          :href="authorUrl"
          :target="authorUrl ? '_blank' : undefined"
          :rel="authorUrl ? 'noopener noreferrer' : undefined"
          :aria-label="authorUrl ? `打开 @${handle} 的主页` : undefined"
        >{{ Array.from(handle)[0]?.toUpperCase() }}</component>
        <button
          type="button"
          class="rail-follow"
          :class="{ 'is-on': item.authorRelation === 'follow' }"
          :aria-pressed="item.authorRelation === 'follow'"
          :aria-label="item.authorRelation === 'follow' ? `取消关注 @${handle}` : `关注 @${handle}`"
          @click="emit('action', 'follow')"
        >
          <AppIcon :key="String(item.authorRelation)" :name="item.authorRelation === 'follow' ? 'check' : 'plus'" :size="14" :stroke-width="3.2" />
        </button>
      </div>

      <button
        v-if="item.phone"
        type="button"
        class="rail-btn rail-like"
        :class="{ 'is-on': liked }"
        :aria-pressed="liked"
        :aria-label="liked ? '取消点赞' : '点赞'"
        title="点赞 (Z)"
        @click="emit('action', 'like')"
      >
        <AppIcon :key="String(liked)" name="heart" :size="38" />
        <span>{{ likeLabel }}</span>
      </button>

      <a v-if="tweetUrl" class="rail-btn" :href="tweetUrl" target="_blank" rel="noopener noreferrer" aria-label="打开原帖查看评论">
        <AppIcon name="message" :size="36" />
        <span>{{ item.commentCount ? fmtCount(item.commentCount) : '原帖' }}</span>
      </a>
      <button v-else-if="item.canResolve" type="button" class="rail-btn" :disabled="item.resolving" @click="emit('action', 'resolve')">
        <AppIcon :name="item.resolving ? 'loader' : 'message'" :size="36" :class="{ spin: item.resolving }" />
        <span>{{ item.resolving ? '查询中' : '查原帖' }}</span>
      </button>

      <button
        v-if="item.download"
        type="button"
        class="rail-btn"
        :class="`is-${item.download.kind}`"
        :disabled="!['none', 'failed'].includes(item.download.kind)"
        title="下载到 NAS (D)"
        @click="emit('action', 'download')"
      >
        <ProgressRing v-if="item.download.kind === 'pending' || item.download.kind === 'running'" :progress="item.download.progress" :size="36">
          <AppIcon name="download" :size="17" :stroke-width="2.4" />
        </ProgressRing>
        <AppIcon v-else-if="item.download.kind === 'done'" name="check-circle" :size="36" />
        <AppIcon v-else name="download" :size="34" filled />
        <span>{{ item.download.label }}</span>
      </button>

      <button v-if="item.phone" type="button" class="rail-btn" :class="{ 'is-done': sent }" :disabled="sent" title="加入手机的「稍后再看」" @click="emit('action', 'send')">
        <AppIcon :key="String(sent)" :name="sent ? 'check-circle' : 'send-phone'" :size="34" />
        <span>{{ sent ? '已发送' : '发到手机' }}</span>
      </button>

      <button type="button" class="rail-btn" aria-haspopup="dialog" @click="emit('action', 'more')">
        <AppIcon name="more" :size="34" />
        <span>更多</span>
      </button>
    </div>

    <div class="slide-bottom">
      <div class="slide-caption">
        <div class="caption-who">
          <component
            :is="authorUrl ? 'a' : 'span'"
            class="caption-name"
            :href="authorUrl"
            :target="authorUrl ? '_blank' : undefined"
            :rel="authorUrl ? 'noopener noreferrer' : undefined"
          >{{ handle ? `@${handle}` : item.origin }}</component>
          <span v-if="ago">· {{ ago }}</span>
          <span v-if="item.pv != null">· {{ fmtCount(item.pv) }} 播放</span>
        </div>
        <div class="caption-line">
          <p ref="caption" class="caption-text" :class="{ 'is-open': expanded }">{{ item.title }}</p>
          <button v-if="clamped || expanded" type="button" class="caption-more" :aria-expanded="expanded" @click="expanded = !expanded">
            {{ expanded ? '收起' : '展开' }}
          </button>
        </div>
      </div>

      <div v-if="waiting && !failed" class="slide-loading" aria-hidden="true" />
      <PlayerProgress
        class="slide-progress"
        :class="{ 'is-hidden': waiting && scrubTime === null }"
        :video="video"
        :duration="duration"
        :time="time"
        :active="active"
        @seek="seek"
        @scrub="scrubTime = $event"
      />
      <PlayerControls
        class="slide-controls"
        :paused="paused"
        :time="scrubTime ?? time"
        :duration="duration"
        :fullscreen="fullscreen"
        @toggle="toggle"
        @next="emit('action', 'next')"
        @fullscreen="emit('action', 'fullscreen')"
        @pip="togglePip"
      />
    </div>
  </section>
</template>

<style scoped>
.slide {
  position: absolute;
  inset: 0;
  overflow: hidden;
  background: #000;
  color: #fff;
  will-change: transform;
}
.slide-blur {
  position: absolute;
  inset: -6%;
  width: 112%;
  height: 112%;
  object-fit: cover;
  filter: blur(48px) brightness(.42) saturate(1.2);
}
.slide-video, .slide-poster {
  position: absolute;
  inset: 0;
  width: 100%;
  height: 100%;
  object-fit: contain;
}
.is-filling :is(.slide-video, .slide-poster) { object-fit: cover; }
.slide-tap {
  position: absolute;
  inset: 0;
  /* 画面很亮时也能看清左上角的关闭按钮 */
  background: linear-gradient(rgba(0, 0, 0, .36), transparent 110px);
  cursor: pointer;
  -webkit-user-select: none;
  user-select: none;
  -webkit-touch-callout: none;
}

.slide-pause {
  position: absolute;
  top: 50%;
  left: 50%;
  margin: -38px 0 0 -38px;
  color: rgba(255, 255, 255, .55);
  filter: drop-shadow(0 4px 18px rgba(0, 0, 0, .35));
  pointer-events: none;
}
.pause-enter-active { transition: transform .22s var(--dy-ease), opacity .16s; }
.pause-leave-active { transition: transform .18s ease-in, opacity .16s; }
.pause-enter-from { transform: scale(1.8); opacity: 0; }
.pause-leave-to { transform: scale(1.4); opacity: 0; }

.pill {
  display: inline-flex;
  align-items: center;
  justify-content: center;
  gap: 6px;
  height: 38px;
  padding: 0 18px;
  border: 0;
  border-radius: 19px;
  background: rgba(255, 255, 255, .18);
  color: #fff;
  font-family: inherit;
  font-size: 14px;
  font-weight: 600;
  text-decoration: none;
  cursor: pointer;
}
.pill.is-solid { background: #fff; color: #000; }
.slide-unmute {
  position: absolute;
  top: calc(76px + var(--dy-safe-top));
  left: 50%;
  transform: translateX(-50%);
  animation: dy-rise .4s var(--dy-ease) .2s backwards;
}
.slide-error {
  position: absolute;
  top: 50%;
  left: 50%;
  display: grid;
  justify-items: center;
  gap: 8px;
  width: min(320px, 72vw);
  transform: translate(-50%, -50%);
  text-align: center;
  font-size: 13px;
  color: rgba(255, 255, 255, .72);
}
.slide-error strong { font-size: 17px; color: #fff; }
.slide-error div { display: flex; gap: 10px; margin-top: 10px; }

.slide-time {
  position: absolute;
  inset: auto 0 116px;
  text-align: center;
  font-size: 30px;
  font-weight: 700;
  font-variant-numeric: tabular-nums;
  text-shadow: 0 2px 12px rgba(0, 0, 0, .6);
  pointer-events: none;
}
.slide-time i { margin: 0 10px; font-style: normal; opacity: .5; }
.slide-time span { opacity: .6; }

/* ---- 右侧操作栏 ---- */
.slide-rail {
  position: absolute;
  right: 84px;
  bottom: 92px;
  display: flex;
  flex-direction: column;
  align-items: center;
  gap: clamp(8px, 2vh, 18px);
  transition: opacity .2s;
}
.rail-author { position: relative; margin-bottom: 14px; }
.rail-avatar {
  display: grid;
  place-items: center;
  width: 50px;
  height: 50px;
  border: 2px solid #fff;
  border-radius: 50%;
  background: linear-gradient(140deg, #3b3b44, #16161a);
  color: #fff;
  font-size: 21px;
  font-weight: 700;
  text-decoration: none;
  transition: transform .24s var(--dy-ease);
}
a.rail-avatar:hover { transform: scale(1.07); }
.rail-follow {
  position: absolute;
  left: 50%;
  bottom: -11px;
  display: grid;
  place-items: center;
  width: 24px;
  height: 24px;
  margin-left: -12px;
  padding: 0;
  border: 0;
  border-radius: 50%;
  background: var(--dy-red);
  color: #fff;
  cursor: pointer;
  transition: background-color .2s, color .2s;
}
.rail-follow::before { content: ''; position: absolute; inset: -6px -12px -10px; }
.rail-follow svg { animation: dy-pop .4s var(--dy-ease); }
.rail-follow.is-on { background: #fff; color: var(--dy-red); }
.rail-btn {
  display: flex;
  flex-direction: column;
  align-items: center;
  gap: 3px;
  min-width: 56px;
  padding: 2px 0;
  border: 0;
  background: none;
  color: #fff;
  font-family: inherit;
  font-size: 12.5px;
  font-weight: 600;
  line-height: 17px;
  text-decoration: none;
  text-shadow: 0 1px 4px rgba(0, 0, 0, .6);
  cursor: pointer;
}
.rail-btn:disabled { cursor: default; }
.rail-btn :deep(svg) { filter: drop-shadow(0 2px 5px rgba(0, 0, 0, .35)); transition: transform .24s var(--dy-ease); }
.rail-btn:not(:disabled):hover > :deep(svg) { transform: scale(1.12); }
.rail-btn:not(:disabled):active > :deep(svg) { transform: scale(.86); }
.rail-btn.is-done > :deep(svg) { color: var(--dy-cyan); animation: dy-pop .4s var(--dy-ease); }
.rail-btn.is-failed { color: var(--dy-gold); }
.rail-like { position: relative; }
.rail-like > :deep(svg) { transition: color .16s, transform .24s var(--dy-ease); }
.rail-like.is-on > :deep(svg) { color: var(--dy-red); animation: like-in .5s var(--dy-ease); }
.rail-like::before {
  content: '';
  position: absolute;
  top: 2px;
  left: 50%;
  width: 38px;
  height: 38px;
  margin-left: -19px;
  border-radius: 50%;
  border: 2px solid var(--dy-red);
  opacity: 0;
}
.rail-like.is-on::before { animation: like-ring .5s var(--dy-ease); }
@keyframes like-in {
  0% { transform: scale(.2); }
  45% { transform: scale(1.3); }
  70% { transform: scale(.92); }
}
@keyframes like-ring { from { opacity: .9; transform: scale(.4); } to { opacity: 0; transform: scale(1.7); } }

/* ---- 底部信息 ---- */
.slide-bottom {
  position: absolute;
  inset: auto 0 0;
  padding-top: 90px;
  background: linear-gradient(transparent, rgba(0, 0, 0, .3) 40%, rgba(0, 0, 0, .74));
  pointer-events: none;
}
.slide-bottom > * { pointer-events: auto; }
.slide-caption {
  width: fit-content;
  max-width: min(620px, calc(100% - 200px));
  margin: 0 0 8px 24px;
  text-shadow: 0 1px 6px rgba(0, 0, 0, .7);
  transition: opacity .2s;
}
.caption-who { display: flex; flex-wrap: wrap; align-items: baseline; gap: 2px 6px; font-size: 13px; color: rgba(255, 255, 255, .78); }
.caption-name { font-size: 18px; font-weight: 700; color: #fff; text-decoration: none; overflow-wrap: anywhere; }
a.caption-name:hover { text-decoration: underline; }
.caption-line { display: flex; align-items: flex-end; gap: 6px; }
.caption-text {
  margin: 5px 0 0;
  font-size: 15px;
  line-height: 22px;
  overflow-wrap: anywhere;
  display: -webkit-box;
  -webkit-box-orient: vertical;
  -webkit-line-clamp: 2;
  overflow: hidden;
}
.caption-text.is-open { display: block; max-height: 34vh; overflow-y: auto; }
.caption-more {
  flex-shrink: 0;
  padding: 2px 4px;
  border: 0;
  background: none;
  color: #fff;
  font-family: inherit;
  font-size: 14px;
  font-weight: 700;
  line-height: 20px;
  text-shadow: inherit;
  cursor: pointer;
}
.slide-progress { margin: 0 20px; transition: opacity .2s; }
.slide-progress.is-hidden { opacity: 0; }
.slide-controls { transition: opacity .3s, transform .3s var(--dy-ease); }

/* 缓冲时细线从中间向两侧扫开，和 App 一致 */
.slide-loading {
  position: absolute;
  left: 20px;
  right: 20px;
  bottom: 64px;
  height: 2px;
  background: #fff;
  animation: feed-loading .9s ease-in-out infinite;
}
@keyframes feed-loading {
  from { transform: scaleX(0); opacity: .9; }
  70% { opacity: .7; }
  to { transform: scaleX(1); opacity: 0; }
}

.is-scrubbing :is(.slide-rail, .slide-caption) { opacity: 0; pointer-events: none; }

@media (max-width: 760px), (hover: none) {
  .slide-controls { display: none; }
  .slide-rail {
    right: 4px;
    bottom: calc(74px + var(--dy-safe-bottom));
    gap: clamp(6px, 1.7dvh, 16px);
  }
  .slide-caption { max-width: calc(100% - 92px); margin: 0 0 6px 14px; }
  .caption-name { font-size: 17px; }
  .slide-progress { margin: 0; padding: 0 0 var(--dy-safe-bottom); box-sizing: content-box; }
  .slide-loading { left: 0; right: 0; bottom: calc(6px + var(--dy-safe-bottom)); }
}
@media (hover: none) { .rail-btn { min-width: 60px; } }
</style>
