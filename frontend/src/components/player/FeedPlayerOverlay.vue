<script setup lang="ts">
import { computed, nextTick, onBeforeUnmount, ref, watch } from 'vue'
import { ElMessage } from 'element-plus'
import AppIcon from '@/components/AppIcon.vue'
import SegmentedControl from '@/components/common/SegmentedControl.vue'
import FeedSlide from '@/components/player/FeedSlide.vue'
import type { FeedItem, SlideAction } from '@/components/player/types'
import { useBackLayer } from '@/composables/useBackLayer'
import { SPEEDS, usePlayerPrefs } from '@/composables/usePlayerPrefs'
import { usePhoneStore } from '@/stores/phone'
import { copyText } from '@/utils/clipboard'
import { safeHttpUrl } from '@/utils/format'
import { containBox, morphImage, prefersReducedMotion, type Box } from '@/utils/motion'

const SWITCH_MS = 420
const DOUBLE_TAP_MS = 260
const LONG_PRESS_MS = 420
const IDLE_MS = 2800

const props = defineProps<{
  modelValue: boolean
  items: FeedItem[]
  startId: string | null
  /** 列表末尾之后是否还有更多 */
  hasMore?: boolean
  /** 本地文件可以截封面和删除，远程视频可以忽略和屏蔽作者 */
  local?: boolean
  capturing?: boolean
  /** 条目对应的卡片封面，用于打开和关闭时的过渡 */
  coverOf?: (id: string) => HTMLElement | null
}>()

const emit = defineEmits<{
  (e: 'update:modelValue', open: boolean): void
  (e: 'download', id: string): void
  (e: 'set-author', id: string, relation: 'follow' | 'block' | 'none'): void
  (e: 'ignore', id: string): void
  (e: 'resolve', id: string): void
  (e: 'delete', id: string): void
  (e: 'capture-cover', id: string, file: File): void
  (e: 'need-more'): void
}>()

const prefs = usePlayerPrefs()
const phone = usePhoneStore()

const root = ref<HTMLElement | null>(null)
const sheet = ref<HTMLDialogElement | null>(null)
const slideRefs = new Map<string, InstanceType<typeof FeedSlide>>()

const visible = ref(false)
/** 封面飞入期间先隐藏画面，避免看到两份 */
const revealed = ref(true)
const currentId = ref<string | null>(null)
const currentReady = ref(false)
const dragY = ref(0)
const dragging = ref(false)
const boosting = ref(false)
const idle = ref(false)
const paused = ref(false)
const fullscreen = ref(false)
const hint = ref('')
const hearts = ref<{ id: number; x: number; y: number; tilt: number }[]>([])

const index = computed(() => props.items.findIndex((i) => i.id === currentId.value))
const current = computed(() => props.items[index.value] ?? null)
const tweetUrl = computed(() => safeHttpUrl(current.value?.tweetUrl))
const slides = computed(() =>
  [-1, 0, 1].flatMap((offset) => {
    const item = index.value < 0 ? undefined : props.items[index.value + offset]
    return item ? [{ item, offset }] : []
  })
)
const speedItems = SPEEDS.map((s) => ({ id: String(s), label: `${s}x` }))

let lastIndex = 0
let opener: HTMLElement | null = null
let tapTimer: number | null = null
let pressTimer: number | null = null
let idleTimer: number | null = null
let hintTimer: number | null = null
let lastTap = { at: 0, x: 0, y: 0 }
let heartId = 0
let suppressClick = false

const activeSlide = () => (currentId.value ? slideRefs.get(currentId.value) : undefined)

function setSlideRef(id: string, el: unknown) {
  if (el) slideRefs.set(id, el as InstanceType<typeof FeedSlide>)
  else slideRefs.delete(id)
}

function close() {
  emit('update:modelValue', false)
}
useBackLayer(() => props.modelValue, close)

// ---- 打开与关闭 ----

watch(() => props.modelValue, (open) => (open ? enter() : leave()))

function coverBox(id: string | null): (Box & { radius: number; src: string }) | null {
  const cover = id ? props.coverOf?.(id) : null
  const img = cover?.querySelector('img')
  if (!cover || !img?.naturalWidth) return null
  const box = cover.getBoundingClientRect()
  if (box.width < 20 || box.bottom < 0 || box.top > window.innerHeight) return null
  return {
    left: box.left,
    top: box.top,
    width: box.width,
    height: box.height,
    radius: parseFloat(getComputedStyle(cover).borderTopLeftRadius) || 0,
    src: img.currentSrc,
  }
}

async function enter() {
  const first = props.startId ?? props.items[0]?.id ?? null
  if (!first || !props.items.some((i) => i.id === first)) return close()
  opener = document.activeElement as HTMLElement | null
  currentId.value = first
  currentReady.value = false
  const from = prefersReducedMotion() ? null : coverBox(first)
  revealed.value = !from
  visible.value = true
  document.getElementById('app')?.setAttribute('inert', '')
  document.addEventListener('fullscreenchange', onFullscreenChange)
  window.addEventListener('keydown', onKeydown)
  await nextTick()
  root.value?.focus({ preventScroll: true })
  wake()
  if (!from) return
  const stage = { left: 0, top: 0, width: window.innerWidth, height: window.innerHeight }
  await morphImage(from.src, from, { ...containBox(from.width / from.height, stage), radius: 0 })
  revealed.value = true
}

async function leave() {
  if (!visible.value) return
  sheet.value?.close()
  clearTimers()
  boosting.value = false
  dragging.value = false
  dragY.value = 0
  if (fullscreen.value) document.exitFullscreen().catch(() => {})
  removeListeners()
  document.getElementById('app')?.removeAttribute('inert')

  const id = currentId.value
  const cover = id ? props.coverOf?.(id) ?? null : null
  const frame = activeSlide()?.frame()
  if (cover) {
    const box = cover.getBoundingClientRect()
    // 刷了很多条之后，回到列表时停在正在看的那一张
    if (box.top < 60 || box.bottom > window.innerHeight - 40) cover.scrollIntoView({ block: 'center' })
    cover.querySelector<HTMLElement>('.media-open')?.focus({ preventScroll: true })
  } else {
    opener?.focus?.({ preventScroll: true })
  }
  const to = coverBox(id)
  revealed.value = false
  visible.value = false
  if (to && frame?.src && !prefersReducedMotion()) {
    await morphImage(frame.src, { ...frame.box, radius: 0 }, to, { duration: 300 })
  }
}

function clearTimers() {
  for (const timer of [tapTimer, pressTimer, idleTimer, hintTimer]) if (timer !== null) window.clearTimeout(timer)
  tapTimer = pressTimer = idleTimer = hintTimer = null
  hint.value = ''
  hearts.value = []
}

function removeListeners() {
  document.removeEventListener('fullscreenchange', onFullscreenChange)
  window.removeEventListener('keydown', onKeydown)
}

onBeforeUnmount(() => {
  clearTimers()
  removeListeners()
  if (visible.value) document.getElementById('app')?.removeAttribute('inert')
})

// ---- 切换 ----

watch(index, (value) => {
  if (value >= 0) lastIndex = value
})

// 当前条目被忽略或删除后，补上来的那一条接着播
watch(
  () => props.items,
  (items) => {
    if (!visible.value || index.value >= 0) return
    if (items.length) select(items[Math.min(lastIndex, items.length - 1)].id)
    else close()
  }
)

function select(id: string) {
  currentId.value = id
  currentReady.value = false
  if (index.value >= props.items.length - 3 && props.hasMore) emit('need-more')
  // 焦点留在离开的那一页上会随 inert 丢失，键盘就不能用了
  root.value?.focus({ preventScroll: true })
}

function go(delta: number) {
  const next = props.items[index.value + delta]
  if (next) return select(next.id)
  if (delta < 0) showHint('已经是第一条了')
  else if (props.hasMore) {
    showHint('正在加载更多…')
    emit('need-more')
  } else showHint('没有更多了')
}

function showHint(text: string) {
  hint.value = text
  if (hintTimer !== null) window.clearTimeout(hintTimer)
  hintTimer = window.setTimeout(() => {
    hint.value = ''
  }, 1100)
}

// ---- 滚轮 ----

let wheelLockedUntil = 0
let lastWheel = { at: 0, size: 0 }

function onWheel(event: WheelEvent) {
  if (sheet.value?.open || (event.target as Element).closest('.caption-text.is-open')) return
  event.preventDefault()
  const now = performance.now()
  const size = Math.abs(event.deltaY)
  // 触控板松手后还有一长串越来越小的惯性事件，不能当成新的滑动
  const inertia = now - lastWheel.at < 140 && size < 100 && size <= lastWheel.size * 1.15
  lastWheel = { at: now, size }
  if (now < wheelLockedUntil || inertia || size < 8) return
  wheelLockedUntil = now + SWITCH_MS
  go(event.deltaY > 0 ? 1 : -1)
}

// ---- 触摸：跟手滑动、长按加速 ----

let touch: { x: number; y: number; at: number } | null = null

function onTouchStart(event: TouchEvent) {
  const target = event.target as Element
  if (event.touches.length !== 1 || sheet.value?.open || !target.closest('.slide-tap')) {
    touch = null
    return
  }
  const t = event.touches[0]
  touch = { x: t.clientX, y: t.clientY, at: performance.now() }
  suppressClick = false
  if (pressTimer !== null) window.clearTimeout(pressTimer)
  pressTimer = window.setTimeout(() => {
    if (!touch || dragging.value || paused.value) return
    touch = null
    boosting.value = true
    suppressClick = true
    navigator.vibrate?.(12)
  }, LONG_PRESS_MS)
}

function onTouchMove(event: TouchEvent) {
  if (!touch || event.touches.length !== 1) return
  const dx = event.touches[0].clientX - touch.x
  const dy = event.touches[0].clientY - touch.y
  if (!dragging.value) {
    if (Math.max(Math.abs(dx), Math.abs(dy)) < 10) return
    if (pressTimer !== null) window.clearTimeout(pressTimer)
    if (Math.abs(dx) > Math.abs(dy)) {
      touch = null
      return
    }
    dragging.value = true
    suppressClick = true
  }
  event.preventDefault()
  const atEdge = dy > 0 ? index.value <= 0 : index.value >= props.items.length - 1
  dragY.value = atEdge ? dy * 0.28 : dy
}

function onTouchEnd(event: TouchEvent) {
  if (pressTimer !== null) window.clearTimeout(pressTimer)
  boosting.value = false
  const start = touch
  const wasDragging = dragging.value
  touch = null
  dragging.value = false
  dragY.value = 0
  if (!start || !wasDragging || event.type === 'touchcancel') return
  const dy = event.changedTouches[0].clientY - start.y
  const speed = Math.abs(dy) / Math.max(1, performance.now() - start.at)
  if (Math.abs(dy) > window.innerHeight * 0.2 || (speed > 0.45 && Math.abs(dy) > 24)) go(dy < 0 ? 1 : -1)
}

// ---- 点按：单击暂停，双击点赞 ----

function onTap(event: MouseEvent) {
  if (suppressClick) {
    suppressClick = false
    return
  }
  const now = performance.now()
  const near = Math.hypot(event.clientX - lastTap.x, event.clientY - lastTap.y) < 60
  const isDouble = now - lastTap.at < DOUBLE_TAP_MS && near
  lastTap = { at: now, x: event.clientX, y: event.clientY }
  if (tapTimer !== null) window.clearTimeout(tapTimer)
  tapTimer = null
  if (isDouble && current.value?.phone) {
    burst(event.clientX, event.clientY)
    like(true)
    return
  }
  tapTimer = window.setTimeout(() => activeSlide()?.toggle(), DOUBLE_TAP_MS)
}

function burst(x: number, y: number) {
  const id = ++heartId
  hearts.value = [...hearts.value.slice(-8), { id, x, y, tilt: Math.round(Math.random() * 50 - 25) }]
}

function removeHeart(id: number) {
  hearts.value = hearts.value.filter((h) => h.id !== id)
}

// ---- 操作 ----

const isLiked = (item: FeedItem | null) => Boolean(item?.phone && phone.likedIds.has(item.phone.id))
const isSent = (item: FeedItem | null) => Boolean(item?.phone && phone.laterIds.has(item.phone.id))

function like(liked = !isLiked(current.value)) {
  const ref = current.value?.phone
  if (ref) phone.setLiked(ref.id, ref.body, liked)
}

function onAction(name: SlideAction) {
  const item = current.value
  if (!item) return
  if (name === 'like') like()
  else if (name === 'follow') emit('set-author', item.id, item.authorRelation === 'follow' ? 'none' : 'follow')
  else if (name === 'download') emit('download', item.id)
  else if (name === 'send') item.phone && phone.sendToPhone(item.phone.id, item.phone.body)
  else if (name === 'resolve') emit('resolve', item.id)
  else if (name === 'more') sheet.value?.showModal()
  else if (name === 'next') go(1)
  else if (name === 'fullscreen') toggleFullscreen()
}

/** 先收起面板再执行，面板在浏览器顶层，会盖住确认框和提示 */
function fromSheet(run: () => void) {
  sheet.value?.close()
  run()
}

function captureCover() {
  const el = activeSlide()?.video
  const item = current.value
  if (!item || !el?.videoWidth) {
    ElMessage.warning('画面还没加载出来，稍后再试')
    return
  }
  try {
    const canvas = document.createElement('canvas')
    canvas.width = el.videoWidth
    canvas.height = el.videoHeight
    canvas.getContext('2d')!.drawImage(el, 0, 0)
    canvas.toBlob(
      (blob) => {
        if (blob) emit('capture-cover', item.id, new File([blob], `cover-${Date.now()}.jpg`, { type: 'image/jpeg' }))
        else ElMessage.error('截取画面失败')
      },
      'image/jpeg',
      0.9
    )
  } catch {
    ElMessage.error('这个视频来自外部链接，浏览器不允许截取画面')
  }
}

function toggleFullscreen() {
  // 让整个页面全屏，提示消息和确认框才能显示在上面
  if (document.fullscreenElement) document.exitFullscreen().catch(() => {})
  else document.documentElement.requestFullscreen?.().catch(() => showHint('浏览器不允许全屏'))
}

function onFullscreenChange() {
  fullscreen.value = Boolean(document.fullscreenElement)
}

// ---- 键盘 ----

function seekBy(seconds: number) {
  const slide = activeSlide()
  if (!slide?.duration) return
  slide.seek(slide.time + seconds)
  showHint(seconds > 0 ? `快进 ${seconds} 秒` : `快退 ${-seconds} 秒`)
}

// 监听 window：抽屉收起时会把焦点还给已经 inert 的按钮，焦点落到 body 上，快捷键仍要能用
function onKeydown(event: KeyboardEvent) {
  if (sheet.value?.open || event.ctrlKey || event.metaKey || event.altKey) return
  // 焦点在确认框等其他弹层里时不抢按键
  if (event.target !== document.body && !root.value?.contains(event.target as Node)) return
  const onButton = (event.target as Element).closest('button, a')
  const run: (() => void) | undefined = {
    escape: close,
    arrowdown: () => go(1),
    pagedown: () => go(1),
    arrowup: () => go(-1),
    pageup: () => go(-1),
    arrowright: () => seekBy(5),
    arrowleft: () => seekBy(-5),
    m: () => {
      prefs.muted = !prefs.muted
      showHint(prefs.muted ? '已静音' : '已开启声音')
    },
    k: () => {
      prefs.autoNext = !prefs.autoNext
      showHint(prefs.autoNext ? '自动连播已开启' : '单条循环播放')
    },
    z: () => like(),
    h: toggleFullscreen,
    d: () => current.value?.download && ['none', 'failed'].includes(current.value.download.kind) && onAction('download'),
    ' ': () => activeSlide()?.toggle(),
  }[event.key.toLowerCase()]
  // 按钮和链接自己处理空格
  if (!run || (event.key === ' ' && onButton)) return
  if (event.repeat && !event.key.startsWith('Arrow')) return
  event.preventDefault()
  run()
  wake()
}

/** 桌面端播放时隐藏底栏与光标，动一下鼠标就回来 */
function wake() {
  idle.value = false
  if (idleTimer !== null) window.clearTimeout(idleTimer)
  idleTimer = window.setTimeout(() => {
    idle.value = !paused.value && !sheet.value?.open
  }, IDLE_MS)
}

function onEnded(offset: number) {
  if (offset === 0 && prefs.autoNext) go(1)
}
</script>

<template>
  <Teleport to="body">
    <Transition name="feed">
      <div
        v-if="visible && current"
        ref="root"
        class="feed"
        :class="{ 'is-idle': idle && !paused, 'is-dragging': dragging, 'is-hidden': !revealed }"
        role="dialog"
        aria-modal="true"
        aria-label="沉浸播放"
        tabindex="-1"
        @wheel="onWheel"
        @touchstart.passive="onTouchStart"
        @touchmove="onTouchMove"
        @touchend="onTouchEnd"
        @touchcancel="onTouchEnd"
        @pointermove="wake"
      >
        <div class="feed-track">
          <FeedSlide
            v-for="slide in slides"
            :key="slide.item.id"
            :ref="(el) => setSlideRef(slide.item.id, el)"
            :style="{ transform: `translate3d(0, calc(${slide.offset * 100}% + ${dragY}px), 0)` }"
            :item="slide.item"
            :active="slide.offset === 0"
            :load="slide.offset === 0 || currentReady"
            :liked="isLiked(slide.item)"
            :sent="isSent(slide.item)"
            :boosting="boosting"
            :fullscreen="fullscreen"
            @ready="slide.offset === 0 && (currentReady = true)"
            @ended="onEnded(slide.offset)"
            @tap="onTap"
            @paused-change="paused = $event"
            @action="onAction"
          />
        </div>

        <span
          v-for="heart in hearts"
          :key="heart.id"
          class="feed-heart"
          :style="{ left: `${heart.x}px`, top: `${heart.y}px`, '--tilt': `${heart.tilt}deg` }"
          aria-hidden="true"
          @animationend="removeHeart(heart.id)"
        ><AppIcon name="heart" :size="104" /></span>

        <div class="feed-top">
          <button type="button" class="round" aria-label="关闭播放器" title="关闭 (Esc)" @click="close">
            <AppIcon name="x" :size="22" />
          </button>
          <span class="feed-count">{{ index + 1 }} / {{ items.length }}{{ hasMore ? '+' : '' }}</span>
        </div>

        <div class="feed-arrows">
          <button type="button" aria-label="上一条" title="上一条 (↑)" :disabled="index <= 0" @click="go(-1)">
            <AppIcon name="chevron-up" :size="22" />
          </button>
          <button type="button" aria-label="下一条" title="下一条 (↓)" :disabled="index >= items.length - 1 && !hasMore" @click="go(1)">
            <AppIcon name="chevron-down" :size="22" />
          </button>
        </div>

        <Transition name="fade">
          <div v-if="boosting" class="feed-hint is-top"><AppIcon name="play-fill" :size="13" />2 倍速播放中</div>
          <div v-else-if="hint" :key="hint" class="feed-hint" role="status">{{ hint }}</div>
        </Transition>

        <dialog ref="sheet" class="feed-sheet" aria-label="更多操作" @click.self="sheet?.close()">
          <div class="sheet-body">
            <div class="sheet-row">
              <span>倍速</span>
              <SegmentedControl
                label="倍速"
                small
                :items="speedItems"
                :model-value="String(prefs.rate)"
                @update:model-value="prefs.rate = Number($event)"
              />
            </div>
            <div class="sheet-grid">
              <button type="button" :aria-pressed="prefs.muted" @click="prefs.muted = !prefs.muted">
                <AppIcon :name="prefs.muted ? 'volume-mute' : 'volume'" :size="24" />{{ prefs.muted ? '已静音' : '声音' }}
              </button>
              <button type="button" :aria-pressed="prefs.autoNext" @click="prefs.autoNext = !prefs.autoNext">
                <AppIcon :name="prefs.autoNext ? 'skip-next' : 'repeat'" :size="24" />{{ prefs.autoNext ? '自动连播' : '单条循环' }}
              </button>
              <button v-if="tweetUrl" type="button" @click="fromSheet(() => copyText(tweetUrl!, '原帖链接已复制'))">
                <AppIcon name="copy" :size="24" />复制链接
              </button>
              <template v-if="local">
                <button type="button" :disabled="capturing" @click="fromSheet(captureCover)">
                  <AppIcon :name="capturing ? 'loader' : 'camera'" :size="24" :class="{ spin: capturing }" />设为封面
                </button>
                <button type="button" class="is-danger" @click="fromSheet(() => emit('delete', current!.id))">
                  <AppIcon name="trash" :size="24" />删除
                </button>
              </template>
              <template v-else>
                <button type="button" @click="fromSheet(() => emit('ignore', current!.id))">
                  <AppIcon name="eye-off" :size="24" />不感兴趣
                </button>
                <button
                  v-if="current.tweetAccount"
                  type="button"
                  @click="fromSheet(() => emit('set-author', current!.id, current!.authorRelation === 'block' ? 'none' : 'block'))"
                >
                  <AppIcon name="ban" :size="24" />{{ current.authorRelation === 'block' ? '取消屏蔽' : '屏蔽作者' }}
                </button>
              </template>
            </div>
            <p class="sheet-keys">↑ ↓ 切换　← → 快退快进　空格 暂停　Z 点赞　M 静音　K 连播　H 全屏</p>
          </div>
          <button type="button" class="sheet-close" @click="sheet?.close()">关闭</button>
        </dialog>
      </div>
    </Transition>
  </Teleport>
</template>

<style scoped>
.feed {
  position: fixed;
  inset: 0;
  /* 低于 Element Plus 弹层起始的 2000，提示和确认框才能盖在播放器上 */
  z-index: 1500;
  overflow: hidden;
  overscroll-behavior: contain;
  background: #000;
  color: #fff;
  outline: none;
  touch-action: none;
}
.feed-enter-active { transition: opacity .2s ease; }
.feed-leave-active { transition: opacity .26s ease; }
.feed-enter-from, .feed-leave-to { opacity: 0; }

.feed-track { position: absolute; inset: 0; transition: opacity .14s ease; }
.is-hidden :is(.feed-track, .feed-top, .feed-arrows) { opacity: 0; }
.feed-track > :deep(.slide) { transition: transform .42s var(--dy-ease); }
.is-dragging .feed-track > :deep(.slide) { transition: none; }

.is-idle { cursor: none; }
.is-idle :deep(.slide-tap) { cursor: none; }
.is-idle :is(.feed-top, .feed-arrows) { opacity: 0; }
@media (hover: hover) {
  .is-idle :deep(.slide-controls:not(:hover, :focus-within)) { opacity: 0; transform: translateY(10px); }
}

.feed-top {
  position: absolute;
  top: calc(16px + var(--dy-safe-top));
  left: 18px;
  display: flex;
  align-items: center;
  gap: 14px;
  transition: opacity .28s;
}
.round {
  display: grid;
  place-items: center;
  width: 44px;
  height: 44px;
  padding: 0;
  border: 0;
  border-radius: 50%;
  background: rgba(255, 255, 255, .14);
  color: #fff;
  cursor: pointer;
  transition: background-color .18s, transform .28s var(--dy-ease);
}
.round:hover { background: rgba(255, 255, 255, .26); transform: rotate(90deg); }
.feed-count { font-size: 14px; font-variant-numeric: tabular-nums; opacity: .82; text-shadow: 0 1px 4px #000; }

.feed-arrows {
  position: absolute;
  top: 50%;
  right: 20px;
  display: grid;
  border-radius: 24px;
  background: rgba(255, 255, 255, .13);
  overflow: hidden;
  transform: translateY(-50%);
  transition: opacity .28s;
}
.feed-arrows button {
  display: grid;
  place-items: center;
  width: 44px;
  height: 52px;
  padding: 0;
  border: 0;
  background: none;
  color: #fff;
  cursor: pointer;
  transition: background-color .18s;
}
.feed-arrows button:hover:not(:disabled) { background: rgba(255, 255, 255, .16); }
.feed-arrows button:disabled { color: rgba(255, 255, 255, .3); cursor: default; }

.feed-hint {
  position: absolute;
  top: 50%;
  left: 50%;
  display: flex;
  align-items: center;
  gap: 6px;
  padding: 9px 18px;
  border-radius: 12px;
  background: rgba(22, 22, 26, .82);
  font-size: 15px;
  font-weight: 600;
  white-space: nowrap;
  transform: translate(-50%, -50%);
  pointer-events: none;
}
.feed-hint.is-top { top: calc(84px + var(--dy-safe-top)); font-size: 13px; border-radius: 20px; }

/* 与 App 的 HeartBurst 同样的节奏：弹出、回落、上飘淡出 */
.feed-heart {
  position: absolute;
  width: 104px;
  height: 104px;
  margin: -84px 0 0 -52px;
  color: var(--dy-red);
  filter: drop-shadow(0 6px 18px rgba(254, 44, 85, .45));
  pointer-events: none;
  animation: heart-burst .82s var(--dy-ease) both;
}
@keyframes heart-burst {
  0% { opacity: 1; transform: rotate(var(--tilt)) scale(.3); }
  18% { transform: rotate(var(--tilt)) scale(1.45); }
  35% { transform: translateY(-14px) rotate(var(--tilt)) scale(1.1); }
  45% { opacity: 1; }
  100% { opacity: 0; transform: translateY(-110px) rotate(var(--tilt)) scale(1.5); }
}

.feed-sheet {
  width: min(440px, calc(100% - 24px));
  max-width: none;
  max-height: 86dvh;
  padding: 0;
  border: 1px solid var(--dy-line);
  border-radius: var(--dy-radius-xl);
  background: var(--dy-surface);
  color: #fff;
  overscroll-behavior: contain;
  opacity: 0;
  transform: translateY(18px) scale(.97);
  transition: opacity .2s, transform .34s var(--dy-ease), overlay .34s allow-discrete, display .34s allow-discrete;
}
.feed-sheet[open] { opacity: 1; transform: none; }
.feed-sheet::backdrop { background: rgba(0, 0, 0, .5); }
@starting-style {
  .feed-sheet[open] { opacity: 0; transform: translateY(18px) scale(.97); }
}
.sheet-body { padding: 18px; }
.sheet-row { display: flex; align-items: center; justify-content: space-between; gap: 12px; margin-bottom: 14px; font-size: 14px; color: var(--dy-text-2); }
.sheet-grid { display: grid; grid-template-columns: repeat(4, 1fr); gap: 10px; }
.sheet-grid button {
  display: grid;
  justify-items: center;
  align-content: center;
  gap: 8px;
  min-height: 78px;
  padding: 8px 2px;
  border: 0;
  border-radius: 12px;
  background: var(--dy-fill);
  color: #fff;
  font-family: inherit;
  font-size: 12.5px;
  cursor: pointer;
  transition: background-color .18s, transform .2s var(--dy-ease);
}
.sheet-grid button:hover { background: var(--dy-fill-hover); }
.sheet-grid button:active { transform: scale(.94); }
.sheet-grid .is-danger { color: var(--dy-red-ink); }
.sheet-keys { margin: 16px 0 0; font-size: 12px; line-height: 1.8; color: var(--dy-text-3); text-align: center; }
.sheet-close {
  width: 100%;
  height: 50px;
  border: 0;
  border-top: 1px solid var(--dy-line);
  background: none;
  color: #fff;
  font-family: inherit;
  font-size: 15px;
  font-weight: 600;
  cursor: pointer;
}

@media (max-width: 760px), (hover: none) {
  .feed-arrows, .sheet-keys { display: none; }
  .feed-top { top: calc(6px + var(--dy-safe-top)); left: 6px; gap: 4px; }
  .round, .round:hover { background: none; transform: none; filter: drop-shadow(0 1px 4px rgba(0, 0, 0, .6)); }
}
@media (max-width: 640px) {
  .feed-sheet {
    width: 100%;
    margin: auto 0 0;
    border-width: 1px 0 0;
    border-radius: 18px 18px 0 0;
    padding-bottom: var(--dy-safe-bottom);
    opacity: 1;
    transform: translateY(100%);
  }
  @starting-style {
    .feed-sheet[open] { opacity: 1; transform: translateY(100%); }
  }
  .sheet-row { flex-direction: column; align-items: flex-start; }
}
</style>
