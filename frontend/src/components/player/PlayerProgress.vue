<script setup lang="ts">
import { onBeforeUnmount, ref, watch } from 'vue'
import { fmtClock } from '@/utils/format'

const props = defineProps<{
  video: HTMLVideoElement | null
  /** 元数据未就绪时由条目提供的时长兜底 */
  duration: number
  time: number
  active: boolean
}>()
const emit = defineEmits<{
  (e: 'seek', time: number): void
  /** 拖动中的目标时间；结束时为 null */
  (e: 'scrub', time: number | null): void
}>()

const track = ref<HTMLElement | null>(null)
const dragging = ref(false)
const tip = ref<{ x: number; time: number } | null>(null)
let target = 0
let frame = 0

function setBar(name: string, ratio: number) {
  track.value?.style.setProperty(name, String(Math.min(1, Math.max(0, ratio || 0))))
}

// 直接写 CSS 变量：每帧更新细线，不触发组件重绘
function tick() {
  const el = props.video
  if (el && props.duration > 0) {
    if (!dragging.value) setBar('--played', el.currentTime / props.duration)
    const ranges = el.buffered
    for (let i = ranges.length - 1; i >= 0; i--) {
      if (ranges.start(i) <= el.currentTime + 0.5) {
        setBar('--loaded', ranges.end(i) / props.duration)
        break
      }
    }
  }
  frame = requestAnimationFrame(tick)
}

watch(
  () => props.active,
  (active) => {
    cancelAnimationFrame(frame)
    if (active) frame = requestAnimationFrame(tick)
  },
  { immediate: true }
)
onBeforeUnmount(() => cancelAnimationFrame(frame))

function timeAt(event: PointerEvent) {
  const box = track.value!.getBoundingClientRect()
  const ratio = Math.min(1, Math.max(0, (event.clientX - box.left) / box.width))
  return { x: ratio * box.width, time: ratio * props.duration }
}

function isBuffered(time: number) {
  const ranges = props.video?.buffered
  if (!ranges) return false
  for (let i = 0; i < ranges.length; i++) if (ranges.start(i) <= time && time <= ranges.end(i)) return true
  return false
}

function scrubTo(event: PointerEvent) {
  const at = timeAt(event)
  tip.value = at
  target = at.time
  setBar('--played', target / props.duration)
  emit('scrub', target)
  // 已缓冲的位置直接跟手显示画面，其余等松手再请求
  const el = props.video
  if (el && !el.seeking && isBuffered(target)) el.currentTime = target
}

function onDown(event: PointerEvent) {
  if (!props.duration || event.button !== 0) return
  track.value?.setPointerCapture(event.pointerId)
  dragging.value = true
  scrubTo(event)
}

function onMove(event: PointerEvent) {
  if (dragging.value) scrubTo(event)
  else if (event.pointerType === 'mouse' && props.duration) tip.value = timeAt(event)
}

function finish(commit: boolean) {
  if (!dragging.value) return
  dragging.value = false
  tip.value = null
  emit('scrub', null)
  if (commit) emit('seek', target)
}

function onKeydown(event: KeyboardEvent) {
  const jump = ({ ArrowRight: 5, ArrowLeft: -5, PageUp: 30, PageDown: -30 } as Record<string, number>)[event.key]
  let next: number | null = null
  if (jump) next = props.time + jump
  else if (event.key === 'Home') next = 0
  else if (event.key === 'End') next = Math.max(0, props.duration - 1)
  if (next === null) return
  event.preventDefault()
  event.stopPropagation()
  emit('seek', Math.min(props.duration, Math.max(0, next)))
}
</script>

<template>
  <div
    ref="track"
    class="progress"
    :class="{ 'is-dragging': dragging }"
    role="slider"
    tabindex="0"
    aria-label="播放进度"
    aria-valuemin="0"
    :aria-valuemax="Math.round(duration)"
    :aria-valuenow="Math.round(time)"
    :aria-valuetext="`${fmtClock(time)}，共 ${fmtClock(duration)}`"
    @pointerdown="onDown"
    @pointermove="onMove"
    @pointerup="finish(true)"
    @pointercancel="finish(false)"
    @pointerleave="!dragging && (tip = null)"
    @keydown="onKeydown"
  >
    <span class="line"><i class="loaded" /><i class="played" /></span>
    <span class="knob" />
    <span v-if="tip" class="tip" :style="{ left: `${tip.x}px` }">{{ fmtClock(tip.time) }}</span>
  </div>
</template>

<style scoped>
.progress {
  --played: 0;
  --loaded: 0;
  position: relative;
  height: 20px;
  cursor: pointer;
  touch-action: none;
  -webkit-user-select: none;
  user-select: none;
}
.line {
  position: absolute;
  inset: auto 0 6px;
  height: 2px;
  overflow: hidden;
  border-radius: 4px;
  background: rgba(255, 255, 255, .22);
  transition: height .2s var(--dy-ease), bottom .2s var(--dy-ease);
}
.line i {
  position: absolute;
  inset: 0;
  transform: scaleX(var(--loaded));
  transform-origin: left;
  background: rgba(255, 255, 255, .28);
}
.line .played { transform: scaleX(var(--played)); background: rgba(255, 255, 255, .85); transition: background-color .2s; }
.knob {
  position: absolute;
  left: calc(var(--played) * 100%);
  bottom: 7px;
  width: 14px;
  height: 14px;
  border-radius: 50%;
  background: #fff;
  box-shadow: 0 1px 6px rgba(0, 0, 0, .5);
  transform: translate(-50%, 50%) scale(0);
  transition: transform .22s var(--dy-ease);
}
.tip {
  position: absolute;
  bottom: 26px;
  transform: translateX(-50%);
  padding: 3px 8px;
  border-radius: 6px;
  background: rgba(22, 22, 26, .92);
  font-size: 12px;
  font-variant-numeric: tabular-nums;
  pointer-events: none;
}
.progress:is(:hover, :focus-visible, .is-dragging) .line { height: 6px; bottom: 4px; }
.progress:is(:hover, :focus-visible, .is-dragging) .played { background: var(--dy-red); }
.progress:is(:hover, :focus-visible, .is-dragging) .knob { transform: translate(-50%, 50%) scale(1); }
.progress.is-dragging .knob { transform: translate(-50%, 50%) scale(1.25); }
.progress:focus-visible { outline: none; }
.progress:focus-visible .knob { box-shadow: 0 0 0 3px rgba(255, 255, 255, .45); }
@media (hover: none) {
  .progress { height: 28px; }
  .progress:hover:not(.is-dragging) .line { height: 2px; bottom: 6px; }
  .progress:hover:not(.is-dragging) .played { background: rgba(255, 255, 255, .85); }
  .progress:hover:not(.is-dragging) .knob { transform: translate(-50%, 50%) scale(0); }
  .progress.is-dragging .line { height: 8px; }
  .tip { display: none; }
}
</style>
