<script setup lang="ts">
import { computed, onBeforeUnmount, ref, watch } from 'vue'
import AppIcon from '@/components/AppIcon.vue'

const HOVER_DELAY = 320

/**
 * 封面：加载前是骨架，失败时依次换备用地址；鼠标停留后静音播放预览。
 * 卡片到播放器的过渡动画通过 data-cover 找到这里的图片。
 */
const props = defineProps<{
  coverUrls: string[]
  videoUrls: string[]
  alt: string
  /** 没有封面时用视频画面代替；只适合 NAS 本地文件，远程视频不该为此发请求 */
  frameFallback?: boolean
}>()
const emit = defineEmits<{ (e: 'ratio', value: number): void }>()

const coverIndex = ref(0)
const loaded = ref(false)
const coverUrl = computed(() => props.coverUrls[coverIndex.value] || '')

const root = ref<HTMLElement | null>(null)
const frameUrl = ref('')
let frameObserver: IntersectionObserver | null = null

// 滚到附近才取画面，一页几十个文件不会同时读盘
watch(
  () => Boolean(props.frameFallback && !coverUrl.value && props.videoUrls[0] && root.value),
  (needed) => {
    frameObserver?.disconnect()
    frameUrl.value = ''
    if (!needed) return
    frameObserver = new IntersectionObserver(
      (entries) => {
        if (!entries.some((e) => e.isIntersecting)) return
        frameObserver?.disconnect()
        frameUrl.value = `${props.videoUrls[0]}#t=0.5`
      },
      { rootMargin: '200px' }
    )
    frameObserver.observe(root.value!)
  },
  { flush: 'post', immediate: true }
)

const previewing = ref(false)
const previewReady = ref(false)
const previewIndex = ref(0)
const video = ref<HTMLVideoElement | null>(null)
const bar = ref<HTMLElement | null>(null)
let hoverTimer: number | null = null

watch(
  () => props.coverUrls.join('\n'),
  () => {
    coverIndex.value = 0
    loaded.value = false
  }
)

function onLoad(event: Event) {
  const img = event.target as HTMLImageElement
  loaded.value = true
  if (img.naturalWidth && img.naturalHeight) emit('ratio', img.naturalHeight / img.naturalWidth)
}

function onEnter(event: PointerEvent) {
  if (event.pointerType !== 'mouse' || !props.videoUrls.length) return
  clearHover()
  hoverTimer = window.setTimeout(() => {
    previewIndex.value = 0
    previewing.value = true
  }, HOVER_DELAY)
}

function clearHover() {
  if (hoverTimer !== null) window.clearTimeout(hoverTimer)
  hoverTimer = null
}

function stopPreview() {
  clearHover()
  const el = video.value
  if (el) {
    // 只移除元素的话，浏览器会继续下载这段视频
    el.pause()
    el.removeAttribute('src')
    el.load()
  }
  previewing.value = false
  previewReady.value = false
}

function onPreviewError() {
  if (!previewing.value || !video.value?.hasAttribute('src')) return
  if (previewIndex.value < props.videoUrls.length - 1) previewIndex.value += 1
  else stopPreview()
}

function onTime() {
  const el = video.value
  if (el?.duration && bar.value) bar.value.style.transform = `scaleX(${el.currentTime / el.duration})`
}

onBeforeUnmount(() => {
  stopPreview()
  frameObserver?.disconnect()
})
defineExpose({ stopPreview })
</script>

<template>
  <div ref="root" class="cover-media" data-cover @pointerenter="onEnter" @pointerleave="stopPreview">
    <div v-if="coverUrl && !loaded" class="dy-skeleton cover-fill" aria-hidden="true" />
    <img
      v-if="coverUrl"
      :key="coverUrl"
      class="cover-fill cover-img"
      :class="{ 'is-loaded': loaded }"
      :src="coverUrl"
      :alt="alt"
      loading="lazy"
      decoding="async"
      referrerpolicy="no-referrer"
      @load="onLoad"
      @error="coverIndex += 1"
    />
    <div v-else class="cover-fill cover-none"><AppIcon name="film" :size="30" /></div>
    <video v-if="frameUrl" class="cover-fill cover-frame" :src="frameUrl" muted playsinline preload="metadata" aria-hidden="true" tabindex="-1" @error="frameUrl = ''" />

    <template v-if="previewing">
      <video
        ref="video"
        class="cover-fill cover-video"
        :class="{ 'is-ready': previewReady }"
        :src="videoUrls[previewIndex]"
        muted
        loop
        autoplay
        playsinline
        preload="auto"
        aria-hidden="true"
        tabindex="-1"
        @playing="previewReady = true"
        @timeupdate="onTime"
        @error="onPreviewError"
      />
      <span v-show="previewReady" class="cover-bar" aria-hidden="true"><i ref="bar" /></span>
    </template>
    <slot />
  </div>
</template>

<style scoped>
.cover-media {
  position: relative;
  isolation: isolate;
  overflow: hidden;
  border-radius: var(--dy-radius-lg);
  background: var(--dy-surface);
  cursor: pointer;
}
.cover-fill { position: absolute; inset: 0; width: 100%; height: 100%; display: block; }
.cover-img {
  object-fit: cover;
  opacity: 0;
  transform: scale(1.04);
  transition: opacity .36s ease, transform .6s var(--dy-ease);
}
.cover-img.is-loaded { opacity: 1; transform: none; }
.cover-none { display: grid; place-items: center; color: var(--dy-text-4); }
.cover-frame { object-fit: cover; }
.cover-video { object-fit: cover; opacity: 0; transition: opacity .28s ease; }
.cover-video.is-ready { opacity: 1; }
.cover-bar {
  position: absolute;
  inset: auto 0 0;
  z-index: 4;
  height: 2px;
  background: rgba(255, 255, 255, .25);
}
.cover-bar i {
  display: block;
  height: 100%;
  background: #fff;
  transform: scaleX(0);
  transform-origin: left;
  transition: transform .26s linear;
}
@media (hover: hover) {
  .cover-media:hover .cover-img.is-loaded { transform: scale(1.045); }
}
@media (max-width: 640px) {
  .cover-media { border-radius: var(--dy-radius-md); }
}
</style>
