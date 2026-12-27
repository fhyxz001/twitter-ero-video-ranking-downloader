<script setup lang="ts">
import { nextTick, onBeforeUnmount, onMounted, ref, shallowRef, watch } from 'vue'
import Artplayer from 'artplayer'

Artplayer.LOG_VERSION = false
Artplayer.RECONNECT_TIME_MAX = 1

const props = withDefaults(
  defineProps<{
    src: string
    poster?: string
    muted?: boolean
    loop?: boolean
    playbackRate?: number
    autoplay?: boolean
    preload?: 'metadata' | 'auto' | 'none'
    hotkey?: boolean
    fullscreenWeb?: boolean
    flip?: boolean
    miniProgressBar?: boolean
    fastForward?: boolean
  }>(),
  {
    poster: '',
    muted: false,
    loop: true,
    playbackRate: 1,
    autoplay: true,
    preload: 'metadata',
    hotkey: true,
    fullscreenWeb: true,
    flip: true,
    miniProgressBar: true,
    fastForward: true,
  }
)

const emit = defineEmits<{
  (e: 'ready'): void
  (e: 'canplay'): void
  (e: 'error', message: string): void
  (e: 'volume-change', muted: boolean): void
  (e: 'rate-change', rate: number): void
}>()

const containerRef = ref<HTMLDivElement | null>(null)
const art = shallowRef<Artplayer | null>(null)
let switchSeq = 0

function applyPrefs(instance: Artplayer) {
  instance.muted = Boolean(props.muted)
  instance.video.loop = Boolean(props.loop)
  const targetRate = Number(props.playbackRate) || 1
  if (Math.abs(instance.playbackRate - targetRate) > 0.01) {
    instance.playbackRate = targetRate
  }
}

function destroyPlayer() {
  switchSeq += 1
  if (art.value) {
    art.value.destroy(true)
    art.value = null
  }
}

function createPlayer() {
  if (!containerRef.value || !props.src) {
    destroyPlayer()
    if (!props.src) {
      emit('error', '未获取到视频播放地址')
    }
    return
  }

  destroyPlayer()
  const instance = new Artplayer({
    container: containerRef.value,
    url: props.src,
    poster: props.poster || '',
    theme: '#FE2C55',
    lang: 'zh-cn',
    muted: Boolean(props.muted),
    loop: Boolean(props.loop),
    autoplay: false,
    playsInline: true,
    setting: true,
    playbackRate: true,
    aspectRatio: true,
    flip: props.flip,
    pip: true,
    fullscreen: true,
    fullscreenWeb: props.fullscreenWeb,
    hotkey: props.hotkey,
    miniProgressBar: props.miniProgressBar,
    fastForward: props.fastForward,
    autoOrientation: true,
    mutex: true,
    backdrop: true,
    moreVideoAttr: {
      preload: props.preload,
    },
    cssVar: {
      '--art-theme': '#FE2C55',
      '--art-background-color': '#000',
      '--art-widget-background': 'rgba(22, 24, 35, 0.96)',
      '--art-tip-background': 'rgba(22, 24, 35, 0.92)',
      '--art-progress-height': '4px',
      '--art-mini-progress-height': '2px',
      '--art-loaded-color': 'rgba(255, 255, 255, 0.3)',
      '--art-hover-color': 'rgba(255, 255, 255, 0.5)',
      '--art-border-radius': '8px',
    },
  })

  instance.on('ready', () => {
    applyPrefs(instance)
    emit('ready')
    if (props.autoplay) {
      instance.play().catch(() => {})
    }
  })

  instance.on('video:canplay', () => {
    emit('canplay')
  })

  instance.on('video:playing', () => {
    emit('canplay')
  })

  instance.on('video:volumechange', () => {
    emit('volume-change', Boolean(instance.muted))
  })

  instance.on('video:ratechange', () => {
    const rate = Number(instance.playbackRate) || 1
    emit('rate-change', rate)
  })

  instance.on('video:error', () => {
    if (!props.src) {
      emit('error', '未获取到视频播放地址')
    } else {
      emit('error', '视频加载失败，请检查网络/代理或点击“原帖”查看')
    }
  })

  art.value = instance
}

async function syncSource(nextUrl: string) {
  if (!nextUrl) {
    destroyPlayer()
    emit('error', '未获取到视频播放地址')
    return
  }

  if (!art.value) {
    await nextTick()
    createPlayer()
    return
  }

  const seq = ++switchSeq
  const instance = art.value
  instance.poster = props.poster || ''
  try {
    await instance.switchUrl(nextUrl)
    if (seq !== switchSeq || art.value !== instance) return
    applyPrefs(instance)
    if (props.autoplay) {
      instance.play().catch(() => {})
    }
  } catch {
    if (seq !== switchSeq || art.value !== instance) return
    emit('error', '视频加载失败，请检查网络/代理或点击“原帖”查看')
  }
}

watch(
  () => props.src,
  (url) => {
    syncSource(url)
  }
)

watch(
  () => props.poster,
  (poster) => {
    if (art.value) {
      art.value.poster = poster || ''
    }
  }
)

watch(
  () => [props.muted, props.loop, props.playbackRate],
  () => {
    if (art.value) applyPrefs(art.value)
  }
)

onMounted(() => {
  if (props.src) {
    createPlayer()
  } else {
    emit('error', '未获取到视频播放地址')
  }
})

onBeforeUnmount(() => {
  destroyPlayer()
})

defineExpose({
  getVideoEl(): HTMLVideoElement | null {
    return art.value?.video || null
  },
  togglePlay() {
    art.value?.toggle()
  },
  play() {
    return art.value?.play().catch(() => {})
  },
  pause() {
    art.value?.pause()
  },
})
</script>

<template>
  <div ref="containerRef" class="modern-player-host" />
</template>

<style scoped>
.modern-player-host {
  width: 100%;
  height: 100%;
  background: #000;
}

.modern-player-host :deep(.art-video-player) {
  font-family: inherit;
  background: #000;
}

.modern-player-host :deep(.art-video-player .art-bottom) {
  background-image: linear-gradient(transparent, rgba(0, 0, 0, 0.72));
}

.modern-player-host :deep(.art-video-player .art-contextmenus),
.modern-player-host :deep(.art-video-player .art-settings) {
  border: 1px solid rgba(255, 255, 255, 0.08);
  box-shadow: 0 8px 24px rgba(0, 0, 0, 0.45);
}

.modern-player-host :deep(.art-video-player .art-notice) {
  pointer-events: none;
}
</style>
