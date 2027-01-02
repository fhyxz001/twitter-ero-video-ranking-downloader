<script setup lang="ts">
import { onBeforeUnmount, ref } from 'vue'
import AppIcon from '@/components/AppIcon.vue'
import { SPEEDS, usePlayerPrefs } from '@/composables/usePlayerPrefs'
import { fmtClock } from '@/utils/format'

/** 桌面端底栏；手机上这些设置在「更多」面板里 */
defineProps<{ paused: boolean; time: number; duration: number; fullscreen: boolean }>()
const emit = defineEmits<{
  (e: 'toggle'): void
  (e: 'next'): void
  (e: 'fullscreen'): void
  (e: 'pip'): void
}>()

const prefs = usePlayerPrefs()
const pipSupported = document.pictureInPictureEnabled === true
const speedOpen = ref(false)
let closeTimer: number | null = null

function openSpeed() {
  if (closeTimer !== null) window.clearTimeout(closeTimer)
  closeTimer = null
  speedOpen.value = true
}

// 稍等再收起，鼠标从按钮移到菜单时不会闪掉
function closeSpeed(delay = 180) {
  if (closeTimer !== null) window.clearTimeout(closeTimer)
  closeTimer = window.setTimeout(() => {
    speedOpen.value = false
  }, delay)
}

function pickSpeed(rate: number) {
  prefs.rate = rate
  closeSpeed(0)
}

function onVolume(event: Event) {
  const value = Number((event.target as HTMLInputElement).value)
  prefs.volume = value
  prefs.muted = value === 0
}

function toggleMute() {
  prefs.muted = !prefs.muted
  // 音量拖到 0 后再取消静音，应当听得到声音
  if (!prefs.muted && prefs.volume === 0) prefs.volume = 0.6
}

onBeforeUnmount(() => {
  if (closeTimer !== null) window.clearTimeout(closeTimer)
})
</script>

<template>
  <div class="controls">
    <button type="button" class="ctl" :aria-label="paused ? '播放' : '暂停'" :title="paused ? '播放 (空格)' : '暂停 (空格)'" @click="emit('toggle')">
      <AppIcon :name="paused ? 'play-fill' : 'pause'" :size="22" />
    </button>
    <button type="button" class="ctl" aria-label="下一条" title="下一条 (↓)" @click="emit('next')">
      <AppIcon name="skip-next" :size="20" />
    </button>
    <span class="time">{{ fmtClock(time) }} / {{ fmtClock(duration) }}</span>

    <span class="gap" />

    <button type="button" class="ctl is-text" role="switch" :aria-checked="prefs.autoNext" title="播完自动切到下一条 (K)" @click="prefs.autoNext = !prefs.autoNext">
      连播<span class="mini-switch" aria-hidden="true" />
    </button>

    <div class="speed" @mouseenter="openSpeed" @mouseleave="closeSpeed()" @keydown.esc="speedOpen && ($event.stopPropagation(), closeSpeed(0))">
      <button type="button" class="ctl is-text" aria-haspopup="true" :aria-expanded="speedOpen" @click="openSpeed">
        {{ prefs.rate === 1 ? '倍速' : `${prefs.rate}x` }}
      </button>
      <Transition name="pop">
        <div v-if="speedOpen" class="speed-menu" role="radiogroup" aria-label="倍速">
          <button
            v-for="rate in [...SPEEDS].reverse()"
            :key="rate"
            type="button"
            role="radio"
            :aria-checked="prefs.rate === rate"
            @click="pickSpeed(rate)"
          >{{ rate.toFixed(rate % 0.5 ? 2 : 1) }}x</button>
        </div>
      </Transition>
    </div>

    <div class="volume">
      <button type="button" class="ctl" :aria-label="prefs.muted ? '取消静音' : '静音'" :title="prefs.muted ? '取消静音 (M)' : '静音 (M)'" @click="toggleMute">
        <AppIcon :name="prefs.muted ? 'volume-mute' : 'volume'" :size="21" />
      </button>
      <input
        type="range"
        min="0"
        max="1"
        step="0.05"
        aria-label="音量"
        :value="prefs.muted ? 0 : prefs.volume"
        :style="{ '--value': prefs.muted ? 0 : prefs.volume }"
        @input="onVolume"
        @keydown.stop
      />
    </div>

    <button v-if="pipSupported" type="button" class="ctl" aria-label="小窗播放" title="小窗播放" @click="emit('pip')">
      <AppIcon name="pip" :size="20" />
    </button>
    <button type="button" class="ctl" :aria-label="fullscreen ? '退出全屏' : '全屏'" :title="fullscreen ? '退出全屏 (H)' : '全屏 (H)'" @click="emit('fullscreen')">
      <AppIcon :name="fullscreen ? 'minimize' : 'maximize'" :size="20" />
    </button>
  </div>
</template>

<style scoped>
.controls {
  display: flex;
  align-items: center;
  gap: 6px;
  height: 52px;
  padding: 0 14px 6px;
  color: #fff;
}
.ctl {
  display: inline-flex;
  align-items: center;
  justify-content: center;
  gap: 7px;
  min-width: 38px;
  height: 38px;
  padding: 0 8px;
  border: 0;
  border-radius: 10px;
  background: none;
  color: inherit;
  font-family: inherit;
  font-size: 14px;
  font-weight: 600;
  cursor: pointer;
  opacity: .86;
  transition: opacity .18s, background-color .18s, transform .2s var(--dy-ease);
}
.ctl:hover { opacity: 1; background: rgba(255, 255, 255, .12); }
.ctl:active { transform: scale(.9); }
.time { margin-left: 6px; font-size: 13px; font-variant-numeric: tabular-nums; opacity: .86; }
.gap { flex: 1; }
.mini-switch {
  position: relative;
  width: 26px;
  height: 15px;
  border-radius: 8px;
  background: rgba(255, 255, 255, .28);
  transition: background-color .22s;
}
.mini-switch::after {
  content: '';
  position: absolute;
  top: 2px;
  left: 2px;
  width: 11px;
  height: 11px;
  border-radius: 50%;
  background: #fff;
  transition: transform .26s var(--dy-ease);
}
[aria-checked='true'] .mini-switch { background: var(--dy-red); }
[aria-checked='true'] .mini-switch::after { transform: translateX(11px); }

.speed { position: relative; }
.speed-menu {
  position: absolute;
  bottom: 46px;
  left: 50%;
  display: grid;
  width: 84px;
  margin-left: -42px;
  padding: 6px;
  border-radius: 14px;
  background: rgba(37, 37, 42, .96);
  backdrop-filter: blur(16px);
  transform-origin: bottom;
}
.speed-menu button {
  height: 34px;
  border: 0;
  border-radius: 9px;
  background: none;
  color: var(--dy-text-2);
  font-family: inherit;
  font-size: 14px;
  font-variant-numeric: tabular-nums;
  cursor: pointer;
}
.speed-menu button:hover { background: var(--dy-fill); color: #fff; }
.speed-menu [aria-checked='true'] { color: var(--dy-red-ink); font-weight: 700; }
.pop-enter-active, .pop-leave-active { transition: opacity .16s ease, transform .24s var(--dy-ease); }
.pop-enter-from, .pop-leave-to { opacity: 0; transform: translateY(8px) scale(.92); }

.volume { display: flex; align-items: center; }
.volume input {
  width: 0;
  height: 24px;
  margin: 0;
  appearance: none;
  background: linear-gradient(#fff, #fff) 0 50% / calc(var(--value) * 100%) 4px no-repeat,
    linear-gradient(rgba(255, 255, 255, .26), rgba(255, 255, 255, .26)) 0 50% / 100% 4px no-repeat;
  opacity: 0;
  cursor: pointer;
  transition: width .28s var(--dy-ease), opacity .2s, margin .28s var(--dy-ease);
}
.volume:is(:hover, :focus-within) input { width: 76px; margin: 0 8px 0 2px; opacity: 1; }
.volume input::-webkit-slider-thumb {
  appearance: none;
  width: 12px;
  height: 12px;
  border-radius: 50%;
  background: #fff;
}
.volume input::-moz-range-thumb { width: 12px; height: 12px; border: 0; border-radius: 50%; background: #fff; }
</style>
