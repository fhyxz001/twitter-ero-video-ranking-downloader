<script setup lang="ts">
import { computed } from 'vue'

/** progress 为 null 时表示进度未知，显示旋转的短弧 */
const props = withDefaults(defineProps<{ progress: number | null; size?: number; stroke?: number }>(), {
  size: 22,
  stroke: 2.4,
})
const radius = computed(() => 12 - props.stroke / 2)
const length = computed(() => 2 * Math.PI * radius.value)
const dash = computed(() => {
  const ratio = props.progress === null ? 0.28 : Math.min(1, Math.max(0.02, props.progress))
  return `${ratio * length.value} ${length.value}`
})
</script>

<template>
  <span class="ring" :style="{ width: `${size}px`, height: `${size}px` }">
    <svg viewBox="0 0 24 24" aria-hidden="true" :class="{ spin: progress === null }">
      <circle cx="12" cy="12" :r="radius" fill="none" stroke="rgba(255, 255, 255, .22)" :stroke-width="stroke" />
      <circle
        class="ring-value"
        cx="12"
        cy="12"
        :r="radius"
        fill="none"
        stroke="var(--dy-cyan)"
        :stroke-width="stroke"
        stroke-linecap="round"
        :stroke-dasharray="dash"
        transform="rotate(-90 12 12)"
      />
    </svg>
    <slot />
  </span>
</template>

<style scoped>
.ring { position: relative; display: inline-grid; place-items: center; flex-shrink: 0; }
svg { position: absolute; inset: 0; width: 100%; height: 100%; }
.ring-value { transition: stroke-dasharray .6s linear; }
</style>
