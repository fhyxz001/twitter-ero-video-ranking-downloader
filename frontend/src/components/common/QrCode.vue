<script setup lang="ts">
import { computed } from 'vue'
import { encode } from 'uqr'

const props = defineProps<{ text: string; label: string }>()

const QUIET_ZONE = 3

// 一个 path 画完所有模块，不拼接 HTML
const code = computed(() => {
  const { data, size } = encode(props.text, { ecc: 'M', border: 0 })
  let path = ''
  data.forEach((row, y) =>
    row.forEach((dark, x) => {
      if (dark) path += `M${x + QUIET_ZONE} ${y + QUIET_ZONE}h1v1h-1z`
    })
  )
  return { path, box: size + QUIET_ZONE * 2 }
})
</script>

<template>
  <svg class="qr" :viewBox="`0 0 ${code.box} ${code.box}`" role="img" :aria-label="label" shape-rendering="crispEdges">
    <rect width="100%" height="100%" fill="#fff" />
    <path :d="code.path" fill="#000" />
  </svg>
</template>

<style scoped>
.qr { display: block; width: 100%; height: auto; border-radius: 12px; }
</style>
