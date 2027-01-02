<script setup lang="ts">
import { nextTick, onBeforeUnmount, onMounted, reactive, ref, watch } from 'vue'

const props = defineProps<{
  modelValue: string
  items: { id: string; label: string }[]
  label: string
  small?: boolean
}>()
const emit = defineEmits<{ (e: 'update:modelValue', id: string): void }>()

const root = ref<HTMLDivElement | null>(null)
const thumb = reactive({ x: 0, y: 0, width: 0, height: 0 })
let resizeObserver: ResizeObserver | null = null

const checked = () => root.value?.querySelector<HTMLElement>('[aria-checked="true"]') ?? null

function place() {
  const el = checked()
  thumb.width = el?.offsetWidth ?? 0
  if (!el) return
  thumb.x = el.offsetLeft
  thumb.y = el.offsetTop
  thumb.height = el.offsetHeight
}

function onKeydown(event: KeyboardEvent) {
  const step = ({ ArrowRight: 1, ArrowDown: 1, ArrowLeft: -1, ArrowUp: -1 } as Record<string, number>)[event.key]
  if (!step || !props.items.length) return
  event.preventDefault()
  const index = props.items.findIndex((i) => i.id === props.modelValue)
  emit('update:modelValue', props.items[(index + step + props.items.length) % props.items.length].id)
  nextTick(() => checked()?.focus())
}

watch(() => [props.modelValue, props.items], () => nextTick(place))

onMounted(() => {
  place()
  resizeObserver = new ResizeObserver(place)
  if (root.value) resizeObserver.observe(root.value)
})
onBeforeUnmount(() => resizeObserver?.disconnect())
</script>

<template>
  <div ref="root" class="seg" :class="{ 'is-small': small }" role="radiogroup" :aria-label="label" @keydown="onKeydown">
    <span
      v-show="thumb.width"
      class="seg-thumb"
      :style="{ transform: `translate(${thumb.x}px, ${thumb.y}px)`, width: `${thumb.width}px`, height: `${thumb.height}px` }"
      aria-hidden="true"
    />
    <button
      v-for="(item, index) in items"
      :key="item.id"
      type="button"
      role="radio"
      class="seg-btn"
      :aria-checked="item.id === modelValue"
      :tabindex="item.id === modelValue || (index === 0 && !thumb.width) ? 0 : -1"
      @click="emit('update:modelValue', item.id)"
    >{{ item.label }}</button>
  </div>
</template>

<style scoped>
.seg {
  position: relative;
  display: inline-flex;
  flex-wrap: wrap;
  gap: 2px;
  padding: 3px;
  max-width: 100%;
  border-radius: 10px;
  background: var(--dy-fill-subtle);
}
.seg-thumb {
  position: absolute;
  top: 0;
  left: 0;
  border-radius: 8px;
  background: var(--dy-fill-strong);
  transition: transform .3s var(--dy-ease), width .3s var(--dy-ease);
}
.seg-btn {
  position: relative;
  height: 30px;
  padding: 0 13px;
  border: 0;
  border-radius: 8px;
  background: none;
  color: var(--dy-text-2);
  font-family: inherit;
  font-size: 13px;
  font-weight: 500;
  white-space: nowrap;
  cursor: pointer;
  transition: color .2s;
}
.seg-btn:hover, .seg-btn[aria-checked="true"] { color: var(--dy-text-1); }
.seg-btn[aria-checked="true"] { font-weight: 600; }
.is-small .seg-btn { height: 26px; padding: 0 9px; font-size: 12px; }
@media (max-width: 640px) {
  .seg-btn { height: 36px; }
  .is-small .seg-btn { height: 34px; }
}
</style>
