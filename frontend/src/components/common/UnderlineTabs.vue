<script setup lang="ts">
import { nextTick, onBeforeUnmount, onMounted, reactive, ref, watch } from 'vue'

export interface TabItem {
  id: string
  label: string
  count?: number
}

const props = withDefaults(
  defineProps<{ modelValue: string; items: TabItem[]; label: string; size?: 'lg' | 'md' }>(),
  { size: 'lg' }
)
const emit = defineEmits<{ (e: 'update:modelValue', id: string): void }>()

const root = ref<HTMLDivElement | null>(null)
const line = reactive({ x: 0, visible: false })
let resizeObserver: ResizeObserver | null = null

function currentTab() {
  return root.value?.querySelector<HTMLElement>('[aria-selected="true"]') ?? null
}

/** 红色下划线跟着选中项滑动，并把它滚到可见范围内 */
function place(scroll = false) {
  const tab = currentTab()
  line.visible = Boolean(tab)
  if (!tab || !root.value) return
  line.x = tab.offsetLeft + tab.offsetWidth / 2
  if (scroll) {
    root.value.scrollTo({ left: line.x - root.value.clientWidth / 2, behavior: 'smooth' })
  }
}

function onKeydown(event: KeyboardEvent) {
  const step = ({ ArrowRight: 1, ArrowLeft: -1 } as Record<string, number>)[event.key]
  const index = props.items.findIndex((i) => i.id === props.modelValue)
  let next = -1
  if (step) next = (index + step + props.items.length) % props.items.length
  else if (event.key === 'Home') next = 0
  else if (event.key === 'End') next = props.items.length - 1
  if (next < 0 || !props.items[next]) return
  event.preventDefault()
  emit('update:modelValue', props.items[next].id)
  nextTick(() => currentTab()?.focus())
}

watch(() => [props.modelValue, props.items], () => nextTick(() => place(true)))

onMounted(() => {
  place()
  resizeObserver = new ResizeObserver(() => place())
  if (root.value) resizeObserver.observe(root.value)
})
onBeforeUnmount(() => resizeObserver?.disconnect())
</script>

<template>
  <div ref="root" class="u-tabs" :class="`is-${size}`" role="tablist" :aria-label="label" @keydown="onKeydown">
    <button
      v-for="(item, index) in items"
      :key="item.id"
      type="button"
      role="tab"
      class="u-tab"
      :aria-selected="item.id === modelValue"
      :tabindex="item.id === modelValue || (index === 0 && !line.visible) ? 0 : -1"
      @click="emit('update:modelValue', item.id)"
    >
      {{ item.label }}<span v-if="item.count !== undefined" class="u-count">{{ item.count }}</span>
    </button>
    <span
      v-show="line.visible"
      class="u-line"
      :style="{ transform: `translateX(${line.x}px) translateX(-50%)` }"
      aria-hidden="true"
    />
  </div>
</template>

<style scoped>
.u-tabs {
  position: relative;
  display: flex;
  gap: 26px;
  min-width: 0;
  overflow-x: auto;
  scrollbar-width: none;
}
.u-tabs::-webkit-scrollbar { display: none; }
.u-tab {
  flex-shrink: 0;
  height: 44px;
  padding: 0 2px;
  border: 0;
  background: none;
  color: var(--dy-text-2);
  font-family: inherit;
  font-size: 17px;
  font-weight: 500;
  white-space: nowrap;
  cursor: pointer;
  transition: color .2s;
}
.u-tab:hover { color: var(--dy-text-1); }
.u-tab[aria-selected="true"] { color: var(--dy-text-1); font-weight: 600; }
.is-md .u-tab { font-size: 15px; }
.u-count {
  margin-left: 5px;
  font-size: 12px;
  font-weight: 400;
  color: var(--dy-text-3);
  font-variant-numeric: tabular-nums;
}
.u-line {
  position: absolute;
  left: 0;
  bottom: 2px;
  width: 24px;
  height: 3px;
  border-radius: 2px;
  background: var(--dy-red);
  transition: transform .36s var(--dy-ease);
}
@media (max-width: 640px) {
  .u-tabs { gap: 22px; }
  .u-tab { font-size: 16px; }
}
</style>
