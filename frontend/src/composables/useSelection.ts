import { computed, reactive, ref } from 'vue'
import { useMediaQuery } from '@/composables/useMediaQuery'

/**
 * 卡片多选。鼠标悬停时直接显示勾选框；触屏没有悬停，先点「选择」进入选择模式，
 * 平时封面上不放勾选框，点卡片就是播放。
 */
export function useSelection(visibleIds: () => string[]) {
  const ids = ref<Set<string>>(new Set())
  const mode = ref(false)
  const touch = useMediaQuery('(hover: none)')

  const all = computed(() => {
    const list = visibleIds()
    return list.length > 0 && list.every((id) => ids.value.has(id))
  })
  /** 批量操作条是否出现 */
  const active = computed(() => mode.value || ids.value.size > 0)

  const has = (id: string) => ids.value.has(id)
  const set = (next: Iterable<string>) => {
    ids.value = new Set(next)
  }
  function toggle(id: string) {
    const next = new Set(ids.value)
    if (!next.delete(id)) next.add(id)
    ids.value = next
  }
  function toggleAll() {
    set(all.value ? [] : [...ids.value, ...visibleIds()])
  }
  function clear() {
    set([])
    mode.value = false
  }

  return reactive({ ids, mode, touch, all, active, has, set, toggle, toggleAll, clear })
}

export type Selection = ReturnType<typeof useSelection>
