import { shallowReactive, shallowRef, watch } from 'vue'

const DEFAULT_RATIO = 1.25
const MIN_RATIO = 0.56
const MAX_RATIO = 1.6
/** 标题与作者行约占列宽的比例 */
const FOOTER = 0.36

/**
 * 最短列瀑布流。已经排好的卡片不再换列，追加内容时不会跳动；
 * 只有筛选、排序等大幅变化才整体重排。
 */
export function useMasonry<T extends { id: string }>(items: () => T[], columnCount: () => number) {
  const columns = shallowRef<T[][]>([])
  /** 封面高宽比，加载前用默认值占位 */
  const ratios = shallowReactive(new Map<string, number>())
  const assigned = new Map<string, number>()
  let heights: number[] = []
  let previous: string[] = []

  const ratioOf = (id: string) => ratios.get(id) ?? DEFAULT_RATIO

  function canKeep(next: T[], count: number): boolean {
    if (heights.length !== count) return false
    const nextIds = new Set(next.map((i) => i.id))
    const kept = previous.filter((id) => nextIds.has(id))
    if (previous.length - kept.length > 2) return false
    return kept.every((id, index) => next[index]?.id === id)
  }

  function layout() {
    const next = items()
    const count = Math.max(1, columnCount())
    if (!canKeep(next, count)) {
      assigned.clear()
      heights = Array(count).fill(0)
    }
    const cols: T[][] = Array.from({ length: count }, () => [])
    for (const item of next) {
      let col = assigned.get(item.id)
      if (col === undefined) {
        col = heights.indexOf(Math.min(...heights))
        assigned.set(item.id, col)
        heights[col] += ratioOf(item.id) + FOOTER
      }
      cols[col].push(item)
    }
    previous = next.map((i) => i.id)
    columns.value = cols
  }

  function setRatio(id: string, naturalRatio: number) {
    const ratio = Math.min(MAX_RATIO, Math.max(MIN_RATIO, naturalRatio))
    const col = assigned.get(id)
    if (col !== undefined) heights[col] += ratio - ratioOf(id)
    ratios.set(id, ratio)
  }

  /** 换榜单时丢掉旧内容的尺寸，避免长时间浏览后越积越多 */
  function clear() {
    ratios.clear()
    assigned.clear()
    heights = []
    previous = []
  }

  watch([items, columnCount], layout, { immediate: true })

  return { columns, ratioOf, setRatio, clear }
}
