<script setup lang="ts">
import { computed } from 'vue'
import { useStatusStore } from '@/stores/status'
import AppIcon, { type IconName } from '@/components/AppIcon.vue'

export interface StatusLight {
  id: string
  icon: IconName
  label: string
  tone: '' | 'is-ok' | 'is-bad' | 'is-busy'
  hint: string
}

const props = defineProps<{
  autoDownload: boolean
  cron: string
  sourceLabel: string
  rangeLabel: string
  maxDaily: number
  lights: StatusLight[]
}>()
const emit = defineEmits<{ (e: 'light', id: string): void }>()

const RADIUS = 32
const LENGTH = 2 * Math.PI * RADIUS

const statusStore = useStatusStore()
const isRunning = computed(() => statusStore.runtimeState.is_running)

const counts = computed(() => {
  const p = statusStore.runtimeState.progress
  if (isRunning.value && p) return { success: p.success, skipped: p.skipped, failed: p.failed, total: p.total, done: p.done, current: p.current }
  const text = statusStore.runtimeState.last_result || ''
  const pick = (re: RegExp) => Number(text.match(re)?.[1] || 0)
  const success = pick(/成功\s*(\d+)/)
  const skipped = pick(/跳过\s*(\d+)/)
  const failed = pick(/失败\s*(\d+)/)
  return { success, skipped, failed, total: success + skipped + failed, done: success + failed, current: '' }
})

const LEGEND = [
  { key: 'success', label: '成功', color: 'var(--dy-cyan)' },
  { key: 'skipped', label: '跳过', color: '#6f6f7b' },
  { key: 'failed', label: '失败', color: 'var(--dy-red)' },
] as const

const segments = computed(() => {
  const c = counts.value
  if (isRunning.value) {
    const ratio = c.total > 0 ? Math.min(1, c.done / c.total) : 0.25
    return [{ key: 'progress', color: 'var(--dy-cyan)', dash: `${ratio * LENGTH} ${LENGTH}`, offset: 0, unknown: c.total === 0 }]
  }
  const parts = LEGEND.filter((p) => c[p.key] > 0)
  let offset = 0
  return parts.map((p) => {
    const length = (c[p.key] / c.total) * LENGTH
    const visible = parts.length > 1 ? Math.max(1, length - 3) : length
    const segment = { key: p.key, color: p.color, dash: `${visible} ${LENGTH}`, offset: -offset, unknown: false }
    offset += length
    return segment
  })
})

/** 2026-12-01 03:00:00 → 12-01 03:00 */
function shortTime(text: string | null | undefined) {
  return text?.match(/^\d{4}-(\d\d-\d\d \d\d:\d\d)/)?.[1] ?? (text || '—')
}
const lastTime = computed(() => shortTime(statusStore.runtimeState.last_run_time))
const nextTime = computed(() => (props.autoDownload ? shortTime(statusStore.nextRunTime) : '已暂停'))
const chips = computed(() =>
  [props.sourceLabel, props.rangeLabel, `最多 ${props.maxDaily} 个`, props.autoDownload ? props.cron : ''].filter(Boolean)
)
</script>

<template>
  <section class="strip" aria-label="任务概览">
    <div class="donut">
      <div class="donut-box">
        <svg width="80" height="80" viewBox="0 0 80 80" aria-hidden="true">
          <circle cx="40" cy="40" :r="RADIUS" fill="none" stroke="rgba(255, 255, 255, .09)" stroke-width="7" />
          <circle
            v-for="seg in segments"
            :key="seg.key"
            class="donut-arc"
            :class="{ 'is-unknown': seg.unknown }"
            cx="40"
            cy="40"
            :r="RADIUS"
            fill="none"
            :stroke="seg.color"
            stroke-width="7"
            :stroke-dasharray="seg.dash"
            :stroke-dashoffset="seg.offset"
            transform="rotate(-90 40 40)"
          />
        </svg>
        <div class="donut-text">
          <strong :class="{ 'is-long': isRunning && counts.total >= 100 }">
            {{ isRunning ? (counts.total ? `${counts.done}/${counts.total}` : '…') : counts.total ? counts.success : '—' }}
          </strong>
          <span>{{ isRunning ? '进行中' : counts.total ? '成功' : '待命' }}</span>
        </div>
      </div>
      <ul class="legend">
        <li v-for="item in LEGEND" :key="item.key"><i :style="{ background: item.color }" />{{ item.label }}<b>{{ counts[item.key] }}</b></li>
      </ul>
    </div>

    <div class="timeline">
      <div class="tl-row">
        <div><span>上次</span><b>{{ lastTime }}</b></div>
        <div class="tl-track" :class="{ 'is-running': isRunning, 'is-off': !autoDownload }" aria-hidden="true"><i /><i /><i /></div>
        <div class="is-right"><span>{{ autoDownload ? '下次' : '定时' }}</span><b>{{ nextTime }}</b></div>
      </div>
      <div v-if="isRunning && counts.current" class="tl-current">正在处理 {{ counts.current }}</div>
      <div v-else class="tl-chips"><span v-for="chip in chips" :key="chip" class="badge">{{ chip }}</span></div>
    </div>

    <div class="lights" aria-label="运行状态">
      <button v-for="light in lights" :key="light.id" type="button" class="light" :class="light.tone" :title="light.hint" @click="emit('light', light.id)">
        <AppIcon :name="light.tone === 'is-busy' ? 'loader' : light.icon" :size="15" :class="{ spin: light.tone === 'is-busy' }" />
        <span>{{ light.label }}</span>
        <i aria-hidden="true" />
        <span class="sr-only">{{ light.tone === 'is-ok' ? '正常' : light.tone === 'is-bad' ? '需要处理' : '' }}</span>
      </button>
    </div>
  </section>
</template>

<style scoped>
.strip { display: flex; align-items: center; gap: 32px; padding: 18px 22px; border-radius: var(--dy-radius-lg); background: var(--dy-surface); }
.donut { display: flex; align-items: center; gap: 18px; flex-shrink: 0; }
.donut-box { position: relative; width: 80px; height: 80px; }
.donut-box svg { display: block; }
.donut-arc { transition: stroke-dasharray .7s var(--dy-ease), stroke-dashoffset .7s var(--dy-ease); }
.donut-arc.is-unknown { transform-origin: 40px 40px; animation: dy-spin 1.2s linear infinite; }
.donut-text { position: absolute; inset: 0; display: grid; align-content: center; justify-items: center; }
.donut-text strong { font-size: 18px; line-height: 20px; font-variant-numeric: tabular-nums; }
.donut-text strong.is-long { font-size: 13px; }
.donut-text span { font-size: 11px; color: var(--dy-text-3); }
.legend { display: grid; gap: 5px; margin: 0; padding: 0; list-style: none; font-size: 13px; color: var(--dy-text-2); }
.legend li { display: flex; align-items: center; gap: 7px; }
.legend i { width: 8px; height: 8px; border-radius: 50%; }
.legend b { color: #fff; font-variant-numeric: tabular-nums; }

.timeline { flex: 1; min-width: 0; display: grid; gap: 12px; }
.tl-row { display: flex; align-items: center; gap: 16px; }
.tl-row div:not(.tl-track) { display: grid; flex-shrink: 0; }
.tl-row .is-right { text-align: right; }
.tl-row span { font-size: 12px; color: var(--dy-text-3); }
.tl-row b { font-size: 15px; font-variant-numeric: tabular-nums; }
.tl-track { flex: 1; display: flex; align-items: center; justify-content: space-between; background: linear-gradient(var(--dy-line-strong), var(--dy-line-strong)) center / 100% 2px no-repeat; }
.tl-track i { width: 9px; height: 9px; border-radius: 50%; background: #6f6f7b; box-shadow: 0 0 0 4px var(--dy-surface); }
.tl-track i:first-child { background: var(--dy-cyan); }
.tl-track i:nth-child(2) { width: 12px; height: 12px; background: #fff; }
.tl-track.is-running i:nth-child(2) { background: var(--dy-red); animation: beat 1.2s ease-in-out infinite; }
.tl-track.is-off i:last-child { background: var(--dy-line-strong); }
@keyframes beat { 50% { transform: scale(1.35); } }
.tl-chips { display: flex; flex-wrap: wrap; gap: 6px; }
.tl-chips .badge { height: 24px; font-size: 12px; font-weight: 500; }
.tl-current { overflow: hidden; font-size: 13px; color: var(--dy-cyan); text-overflow: ellipsis; white-space: nowrap; }

.lights { display: grid; grid-template-columns: repeat(3, minmax(92px, auto)); gap: 8px; flex-shrink: 0; }
.light {
  display: flex;
  align-items: center;
  gap: 7px;
  height: 36px;
  padding: 0 11px;
  border: 0;
  border-radius: 10px;
  background: var(--dy-fill-subtle);
  color: var(--dy-text-2);
  font-family: inherit;
  font-size: 13px;
  white-space: nowrap;
  cursor: pointer;
  transition: background-color .18s, color .18s, transform .2s var(--dy-ease);
}
.light:hover { background: var(--dy-fill-hover); color: #fff; }
.light:active { transform: scale(.95); }
.light i { width: 7px; height: 7px; margin-left: auto; border-radius: 50%; background: var(--dy-text-4); transition: background-color .2s; }
.light.is-ok { color: #fff; }
.light.is-ok i { background: var(--dy-cyan); }
.light.is-bad { color: var(--dy-red-ink); }
.light.is-bad i { background: var(--dy-red); }

@media (max-width: 1080px) {
  .strip { flex-wrap: wrap; gap: 20px 28px; }
  .lights { width: 100%; grid-template-columns: repeat(6, minmax(0, 1fr)); }
}
@media (max-width: 820px) { .lights { grid-template-columns: repeat(3, minmax(0, 1fr)); } }
@media (max-width: 640px) {
  .strip { flex-direction: column; align-items: stretch; gap: 18px; padding: 16px 14px; }
  .legend { flex: 1; grid-template-columns: repeat(3, 1fr); text-align: center; }
  .legend li { flex-direction: column-reverse; gap: 2px; font-size: 12px; }
  .legend i { order: -1; width: 14px; height: 3px; border-radius: 2px; }
  .legend b { font-size: 18px; line-height: 22px; }
  .light { height: 40px; justify-content: center; padding: 0 6px; }
  .light i { margin: 0; }
}
</style>
