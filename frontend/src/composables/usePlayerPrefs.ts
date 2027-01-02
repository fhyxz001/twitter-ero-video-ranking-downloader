import { reactive, watch } from 'vue'
import { readPref, writePref } from '@/utils/storage'

export const SPEEDS = [0.75, 1, 1.25, 1.5, 2, 3]

const KEYS = {
  muted: 'dy_player_muted',
  rate: 'dy_player_rate',
  volume: 'dy_player_volume',
  autoNext: 'dy_player_auto_next',
}

function numberPref(key: string, fallback: number, min: number, max: number) {
  const value = Number(readPref(key) || NaN)
  return Number.isFinite(value) ? Math.min(max, Math.max(min, value)) : fallback
}

// 全站共用一份：从卡片、刷片模式进入播放器时静音和倍速保持一致
const prefs = reactive({
  muted: readPref(KEYS.muted) === '1',
  rate: numberPref(KEYS.rate, 1, 0.5, 3),
  volume: numberPref(KEYS.volume, 1, 0, 1),
  autoNext: readPref(KEYS.autoNext) === '1',
})

watch(() => prefs.muted, (v) => writePref(KEYS.muted, v ? '1' : '0'))
watch(() => prefs.rate, (v) => writePref(KEYS.rate, String(v)))
watch(() => prefs.volume, (v) => writePref(KEYS.volume, String(v)))
watch(() => prefs.autoNext, (v) => writePref(KEYS.autoNext, v ? '1' : '0'))

export function usePlayerPrefs() {
  return prefs
}
