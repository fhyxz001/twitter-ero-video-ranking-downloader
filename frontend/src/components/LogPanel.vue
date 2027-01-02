<script setup lang="ts">
import { computed, nextTick, onMounted, ref, watch } from 'vue'
import { useStatusStore } from '@/stores/status'
import { copyText } from '@/utils/clipboard'
import AppIcon from '@/components/AppIcon.vue'

type Level = 'error' | 'warn' | 'success' | 'info'

const statusStore = useStatusStore()
const collapsed = ref(false)
const logEl = ref<HTMLDivElement | null>(null)
/** 用户往上翻看旧日志时，不再强行拉回底部 */
const following = ref(true)

function levelOf(line: string): Level {
  if (/(失败(?!\s*0(?:\D|$))|错误|异常|error|failed|traceback)/i.test(line)) return 'error'
  if (/(任务完成|本轮任务完成|启动完成|已保存|已替换|已删除|下载完成|正常)/.test(line)) return 'success'
  if (/(跳过(?!\s*0(?:\D|$))|警告|warning|warn|取消)/.test(line)) return 'warn'
  return /(完成|成功|已下载)/.test(line) ? 'success' : 'info'
}

const entries = computed(() => statusStore.logs.map((text) => ({ text, level: levelOf(text) })))
const errCount = computed(() => entries.value.filter((l) => l.level === 'error').length)
const warnCount = computed(() => entries.value.filter((l) => l.level === 'warn').length)

function onScroll() {
  const el = logEl.value
  if (el) following.value = el.scrollHeight - el.scrollTop - el.clientHeight < 32
}

async function toBottom() {
  await nextTick()
  const el = logEl.value
  if (el) el.scrollTop = el.scrollHeight
}

watch(() => statusStore.logs, () => following.value && toBottom())
watch(collapsed, (value) => !value && toBottom())
onMounted(toBottom)
</script>

<template>
  <section class="log" aria-label="日志">
    <header>
      <AppIcon name="terminal" :size="17" />
      <h2>日志</h2>
      <span class="badge">{{ entries.length }}</span>
      <span v-if="warnCount" class="badge is-warn">跳过 {{ warnCount }}</span>
      <span v-if="errCount" class="badge is-bad">失败 {{ errCount }}</span>
      <span class="gap" />
      <button type="button" class="icon-btn" title="复制日志" aria-label="复制日志" :disabled="!entries.length" @click="copyText(statusStore.logs.join('\n'))">
        <AppIcon name="copy" :size="16" />
      </button>
      <button type="button" class="icon-btn" :aria-label="collapsed ? '展开日志' : '收起日志'" :aria-expanded="!collapsed" @click="collapsed = !collapsed">
        <AppIcon class="arrow" name="chevron-up" :size="17" />
      </button>
    </header>

    <div class="dy-collapse" :class="{ 'is-open': !collapsed }">
      <div class="wrap">
        <div ref="logEl" class="lines text-monospace" tabindex="0" role="log" aria-label="日志内容" @scroll.passive="onScroll">
          <p v-if="!entries.length" class="empty">暂无日志</p>
          <p v-for="(entry, index) in entries" :key="index" :class="`is-${entry.level}`">{{ entry.text }}</p>
        </div>
        <Transition name="fade">
          <button v-if="!following" type="button" class="latest" @click="toBottom"><AppIcon name="chevron-down" :size="14" />最新</button>
        </Transition>
      </div>
    </div>
  </section>
</template>

<style scoped>
.log { border-radius: var(--dy-radius-lg); background: var(--dy-surface); overflow: hidden; }
header { display: flex; align-items: center; gap: 9px; height: 52px; padding: 0 14px 0 22px; color: var(--dy-text-2); }
h2 { margin: 0; font-size: 15px; font-weight: 600; color: #fff; }
.gap { flex: 1; }
.arrow { transition: transform .34s var(--dy-ease); }
[aria-expanded='false'] .arrow { transform: rotate(180deg); }
.wrap { position: relative; }
.lines { height: 320px; padding: 12px 22px; overflow: auto; overscroll-behavior: contain; background: #0b0b0d; font-size: 12.5px; line-height: 1.75; }
.lines p { margin: 0; color: rgba(255, 255, 255, .74); white-space: pre-wrap; overflow-wrap: anywhere; }
.lines .is-error { color: var(--dy-red-ink); }
.lines .is-warn { color: var(--dy-gold); }
.lines .is-success { color: #7ef6f1; }
.lines .empty { padding-top: 120px; text-align: center; color: var(--dy-text-3); font-family: inherit; }
.latest { position: absolute; right: 18px; bottom: 14px; display: inline-flex; align-items: center; gap: 4px; height: 32px; padding: 0 12px; border: 0; border-radius: 16px; background: var(--dy-surface-high); color: #fff; font-family: inherit; font-size: 12px; font-weight: 600; cursor: pointer; box-shadow: 0 6px 20px rgba(0, 0, 0, .5); }
@media (max-width: 640px) {
  header { padding: 0 6px 0 14px; }
  .lines { height: 280px; padding: 10px 14px; font-size: 12px; }
}
</style>
