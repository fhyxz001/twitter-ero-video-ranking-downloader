<script setup lang="ts">
import { computed, nextTick, ref, watch } from 'vue'
import { ElMessage } from 'element-plus'
import { useStatusStore } from '@/stores/status'
import AppIcon from '@/components/AppIcon.vue'

interface ParsedLog {
  id: number
  text: string
  level: 'error' | 'warn' | 'success' | 'info'
}

const statusStore = useStatusStore()
const collapsed = ref(false)
const logEl = ref<HTMLDivElement | null>(null)

const logsList = computed<ParsedLog[]>(() => {
  const raw = statusStore.logs || []
  return raw.map((line, index) => {
    let level: ParsedLog['level'] = 'info'
    if (/(失败(?!\s*0(?:\D|$))|错误|异常|error|failed|traceback)/i.test(line)) {
      level = 'error'
    } else if (/(任务完成|本轮任务完成|启动完成|已保存|已替换|已删除|下载完成|正常)/.test(line)) {
      level = 'success'
    } else if (/(跳过(?!\s*0(?:\D|$))|警告|warning|warn|取消)/.test(line)) {
      level = 'warn'
    } else if (/(完成|成功|已下载)/.test(line)) {
      level = 'success'
    }
    return { id: index, text: line, level }
  })
})

const errCount = computed(() => logsList.value.filter((l) => l.level === 'error').length)
const warnCount = computed(() => logsList.value.filter((l) => l.level === 'warn').length)
const logsText = computed(() => (statusStore.logs || []).join('\n'))
const isRunning = computed(() => statusStore.runtimeState.is_running)

watch(logsText, async () => {
  await nextTick()
  if (logEl.value) {
    logEl.value.scrollTop = logEl.value.scrollHeight
  }
})

async function copyLogs() {
  if (!logsText.value) {
    ElMessage.info('暂无日志')
    return
  }
  try {
    await navigator.clipboard.writeText(logsText.value)
    ElMessage.success('已复制')
  } catch {
    const ta = document.createElement('textarea')
    ta.value = logsText.value
    document.body.appendChild(ta)
    ta.select()
    document.execCommand('copy')
    document.body.removeChild(ta)
    ElMessage.success('已复制')
  }
}
</script>

<template>
  <section class="log-panel-card" :class="{ 'is-collapsed': collapsed }">
    <header class="log-header" @click="collapsed = !collapsed">
      <div class="log-title-row">
        <AppIcon name="terminal" :size="14" class="log-icon" />
        <span class="log-title">日志</span>
        <span class="status-dot" :class="{ 'is-running': isRunning }" />
        <span class="log-count text-monospace">{{ logsList.length }}</span>
        <span v-if="warnCount > 0" class="level-dot is-warn" :title="`${warnCount} 条警告/跳过`">
          <i />{{ warnCount }}
        </span>
        <span v-if="errCount > 0" class="level-dot is-err" :title="`${errCount} 条错误/失败`">
          <i />{{ errCount }}
        </span>
      </div>
      <div class="log-actions" @click.stop>
        <button type="button" class="icon-btn" title="复制日志" aria-label="复制日志" @click="copyLogs">
          <AppIcon name="copy" :size="14" />
        </button>
        <button
          type="button"
          class="icon-btn"
          :title="collapsed ? '展开' : '收起'"
          :aria-label="collapsed ? '展开日志' : '收起日志'"
          @click="collapsed = !collapsed"
        >
          <AppIcon :name="collapsed ? 'chevron-down' : 'chevron-up'" :size="14" />
        </button>
      </div>
    </header>

    <div v-show="!collapsed" ref="logEl" class="log-body text-monospace">
      <div v-if="logsList.length === 0" class="log-empty">暂无日志</div>
      <div
        v-for="entry in logsList"
        :key="entry.id"
        class="log-line"
        :class="`is-${entry.level}`"
      >
        <span class="log-ln">{{ entry.id + 1 }}</span>
        <span class="log-text">{{ entry.text }}</span>
      </div>
    </div>
  </section>
</template>

<style scoped>
.log-panel-card {
  width: 100%;
  height: 100%;
  display: flex;
  flex-direction: column;
  background: var(--dy-surface);
  border-radius: 12px;
  overflow: hidden;
}
.log-panel-card.is-collapsed {
  height: auto;
}

.log-header {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 12px;
  padding: 10px 14px;
  border-bottom: 1px solid var(--dy-line);
  cursor: pointer;
  user-select: none;
  flex-shrink: 0;
}
.log-panel-card.is-collapsed .log-header {
  border-bottom: none;
}

.log-title-row {
  display: flex;
  align-items: center;
  gap: 8px;
}
.log-icon {
  color: var(--dy-text-2);
}
.log-title {
  font-size: 13px;
  font-weight: 600;
  color: var(--dy-text-1);
}
.log-count {
  font-size: 11.5px;
  color: var(--dy-text-3);
}

.level-dot {
  display: inline-flex;
  align-items: center;
  gap: 4px;
  font-size: 11px;
  font-variant-numeric: tabular-nums;
}
.level-dot i {
  display: inline-block;
  width: 6px;
  height: 6px;
  border-radius: 50%;
}
.level-dot.is-warn {
  color: var(--dy-amber);
}
.level-dot.is-warn i {
  background: var(--dy-amber);
}
.level-dot.is-err {
  color: var(--dy-red);
}
.level-dot.is-err i {
  background: var(--dy-red);
}

.log-actions {
  display: flex;
  align-items: center;
  gap: 4px;
}

.icon-btn {
  width: 28px;
  height: 28px;
  border: none;
  border-radius: 6px;
  background: transparent;
  color: var(--dy-text-2);
  display: inline-flex;
  align-items: center;
  justify-content: center;
  cursor: pointer;
}
.icon-btn:hover {
  background: rgba(255, 255, 255, 0.08);
  color: #fff;
}

.log-body {
  flex: 1;
  min-height: 0;
  overflow: auto;
  background: var(--dy-terminal);
  padding: 8px 0;
  font-size: 12.5px;
  line-height: 1.62;
}

.log-empty {
  height: 100%;
  min-height: 72px;
  display: flex;
  align-items: center;
  justify-content: center;
  color: var(--dy-text-3);
  font-size: 12.5px;
}

.log-line {
  display: flex;
  gap: 12px;
  padding: 1px 14px;
}
.log-line:hover {
  background: rgba(255, 255, 255, 0.03);
}
.log-ln {
  flex-shrink: 0;
  width: 26px;
  text-align: right;
  color: rgba(255, 255, 255, 0.22);
  user-select: none;
}
.log-text {
  white-space: pre-wrap;
  word-break: break-all;
  color: rgba(255, 255, 255, 0.78);
}
.log-line.is-error .log-text {
  color: #fe2c55;
}
.log-line.is-warn .log-text {
  color: #ffab00;
}
.log-line.is-success .log-text {
  color: #00c48c;
}
</style>
