<script setup lang="ts">
import { computed, onUnmounted, ref, watch } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { xtokTasksApi, type XtokTask } from '@/api'
import AppIcon from '@/components/AppIcon.vue'

const props = defineProps<{ modelValue: boolean }>()
const emit = defineEmits<{ (e: 'update:modelValue', v: boolean): void }>()

const route = useRoute()
const router = useRouter()

const loading = ref(false)
const enabled = ref(false)
const running = ref(false)
const errorText = ref('')
const tasks = ref<XtokTask[]>([])
let timer: number | null = null

const activeCount = computed(
  () => tasks.value.filter((t) => t.status === 'pending' || t.status === 'running').length
)

const stateLabel = computed(() => {
  if (!enabled.value) return '未启用'
  if (!running.value) return '队列不可用'
  return activeCount.value > 0 ? `进行中 ${activeCount.value}` : '空闲'
})

function statusLabel(status: XtokTask['status']) {
  if (status === 'pending') return '等待中'
  if (status === 'running') return '下载中'
  if (status === 'success') return '已完成'
  return '失败'
}

function clearTimer() {
  if (timer !== null) {
    window.clearInterval(timer)
    timer = null
  }
}

function syncPolling() {
  if (props.modelValue && activeCount.value > 0) {
    if (timer === null) {
      timer = window.setInterval(() => {
        if (props.modelValue) loadTasks(true)
      }, 3000)
    }
  } else {
    clearTimer()
  }
}

async function loadTasks(silent = false) {
  if (!silent) loading.value = true
  try {
    const res = await xtokTasksApi.list()
    enabled.value = res.enabled
    running.value = res.running
    errorText.value = res.error || ''
    tasks.value = res.tasks || []
  } catch {
    // handled by interceptor
  } finally {
    if (!silent) loading.value = false
    syncPolling()
  }
}

function goPage(path: string) {
  emit('update:modelValue', false)
  if (route.path !== path) router.push(path)
}

watch(
  () => props.modelValue,
  (open) => {
    if (open) {
      loadTasks()
    } else {
      clearTimer()
    }
  }
)

onUnmounted(clearTimer)
</script>

<template>
  <el-dialog
    :model-value="modelValue"
    title="Xtok 远程下载队列"
    width="min(680px, 94vw)"
    align-center
    @update:model-value="(v: boolean) => emit('update:modelValue', v)"
  >
    <div class="xtok-toolbar">
      <div class="xtok-summary">
        <span class="status-dot" :class="{ 'is-running': activeCount > 0 }" />
        <span class="xtok-state">{{ stateLabel }}</span>
        <span class="xtok-count">共 {{ tasks.length }} 条</span>
      </div>
      <div class="xtok-actions">
        <el-button v-if="route.path !== '/'" size="small" @click="goPage('/')">任务主页</el-button>
        <el-button v-if="route.path !== '/poster'" size="small" @click="goPage('/poster')">本地视频</el-button>
        <el-button size="small" :loading="loading" @click="loadTasks()">
          <AppIcon name="refresh" :size="14" />
          <span class="btn-text">刷新</span>
        </el-button>
      </div>
    </div>

    <div v-loading="loading" class="xtok-body">
      <div v-if="!enabled" class="xtok-empty">
        尚未启用 Xtok 远程下载。请在容器环境变量中配置至少 24 位 ASCII 字符的 <code>XTOK_API_TOKEN</code> 并重建容器。
      </div>
      <div v-else-if="errorText" class="xtok-empty is-error">{{ errorText }}</div>
      <div v-else-if="!running" class="xtok-empty">
        Xtok 下载队列未启动，请检查 <code>/data/xtok-state</code> 持久化目录权限及容器日志。
      </div>
      <div v-else-if="tasks.length === 0" class="xtok-empty">
        暂无 Xtok 下载任务
      </div>
      <div v-else class="xtok-list">
        <div v-for="task in tasks" :key="task.id" class="xtok-item">
          <span class="xbadge" :class="`is-${task.status}`">{{ statusLabel(task.status) }}</span>
          <div class="xmain">
            <div class="xtitle" :title="task.title || task.id">{{ task.title || task.id }}</div>
            <div class="xmeta text-monospace">
              #{{ task.id }}
              <template v-if="task.status === 'success' && !task.playable"> · 文件不可用</template>
            </div>
            <div v-if="task.error" class="xerror">{{ task.error }}</div>
          </div>
        </div>
      </div>
    </div>
  </el-dialog>
</template>

<style scoped>
.xtok-toolbar {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 12px;
  padding-bottom: 12px;
  margin-bottom: 12px;
  border-bottom: 1px solid var(--dy-line);
}
.xtok-summary {
  display: flex;
  align-items: center;
  gap: 8px;
  font-size: 13px;
  color: var(--dy-text-2);
}
.xtok-state {
  color: #fff;
  font-weight: 500;
}
.xtok-count {
  color: var(--dy-text-3);
}
.xtok-actions {
  display: flex;
  align-items: center;
  gap: 8px;
  flex-shrink: 0;
}
.btn-text {
  margin-left: 4px;
}
.xtok-body {
  min-height: 180px;
  max-height: 58vh;
  overflow-y: auto;
}
.xtok-empty {
  padding: 40px 16px;
  text-align: center;
  color: var(--dy-text-3);
  font-size: 13px;
  line-height: 1.7;
}
.xtok-empty.is-error {
  color: var(--dy-red);
}
.xtok-empty code {
  padding: 1px 5px;
  border-radius: 4px;
  background: var(--dy-bg);
  color: var(--dy-text-1);
}
.xtok-list {
  display: flex;
  flex-direction: column;
  gap: 6px;
}
.xtok-item {
  display: flex;
  align-items: flex-start;
  gap: 12px;
  padding: 10px 12px;
  border-radius: 10px;
  background: rgba(255, 255, 255, 0.04);
  transition: background-color 0.15s ease;
}
.xtok-item:hover {
  background: rgba(255, 255, 255, 0.07);
}
.xbadge {
  flex-shrink: 0;
  margin-top: 2px;
  font-size: 11px;
  font-weight: 600;
  padding: 2px 8px;
  border-radius: 999px;
  background: rgba(255, 255, 255, 0.08);
  color: var(--dy-text-2);
}
.xbadge.is-pending {
  background: rgba(255, 171, 0, 0.14);
  color: var(--dy-amber);
}
.xbadge.is-running {
  background: rgba(37, 244, 238, 0.14);
  color: var(--dy-cyan, #25f4ee);
}
.xbadge.is-success {
  background: rgba(0, 196, 140, 0.14);
  color: var(--dy-green);
}
.xbadge.is-failed {
  background: rgba(254, 44, 85, 0.14);
  color: var(--dy-red);
}
.xmain {
  flex: 1;
  min-width: 0;
}
.xtitle {
  font-size: 13px;
  color: var(--dy-text-1);
  white-space: nowrap;
  overflow: hidden;
  text-overflow: ellipsis;
}
.xmeta {
  font-size: 11px;
  color: var(--dy-text-3);
  margin-top: 2px;
}
.xerror {
  margin-top: 4px;
  font-size: 12px;
  color: var(--dy-red);
  overflow-wrap: anywhere;
}
@media (max-width: 560px) {
  .xtok-toolbar {
    flex-wrap: wrap;
  }
}
</style>
