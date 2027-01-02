<script setup lang="ts">
import { computed, nextTick, ref, watch } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { useQueueStore } from '@/stores/queue'
import { afterLayersSettled, useBackLayer } from '@/composables/useBackLayer'
import { useIsPhone } from '@/composables/useMediaQuery'
import { fmtSize } from '@/utils/format'
import StatePanel from '@/components/common/StatePanel.vue'
import UnderlineTabs from '@/components/common/UnderlineTabs.vue'
import FeedPlayerOverlay from '@/components/player/FeedPlayerOverlay.vue'
import type { FeedItem } from '@/components/player/types'
import QueueItem from '@/components/queue/QueueItem.vue'

type Filter = 'all' | 'active' | 'success' | 'failed'

const props = defineProps<{ modelValue: boolean }>()
const emit = defineEmits<{ (e: 'update:modelValue', open: boolean): void }>()

const queue = useQueueStore()
const route = useRoute()
const router = useRouter()
const isPhone = useIsPhone()
const filter = ref<Filter>('all')
const clearing = ref(false)
const playerOpen = ref(false)
const playingId = ref<string | null>(null)

const close = () => emit('update:modelValue', false)
useBackLayer(() => props.modelValue, close)

const groups = computed(() => ({
  all: queue.tasks,
  active: queue.activeTasks,
  success: queue.tasks.filter((t) => t.status === 'success'),
  failed: queue.tasks.filter((t) => t.status === 'failed' || t.status === 'canceled'),
}))
const visible = computed(() => groups.value[filter.value])
const tabs = computed(() => [
  { id: 'all', label: '全部', count: groups.value.all.length },
  { id: 'active', label: '进行中', count: groups.value.active.length },
  { id: 'success', label: '已完成', count: groups.value.success.length },
  { id: 'failed', label: '未完成', count: groups.value.failed.length },
])
const summary = computed(() => {
  const count = queue.activeTasks.length
  if (!count) return '手机和网页提交的任务都在这里'
  return `${count} 个进行中${queue.totalSpeed ? ` · ${fmtSize(queue.totalSpeed)}/s` : ''}`
})

const playable = computed<FeedItem[]>(() =>
  groups.value.success
    .filter((t) => t.playable && t.stream_url)
    .map((t) => ({
      id: t.id,
      title: t.title || t.id,
      videoUrls: [t.stream_url!],
      posterUrls: t.cover_url ? [t.cover_url] : [],
      origin: 'NAS 视频',
      tweetAccount: t.author || null,
      phone: t.media_key ? { id: t.id, body: { media_key: t.media_key } } : null,
      download: { kind: 'done', progress: 1, label: '已下载' },
    }))
)

// 抽屉有自己的焦点陷阱，不能和播放器叠着开：播放时先收起，看完再回来
function play(id: string) {
  playingId.value = id
  close()
  playerOpen.value = true
}

watch(playerOpen, (open) => {
  if (!open) emit('update:modelValue', true)
})

async function goto(path: string) {
  close()
  await nextTick()
  afterLayersSettled(() => route.path !== path && router.push(path))
}

async function clearFinished() {
  clearing.value = true
  await queue.clearFinished()
  clearing.value = false
}

watch(
  () => props.modelValue,
  (open) => {
    if (open && !playingId.value) filter.value = 'all'
    if (open) playingId.value = null
  }
)
</script>

<template>
  <el-drawer
    :model-value="modelValue"
    :direction="isPhone ? 'btt' : 'rtl'"
    :size="isPhone ? '82%' : 'min(460px, 92vw)'"
    class="queue-drawer"
    aria-label="下载队列"
    @update:model-value="(open: boolean) => !open && close()"
  >
    <template #header>
      <div class="queue-head">
        <h2>下载队列</h2>
        <p><span class="status-dot" :class="{ 'is-running': queue.activeTasks.length > 0 }" />{{ summary }}</p>
      </div>
    </template>

    <div class="queue-bar">
      <UnderlineTabs v-model="filter" size="md" :items="tabs" label="任务状态" />
      <button v-if="queue.finishedCount > 0" type="button" class="clear" :disabled="clearing" @click="clearFinished">清除已结束</button>
    </div>

    <div class="queue-list">
      <div v-if="!queue.ready && !queue.error" class="ghosts" aria-label="正在读取队列">
        <div v-for="n in 4" :key="n" class="dy-skeleton" />
      </div>
      <StatePanel v-else-if="queue.error && !queue.tasks.length" icon="alert-circle" title="读取队列失败" :text="queue.error" error>
        <el-button @click="queue.refresh()">重试</el-button>
      </StatePanel>
      <StatePanel
        v-else-if="!queue.running"
        icon="alert-circle"
        title="下载队列没有启动"
        text="请检查 /data/xtok-state 目录是否可写，然后重启服务"
        error
      />
      <StatePanel
        v-else-if="!visible.length"
        icon="download"
        :title="filter === 'all' ? '还没有下载任务' : '这里是空的'"
        :text="filter === 'all' ? '在远程视频页点下载，或从手机 App 推送过来' : ''"
      >
        <el-button v-if="filter === 'all' && route.path !== '/waterfall'" type="primary" @click="goto('/waterfall')">去看看远程视频</el-button>
      </StatePanel>
      <TransitionGroup v-else tag="ul" name="list">
        <QueueItem
          v-for="task in visible"
          :key="task.id"
          :task="task"
          :busy="queue.busyIds.has(task.id)"
          @play="play(task.id)"
          @cancel="queue.cancel(task.id)"
          @retry="queue.retry(task.id)"
          @remove="queue.remove(task.id)"
        />
      </TransitionGroup>
    </div>
  </el-drawer>

  <FeedPlayerOverlay v-model="playerOpen" :items="playable" :start-id="playingId" />
</template>

<style>
/* el-drawer 挂在 body 下，作用域样式够不到外层 */
html.dark .queue-drawer .el-drawer__header { align-items: flex-start; margin: 0; padding: 18px 18px 4px 22px; }
html.dark .queue-drawer .el-drawer__body { display: flex; flex-direction: column; padding: 0; overflow: hidden; }
html.dark .queue-drawer .el-drawer__close-btn { display: grid; place-items: center; }
@media (max-width: 640px) {
  html.dark .queue-drawer { border-radius: 18px 18px 0 0; }
  html.dark .queue-drawer .el-drawer__header { padding: 16px 14px 2px 18px; }
}
</style>

<style scoped>
.queue-head h2 { margin: 0; font-size: 20px; font-weight: 700; line-height: 28px; color: #fff; }
.queue-head p { display: flex; align-items: center; gap: 7px; margin: 2px 0 0; font-size: 13px; color: var(--dy-text-2); font-variant-numeric: tabular-nums; }
.queue-bar { display: flex; align-items: center; justify-content: space-between; gap: 14px; padding: 0 22px; border-bottom: 1px solid var(--dy-line); }
.queue-bar :deep(.u-tabs) { gap: 20px; }
.clear { flex-shrink: 0; height: 36px; padding: 0; border: 0; background: none; color: var(--dy-text-3); font-family: inherit; font-size: 13px; cursor: pointer; }
.clear:hover { color: #fff; }
.queue-list { position: relative; flex: 1; overflow-x: hidden; overflow-y: auto; overscroll-behavior: contain; }
ul { position: relative; margin: 0; padding: 6px 12px calc(20px + var(--dy-safe-bottom)); list-style: none; }
.ghosts { display: grid; gap: 12px; padding: 16px 22px; }
.ghosts div { height: 76px; border-radius: 12px; }
@media (max-width: 640px) {
  .queue-bar { padding: 0 18px; }
  .queue-bar :deep(.u-tabs) { gap: 16px; }
  .queue-bar :deep(.u-tab) { font-size: 14px; }
  ul { padding-inline: 8px; }
}
</style>
