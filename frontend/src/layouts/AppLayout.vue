<script setup lang="ts">
import { computed, onMounted, onUnmounted, ref, watch } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { useStatusStore } from '@/stores/status'
import { useSearchStore } from '@/stores/search'
import { useLibraryStore } from '@/stores/library'
import AppIcon from '@/components/AppIcon.vue'
import HistoryManagerDialog from '@/components/HistoryManagerDialog.vue'
import XtokTasksDialog from '@/components/XtokTasksDialog.vue'
import markUrl from '@/mark.svg'

const navItems = [
  { path: '/', label: '下载任务', icon: 'tasks' },
  { path: '/poster', label: '本地视频', icon: 'library' },
  { path: '/waterfall', label: '远程视频', icon: 'discover' },
] as const
const shortcuts = [
  { panel: 'follows', label: '关注', icon: 'following' },
  { panel: 'history', label: '历史', icon: 'history' },
] as const

const route = useRoute()
const router = useRouter()
const statusStore = useStatusStore()
const searchStore = useSearchStore()
const library = useLibraryStore()
const showTasks = ref(false)
const isTaskPage = computed(() => route.path === '/')
const isRunning = computed(() => statusStore.runtimeState.is_running)
const progressText = computed(() => {
  if (!isRunning.value) return '空闲'
  const p = statusStore.runtimeState.progress
  return p && p.total > 0 ? `运行中 ${p.done}/${p.total}` : '运行中'
})
const lastRunTime = computed(() => statusStore.runtimeState.last_run_time || '尚未执行')
const lastResult = computed(() => statusStore.runtimeState.last_result || '待命中')
const searchPlaceholder = computed(() =>
  route.path === '/waterfall' ? '搜索已加载的视频标题或 ID' : '搜索本地视频文件名'
)

function navigate(path: string) {
  if (path !== route.path) router.push(path)
}

function handleSearchSubmit() {
  if (isTaskPage.value && searchStore.keyword.trim()) navigate('/poster')
}

watch(() => route.path, (next, prev) => {
  library.panel = null
  if (!(prev === '/' && next === '/poster')) searchStore.clear()
})

onMounted(() => {
  statusStore.refresh()
  statusStore.startPolling()
})
onUnmounted(() => statusStore.stopPolling())
</script>

<template>
  <div class="dy-shell" :class="{ 'is-task-page': isTaskPage }">
    <aside class="dy-sidebar" aria-label="主导航">
      <button class="dy-logo" type="button" aria-label="视频下载器，返回任务" @click="navigate('/')">
        <img :src="markUrl" width="32" height="32" alt="" />
        <span>视频下载器</span>
      </button>
      <nav class="dy-rail-nav">
        <button
          v-for="item in navItems"
          :key="item.path"
          type="button"
          class="dy-rail-item"
          :aria-current="route.path === item.path ? 'page' : undefined"
          :title="item.label"
          @click="navigate(item.path)"
        >
          <AppIcon :name="item.icon" :size="24" :filled="route.path === item.path" />
          <span>{{ item.label }}</span>
        </button>
      </nav>
      <div class="dy-rail-footer">
        <div class="dy-rail-status">
          <span class="status-dot" :class="{ 'is-running': isRunning }" />
          {{ progressText }}
        </div>
        <div :title="lastRunTime">{{ lastRunTime }}</div>
        <div :title="lastResult">{{ lastResult }}</div>
      </div>
    </aside>

    <div class="dy-main-col">
      <header class="dy-header">
        <button type="button" class="dy-mobile-logo" aria-label="视频下载器，返回任务" @click="navigate('/')">
          <img :src="markUrl" width="28" height="28" alt="" />
          <span v-if="isRunning" class="status-dot is-running" :title="progressText" />
        </button>
        <form class="dy-search" role="search" @submit.prevent="handleSearchSubmit">
          <input
            v-model="searchStore.keyword"
            type="text"
            class="dy-search-input"
            :placeholder="searchPlaceholder"
            enterkeyhint="search"
            aria-label="搜索视频"
            @keydown.esc="searchStore.clear()"
          />
          <button v-if="searchStore.keyword" type="button" class="dy-search-clear" aria-label="清空" @click="searchStore.clear()">
            <AppIcon name="x" :size="14" :stroke-width="2.4" />
          </button>
          <span class="dy-search-sep" aria-hidden="true" />
          <button type="submit" class="dy-search-btn" aria-label="搜索">
            <AppIcon name="search" :size="18" :stroke-width="2.5" />
            <span>搜索</span>
          </button>
        </form>
        <div class="dy-header-actions">
          <button v-for="item in shortcuts" :key="item.panel" type="button" @click="library.panel = item.panel">
            <AppIcon :name="item.icon" :size="22" />
            {{ item.label }}
          </button>
          <button type="button" class="dy-task-link" :title="`${progressText} · ${lastResult}（点击查看 Xtok 队列）`" @click="showTasks = true">
            <AppIcon name="download" :size="18" />
            {{ isRunning ? '运行中' : '任务' }}
          </button>
        </div>
      </header>
      <main class="dy-content">
        <div class="dy-content-inner"><slot /></div>
      </main>
    </div>

    <nav class="dy-bottom-nav" aria-label="底部导航">
      <button type="button" class="dy-bottom-tab" :aria-current="route.path === '/waterfall' ? 'page' : undefined" @click="navigate('/waterfall')">远程</button>
      <button type="button" class="dy-bottom-tab" @click="library.panel = 'follows'">关注</button>
      <button type="button" class="dy-bottom-tab" aria-label="下载任务" :aria-current="isTaskPage ? 'page' : undefined" @click="navigate('/')">
        <span class="dy-create"><AppIcon name="plus" :size="23" :stroke-width="3" /></span>
      </button>
      <button type="button" class="dy-bottom-tab" @click="library.panel = 'history'">历史</button>
      <button type="button" class="dy-bottom-tab" :aria-current="route.path === '/poster' ? 'page' : undefined" @click="navigate('/poster')">本地</button>
    </nav>
    <HistoryManagerDialog
      :model-value="library.panel !== null"
      :initial-tab="library.panel ?? 'follows'"
      @update:model-value="library.panel = null"
      @changed="library.revision++"
    />
    <XtokTasksDialog v-model="showTasks" />
  </div>
</template>

<style scoped>
.dy-shell {
  min-height: 100vh;
  background: var(--dy-bg);
}
button {
  display: inline-flex;
  align-items: center;
  justify-content: center;
  border: 0;
  padding: 0;
  background: transparent;
  color: inherit;
  font: inherit;
  white-space: nowrap;
  cursor: pointer;
  transition: color .15s, background-color .15s;
}
.dy-sidebar {
  position: fixed;
  inset: 0 auto 0 0;
  z-index: 30;
  width: var(--dy-sidebar-w);
  padding: 0 12px 20px;
  display: flex;
  flex-direction: column;
  overflow: auto;
  background: var(--dy-bg-side);
}
.dy-logo {
  min-height: var(--dy-header-h);
  gap: 6px;
  font-size: 18px;
  font-weight: 700;
  color: white;
}
.dy-rail-nav {
  display: grid;
  gap: 4px;
  margin-top: 16px;
}
.dy-rail-item {
  height: 44px;
  justify-content: flex-start;
  padding-left: 16px;
  border-radius: var(--dy-radius-lg);
  gap: 12px;
  color: var(--dy-text-2);
  font-size: 16px;
  font-weight: 500;
}
.dy-rail-item:hover { background: var(--dy-fill); color: white; }
.dy-rail-item[aria-current] {
  background: var(--dy-fill-hover);
  color: white;
  font-weight: 600;
}
.dy-rail-footer {
  margin-top: auto;
  padding: 16px 4px 0;
  border-top: 1px solid var(--dy-line);
  font-size: 12px;
  line-height: 1.8;
  color: var(--dy-text-3);
}
.dy-rail-footer > div {
  overflow: hidden;
  white-space: nowrap;
  text-overflow: ellipsis;
}
.dy-rail-status { color: var(--dy-text-2); }
.dy-rail-status .status-dot { margin: 0 4px 2px 0; }
.dy-main-col { margin-left: var(--dy-sidebar-w); }
.dy-header {
  position: sticky;
  top: 0;
  z-index: 25;
  height: var(--dy-header-h);
  padding: 0 30px 0 22px;
  display: flex;
  align-items: center;
  gap: 16px;
  background: var(--dy-bg);
}
.dy-mobile-logo, .dy-bottom-nav { display: none; }
.dy-search {
  /* Leave room for the header shortcuts as the rail collapses. */
  width: clamp(333px, calc(33vw + 59px), 600px);
  margin-left: clamp(0px, calc(34vw - 273px), 490px);
  min-width: 0;
  height: 42px;
  display: flex;
  align-items: center;
  padding: 1px;
  background: rgba(255, 255, 255, .15);
  border: 1px solid var(--dy-line-strong);
  border-radius: var(--dy-radius-lg);
  transition: border-color .15s, background-color .15s;
}
.dy-search:hover { border-color: rgba(255, 255, 255, .4); }
.dy-search:focus-within {
  border-color: white;
  box-shadow: inset 0 0 0 1px white;
  background: var(--dy-surface-hover);
}
.dy-search-input {
  flex: 1;
  min-width: 0;
  padding: 0 12px;
  height: 100%;
  border: none;
  outline: none;
  background: transparent;
  color: white;
  line-height: 24px;
  font-family: inherit;
  font-size: 16px;
  font-weight: 500;
}
.dy-search-input::placeholder { color: var(--dy-text-3); }
.dy-search-clear {
  flex: 0 0 18px;
  height: 18px;
  margin-right: 12px;
  border-radius: 50%;
  color: var(--dy-surface);
  background: var(--dy-text-3);
}
.dy-search-clear:hover { background: white; }
.dy-search-sep { width: 1px; height: 16px; background: var(--dy-line-strong); }
.dy-search-btn {
  flex: 0 0 80px;
  height: 100%;
  gap: 4px;
  border-radius: 0 10px 10px 0;
  font-size: 16px;
  font-weight: 500;
}
.dy-search-btn:hover { background: var(--dy-fill); }
.dy-search:focus-within .dy-search-btn { background: white; color: var(--dy-bg); }
.dy-header-actions {
  margin-left: auto;
  display: flex;
  align-items: center;
  gap: 12px;
  flex-shrink: 0;
}
.dy-header-actions button {
  flex-direction: column;
  gap: 2px;
  min-width: 32px;
  height: 44px;
  font-size: 12px;
  color: var(--dy-text-3);
}
.dy-header-actions button:hover { color: white; }
.dy-header-actions .dy-task-link {
  flex-direction: row;
  height: 38px;
  min-width: 88px;
  padding: 0 12px;
  gap: 5px;
  border-radius: var(--dy-radius-lg);
  color: white;
  font-size: 15px;
  font-weight: 500;
  background: var(--dy-red);
}
.dy-task-link:hover { background: var(--dy-red-hover); }
.dy-content { padding: 16px 30px 36px 22px; }
.dy-content-inner { max-width: 1560px; margin: 0 auto; }
@media (min-width: 901px) {
  .is-task-page .dy-content {
    height: calc(100vh - var(--dy-header-h));
    height: calc(100dvh - var(--dy-header-h));
    overflow: auto;
    padding-bottom: 20px;
  }
  .is-task-page .dy-content-inner { height: 100%; }
}
@media (min-width: 641px) and (max-width: 1220px) {
  .dy-shell { --dy-sidebar-w: var(--dy-sidebar-compact-w); }
  .dy-sidebar { padding-inline: 8px; }
  .dy-logo span, .dy-rail-footer { display: none; }
  .dy-rail-item {
    height: 62px;
    padding: 0;
    flex-direction: column;
    justify-content: center;
    gap: 4px;
    font-size: 12px;
  }
  .dy-search { margin-left: max(0px, calc(50vw - 400px)); width: clamp(333px, 35.5vw, 440px); }
}
@media (max-width: 800px) {
  .dy-header, .dy-content { padding-inline: 16px; }
  .dy-header-actions { gap: 6px; }
}
@media (max-width: 640px) {
  .dy-sidebar, .dy-header-actions { display: none; }
  .dy-main-col { margin: 0; }
  .dy-header {
    gap: 10px;
    height: calc(52px + env(safe-area-inset-top, 0px));
    padding: env(safe-area-inset-top, 0px) 12px 0;
    background: var(--dy-mobile-bg);
  }
  .dy-mobile-logo { display: inline-flex; position: relative; height: 44px; }
  .dy-mobile-logo .status-dot { position: absolute; right: 0; bottom: 8px; }
  .dy-search { flex: 1; margin: 0; height: 36px; border-radius: 8px; background: var(--dy-fill); border-color: transparent; }
  .dy-search-input { font-size: 16px; padding: 0 8px; }
  .dy-search-input::placeholder { font-size: 14px; }
  .dy-search-btn { flex-basis: 42px; border-radius: 0 6px 6px 0; }
  .dy-search-btn span { display: none; }
  .dy-shell { background: var(--dy-mobile-bg); }
  .dy-content { padding: 8px 12px calc(var(--dy-bottomnav-h) + env(safe-area-inset-bottom, 0px) + 20px); }
  .dy-bottom-nav {
    position: fixed;
    inset: auto 0 0;
    z-index: 35;
    height: calc(var(--dy-bottomnav-h) + env(safe-area-inset-bottom, 0px));
    padding-bottom: env(safe-area-inset-bottom, 0px);
    display: flex;
    background: var(--dy-mobile-bg);
    border-top: 1px solid var(--dy-line);
  }
  .dy-bottom-tab { flex: 1; color: var(--dy-text-3); font-size: 16px; font-weight: 600; }
  .dy-bottom-tab[aria-current] { color: white; }
  .dy-create {
    width: 38px;
    height: 28px;
    display: grid;
    place-items: center;
    border: 3px solid white;
    border-radius: 8px;
    color: white;
    box-shadow: -3px 0 var(--dy-cyan), 3px 0 var(--dy-red);
  }
  [aria-current] .dy-create { color: var(--dy-mobile-bg); background: white; }
}
</style>
