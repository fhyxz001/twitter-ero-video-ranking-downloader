<script setup lang="ts">
import { computed, onMounted, onUnmounted, watch } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { useLibraryStore } from '@/stores/library'
import { useQueueStore } from '@/stores/queue'
import { useSearchStore } from '@/stores/search'
import { useSessionStore } from '@/stores/session'
import { useStatusStore } from '@/stores/status'
import AppIcon from '@/components/AppIcon.vue'
import ProgressRing from '@/components/common/ProgressRing.vue'
import HistoryManagerDialog from '@/components/HistoryManagerDialog.vue'
import QueuePanel from '@/components/queue/QueuePanel.vue'
import markUrl from '@/mark.svg'

const navItems = [
  { path: '/', label: '下载任务', icon: 'tasks' },
  { path: '/poster', label: '本地视频', icon: 'library' },
  { path: '/waterfall', label: '远程视频', icon: 'discover' },
  { path: '/phone', label: '手机连接', icon: 'phone' },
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
const queue = useQueueStore()
const session = useSessionStore()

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
  route.path === '/waterfall' ? '搜索已加载的视频标题或 ID' : '搜索本地视频'
)
const activeCount = computed(() => queue.activeTasks.length)
const queueLabel = computed(() => {
  if (activeCount.value) return `下载队列，${activeCount.value} 个进行中`
  return queue.failedCount ? `下载队列，${queue.failedCount} 个失败` : '下载队列'
})

const hasSearch = (path: string) => path === '/poster' || path === '/waterfall'

function navigate(path: string) {
  if (path !== route.path) router.push(path)
  else window.scrollTo({ top: 0, behavior: 'smooth' })
}

function handleSearchSubmit() {
  if (!hasSearch(route.path) && searchStore.keyword.trim()) navigate('/poster')
}

async function logout() {
  try {
    await session.logout()
    router.replace('/login')
  } catch {
    // 提示已由拦截器给出
  }
}

watch(
  () => route.path,
  (next, prev) => {
    library.panel = null
    queue.panelOpen = false
    // 从没有列表的页面带着关键词进入本地视频时保留，其余切换都重新开始
    if (hasSearch(prev) || next !== '/poster') searchStore.clear()
  }
)

onMounted(() => {
  statusStore.startPolling()
  queue.startPolling()
})
onUnmounted(() => {
  statusStore.stopPolling()
  queue.stopPolling()
})
</script>

<template>
  <div class="shell">
    <aside class="sidebar" aria-label="主导航">
      <button class="logo" type="button" aria-label="视频下载器，返回任务" @click="navigate('/')">
        <img :src="markUrl" width="32" height="32" alt="" />
        <span>视频下载器</span>
      </button>
      <nav class="rail">
        <button
          v-for="item in navItems"
          :key="item.path"
          type="button"
          class="rail-item"
          :aria-current="route.path === item.path ? 'page' : undefined"
          @click="navigate(item.path)"
        >
          <AppIcon :name="item.icon" :size="24" :filled="route.path === item.path" />
          <span>{{ item.label }}</span>
          <i v-if="item.path === '/' && statusStore.configError" class="alert-dot" title="配置需要检查" />
        </button>
      </nav>
      <div class="rail-footer">
        <div class="rail-status"><span class="status-dot" :class="{ 'is-running': isRunning }" />{{ progressText }}</div>
        <div :title="lastRunTime">{{ lastRunTime }}</div>
        <div :title="lastResult">{{ lastResult }}</div>
      </div>
      <button v-if="session.passwordSet" type="button" class="rail-logout" title="退出登录" @click="logout">
        <AppIcon name="logout" :size="18" /><span>退出登录</span>
      </button>
    </aside>

    <div class="main-col">
      <header class="header">
        <button type="button" class="mobile-logo" aria-label="视频下载器，返回任务" @click="navigate('/')">
          <img :src="markUrl" width="28" height="28" alt="" />
          <span v-if="isRunning" class="status-dot is-running" :title="progressText" />
        </button>
        <form class="search" role="search" @submit.prevent="handleSearchSubmit">
          <input
            v-model="searchStore.keyword"
            type="text"
            maxlength="100"
            :placeholder="searchPlaceholder"
            enterkeyhint="search"
            autocomplete="off"
            aria-label="搜索视频"
            @keydown.esc="searchStore.clear()"
          />
          <button v-if="searchStore.keyword" type="button" class="search-clear" aria-label="清空" @click="searchStore.clear()">
            <AppIcon name="x" :size="12" :stroke-width="3" />
          </button>
          <button type="submit" class="search-btn" aria-label="搜索">
            <AppIcon name="search" :size="18" :stroke-width="2.5" />
            <span>搜索</span>
          </button>
        </form>
        <div class="header-side">
          <button v-for="item in shortcuts" :key="item.panel" type="button" class="shortcut" @click="library.panel = item.panel">
            <AppIcon :name="item.icon" :size="22" />
            {{ item.label }}
          </button>
          <button
            type="button"
            class="queue-btn"
            :class="{ 'is-active': activeCount > 0 }"
            data-queue-target
            aria-haspopup="dialog"
            :aria-label="queueLabel"
            @click="queue.panelOpen = true"
          >
            <ProgressRing v-if="activeCount > 0" :progress="queue.overallProgress" :size="26">
              <b>{{ activeCount > 99 ? '99' : activeCount }}</b>
            </ProgressRing>
            <AppIcon v-else name="download" :size="20" />
            <span class="queue-text">{{ activeCount > 0 ? '下载中' : '队列' }}</span>
            <i v-if="!activeCount && queue.failedCount" class="queue-dot" />
          </button>
        </div>
      </header>

      <Transition name="fade">
        <div v-if="statusStore.offline" class="offline" role="status">连不上服务器，正在重试…</div>
      </Transition>

      <main class="content"><slot /></main>
    </div>

    <nav class="bottom-nav" aria-label="底部导航">
      <button type="button" :aria-current="route.path === '/waterfall' ? 'page' : undefined" @click="navigate('/waterfall')">远程</button>
      <button type="button" @click="library.panel = 'follows'">关注</button>
      <button type="button" aria-label="下载任务" :aria-current="isTaskPage ? 'page' : undefined" @click="navigate('/')">
        <span class="create"><AppIcon name="plus" :size="23" :stroke-width="3" /></span>
      </button>
      <button type="button" @click="library.panel = 'history'">历史</button>
      <button type="button" :aria-current="route.path === '/poster' ? 'page' : undefined" @click="navigate('/poster')">本地</button>
    </nav>

    <HistoryManagerDialog v-model="library.panel" />
    <QueuePanel v-model="queue.panelOpen" />
  </div>
</template>

<style scoped>
.shell { min-height: 100vh; }
button {
  display: inline-flex;
  align-items: center;
  justify-content: center;
  padding: 0;
  border: 0;
  background: none;
  color: inherit;
  font: inherit;
  white-space: nowrap;
  cursor: pointer;
  transition: color .18s, background-color .18s, transform .2s var(--dy-ease);
}

/* ---- 侧栏 ---- */
.sidebar {
  position: fixed;
  inset: 0 auto 0 0;
  z-index: 30;
  display: flex;
  flex-direction: column;
  width: var(--dy-sidebar-w);
  padding: 0 12px 14px;
  overflow: auto;
  background: var(--dy-bg-side);
}
.logo { flex-shrink: 0; height: var(--dy-header-h); gap: 8px; font-size: 18px; font-weight: 700; }
.logo:hover img { animation: dy-pop .4s var(--dy-ease); }
.rail { display: grid; gap: 4px; margin-top: 14px; }
.rail-item {
  height: 46px;
  justify-content: flex-start;
  gap: 12px;
  padding-left: 15px;
  border-radius: var(--dy-radius-lg);
  color: var(--dy-text-2);
  font-size: 16px;
  font-weight: 500;
}
.rail-item:hover { background: var(--dy-fill-subtle); color: #fff; }
.rail-item:active { transform: scale(.96); }
.rail-item[aria-current] { background: var(--dy-fill-hover); color: #fff; font-weight: 700; }
.rail-item[aria-current] svg { animation: dy-pop .36s var(--dy-ease); }
.alert-dot { width: 8px; height: 8px; border-radius: 50%; background: var(--dy-red); }
.rail-footer {
  margin-top: auto;
  padding: 14px 6px 0;
  border-top: 1px solid var(--dy-line);
  font-size: 12px;
  line-height: 1.8;
  color: var(--dy-text-3);
}
.rail-footer > div { overflow: hidden; white-space: nowrap; text-overflow: ellipsis; }
.rail-status { color: var(--dy-text-2); }
.rail-status .status-dot { margin: 0 6px 1px 0; }
.rail-logout { flex-shrink: 0; gap: 8px; height: 36px; margin-top: 8px; border-radius: 10px; font-size: 13px; color: var(--dy-text-3); }
.rail-logout:hover { background: var(--dy-fill); color: #fff; }

/* ---- 顶栏 ---- */
.main-col { margin-left: var(--dy-sidebar-w); }
.header {
  position: sticky;
  top: 0;
  z-index: 25;
  display: flex;
  align-items: center;
  gap: 16px;
  height: var(--dy-header-h);
  padding: 0 28px 0 24px;
  background: rgba(0, 0, 0, .82);
  backdrop-filter: blur(18px);
}
.mobile-logo, .bottom-nav { display: none; }
.search {
  display: flex;
  align-items: center;
  width: clamp(300px, 40vw, 600px);
  height: 42px;
  margin-inline: auto;
  border: 1px solid var(--dy-line-strong);
  border-radius: var(--dy-radius-lg);
  background: var(--dy-surface-high);
  transition: border-color .2s, background-color .2s;
}
.search:hover { border-color: var(--dy-text-4); }
.search:focus-within { border-color: #fff; background: var(--dy-surface); }
.search input {
  flex: 1;
  min-width: 0;
  height: 100%;
  padding: 0 14px;
  border: 0;
  outline: none;
  background: none;
  color: #fff;
  font-family: inherit;
  font-size: 15px;
  font-weight: 500;
}
.search input::placeholder { color: var(--dy-text-3); }
.search-clear { flex-shrink: 0; width: 20px; height: 20px; margin-right: 10px; border-radius: 50%; background: var(--dy-text-3); color: #000; }
.search-clear:hover { background: #fff; }
.search-btn {
  flex-shrink: 0;
  width: 82px;
  height: 100%;
  gap: 5px;
  border-left: 1px solid var(--dy-line-strong);
  border-radius: 0 13px 13px 0;
  font-size: 15px;
  font-weight: 600;
}
.search-btn:hover { background: var(--dy-fill); }
.search:focus-within .search-btn { background: #fff; color: #000; }

.header-side { display: flex; align-items: center; gap: 14px; flex-shrink: 0; }
.shortcut { flex-direction: column; gap: 1px; min-width: 36px; height: 46px; font-size: 12px; color: var(--dy-text-2); }
.shortcut:hover { color: #fff; transform: translateY(-1px); }
.queue-btn {
  position: relative;
  gap: 7px;
  height: 40px;
  min-width: 92px;
  padding: 0 14px;
  border-radius: var(--dy-radius-lg);
  background: var(--dy-red-solid);
  font-size: 15px;
  font-weight: 600;
}
.queue-btn:hover { background: var(--dy-red); }
.queue-btn:active { transform: scale(.95); }
.queue-btn.is-active { background: var(--dy-surface-high); }
.queue-btn.is-active:hover { background: #303036; }
.queue-btn b { font-size: 11px; font-variant-numeric: tabular-nums; }
.queue-dot { position: absolute; top: -3px; right: -3px; width: 11px; height: 11px; border: 2px solid #000; border-radius: 50%; background: var(--dy-gold); }

.offline {
  position: sticky;
  top: var(--dy-header-h);
  z-index: 24;
  padding: 7px 16px;
  background: var(--dy-red-soft);
  color: #ffb3c1;
  font-size: 13px;
  text-align: center;
}
.content { max-width: 1680px; margin: 0 auto; padding: 14px 28px 40px 24px; }

@media (min-width: 641px) and (max-width: 1220px) {
  .shell { --dy-sidebar-w: var(--dy-sidebar-compact-w); }
  .sidebar { padding-inline: 8px; }
  .logo span, .rail-footer { display: none; }
  .rail-logout { margin-top: auto; }
  .rail-logout span { display: none; }
  .rail-item { flex-direction: column; justify-content: center; gap: 4px; height: 62px; padding: 0; font-size: 12px; }
}
@media (max-width: 800px) {
  .header, .content { padding-inline: 16px; }
  .search { width: auto; flex: 1; }
}
@media (max-width: 640px) {
  .sidebar, .shortcut, .queue-text { display: none; }
  .main-col { margin: 0; }
  .header {
    gap: 8px;
    height: calc(52px + var(--dy-safe-top));
    padding: var(--dy-safe-top) 10px 0 12px;
  }
  .offline { top: calc(52px + var(--dy-safe-top)); }
  .mobile-logo { display: inline-flex; position: relative; width: 36px; height: 44px; }
  .mobile-logo .status-dot { position: absolute; right: 2px; bottom: 8px; }
  .search { height: 38px; border-color: transparent; border-radius: 10px; }
  .search input { padding: 0 10px; font-size: 16px; }
  .search input::placeholder { font-size: 14px; }
  .search-btn { width: 42px; border: 0; border-radius: 0 9px 9px 0; }
  .search-btn span { display: none; }
  .queue-btn, .queue-btn.is-active, .queue-btn:hover, .queue-btn.is-active:hover { min-width: 44px; width: 44px; height: 44px; padding: 0; background: none; }
  .queue-dot { top: 7px; right: 6px; }
  .content { padding: 6px 10px calc(var(--dy-bottomnav-h) + var(--dy-safe-bottom) + 20px); }
  .bottom-nav {
    position: fixed;
    inset: auto 0 0;
    z-index: 35;
    display: flex;
    height: calc(var(--dy-bottomnav-h) + var(--dy-safe-bottom));
    padding-bottom: var(--dy-safe-bottom);
    background: var(--dy-bar);
  }
  .bottom-nav button { flex: 1; color: rgba(255, 255, 255, .62); font-size: 15px; font-weight: 600; }
  .bottom-nav button:active { transform: scale(.92); }
  .bottom-nav [aria-current] { color: #fff; font-size: 16px; font-weight: 700; }
  .create {
    display: grid;
    place-items: center;
    width: 42px;
    height: 29px;
    border-radius: 9px;
    background: #fff;
    color: #000;
    box-shadow: -3px 0 var(--dy-cyan), 3px 0 var(--dy-red);
  }
}
</style>
