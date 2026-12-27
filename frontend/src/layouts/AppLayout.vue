<script setup lang="ts">
import { computed, onMounted, onUnmounted, watch } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { useStatusStore } from '@/stores/status'
import { useSearchStore } from '@/stores/search'
import AppIcon, { type IconName } from '@/components/AppIcon.vue'

interface NavItem {
  path: string
  label: string
  shortLabel: string
  icon: IconName
}

const navItems: NavItem[] = [
  { path: '/', label: '任务', shortLabel: '任务', icon: 'sliders' },
  { path: '/poster', label: '本地视频', shortLabel: '本地', icon: 'film' },
  { path: '/waterfall', label: '远程视频', shortLabel: '远程', icon: 'flame' },
]

const route = useRoute()
const router = useRouter()
const statusStore = useStatusStore()
const searchStore = useSearchStore()

const isRunning = computed(() => statusStore.runtimeState.is_running)
const progress = computed(() => statusStore.runtimeState.progress)
const progressText = computed(() => {
  if (!isRunning.value) return '空闲'
  const p = progress.value
  if (p && p.total > 0) return `运行中 ${p.done}/${p.total}`
  return '运行中'
})
const lastRunTime = computed(() => statusStore.runtimeState.last_run_time || '尚未执行')
const lastResult = computed(() => statusStore.runtimeState.last_result || '待命中')
const isTaskPage = computed(() => route.path === '/')

const searchPlaceholder = computed(() => {
  if (route.path === '/waterfall') return '搜索已加载的远程视频标题或 ID'
  return '跨目录搜索本地视频文件名'
})

function navigate(path: string) {
  if (path !== route.path) {
    router.push(path)
  }
}

function handleSearchSubmit() {
  if (route.path === '/' && searchStore.keyword.trim()) {
    router.push('/poster')
  }
}

watch(
  () => route.path,
  (next, prev) => {
    if (prev && next !== prev && !(prev === '/' && next === '/poster')) {
      searchStore.clear()
    }
  }
)

onMounted(() => {
  statusStore.refresh()
  statusStore.startPolling()
})

onUnmounted(() => {
  statusStore.stopPolling()
})
</script>

<template>
  <div class="dy-shell" :class="{ 'is-task-page': isTaskPage }">
    <!-- Fixed Left Sidebar (Exact 172px Douyin Web Rail) -->
    <aside class="dy-sidebar" aria-label="主导航">
      <div class="dy-logo" role="button" tabindex="0" @click="navigate('/')" @keydown.enter="navigate('/')">
        <svg class="dy-logo-mark" width="26" height="26" viewBox="0 0 28 28" fill="none" aria-hidden="true">
          <!-- Authentic Douyin chromatic dual-offset glyph (flat, no boxed border) -->
          <path d="M8.5 5.2L22 14L8.5 22.8V5.2Z" fill="#25F4EE" transform="translate(-1.3 -1)" />
          <path d="M8.5 5.2L22 14L8.5 22.8V5.2Z" fill="#FE2C55" transform="translate(1.3 1)" />
          <path d="M8.5 5.2L22 14L8.5 22.8V5.2Z" fill="#FFFFFF" />
        </svg>
        <span class="dy-logo-text">视频下载器</span>
      </div>

      <nav class="dy-rail-nav">
        <button
          v-for="item in navItems"
          :key="item.path"
          type="button"
          class="dy-rail-item"
          :class="{ 'is-active': route.path === item.path }"
          :title="item.label"
          @click="navigate(item.path)"
        >
          <AppIcon :name="item.icon" :size="20" :stroke-width="route.path === item.path ? 2.1 : 1.75" />
          <span class="dy-rail-label">{{ item.label }}</span>
        </button>
      </nav>

      <div class="dy-rail-divider" />

      <div class="dy-rail-footer">
        <div class="dy-rail-status" :title="lastResult">
          <span class="status-dot" :class="{ 'is-running': isRunning }" />
          <span class="dy-rail-status-text">{{ progressText }}</span>
        </div>
        <div class="dy-rail-foot-line" :title="lastRunTime">{{ lastRunTime }}</div>
        <div class="dy-rail-foot-line" :title="lastResult">{{ lastResult }}</div>
      </div>
    </aside>

    <!-- Right Area: Fixed 60px Top Search Header + Content -->
    <div class="dy-main-col">
      <header class="dy-header">
        <div class="dy-header-mobile-logo" @click="navigate('/')">
          <svg width="22" height="22" viewBox="0 0 28 28" fill="none" aria-hidden="true">
            <path d="M8.5 5.2L22 14L8.5 22.8V5.2Z" fill="#25F4EE" transform="translate(-1.3 -1)" />
            <path d="M8.5 5.2L22 14L8.5 22.8V5.2Z" fill="#FE2C55" transform="translate(1.3 1)" />
            <path d="M8.5 5.2L22 14L8.5 22.8V5.2Z" fill="#FFFFFF" />
          </svg>
          <span>视频下载器</span>
        </div>

        <form class="dy-search" @submit.prevent="handleSearchSubmit">
          <input
            v-model="searchStore.keyword"
            type="text"
            class="dy-search-input"
            :placeholder="searchPlaceholder"
            aria-label="搜索视频"
          />
          <button
            v-if="searchStore.keyword"
            type="button"
            class="dy-search-clear"
            title="清空"
            @click="searchStore.clear()"
          >
            <AppIcon name="x" :size="14" />
          </button>
          <span class="dy-search-sep" aria-hidden="true" />
          <button type="submit" class="dy-search-btn" title="搜索">
            <AppIcon name="search" :size="16" />
            <span>搜索</span>
          </button>
        </form>

        <div class="dy-header-right">
          <div class="dy-header-status" :class="{ 'is-running': isRunning }">
            <span class="status-dot" :class="{ 'is-running': isRunning }" />
            <span>{{ progressText }}</span>
          </div>
          <span class="dy-header-time text-monospace" :title="`上次执行：${lastRunTime}`">
            {{ lastRunTime }}
          </span>
        </div>
      </header>

      <main class="dy-content" :class="{ 'is-task-content': isTaskPage }">
        <div class="dy-content-inner" :class="{ 'is-task-inner': isTaskPage }">
          <slot />
        </div>
      </main>
    </div>

    <!-- Mobile Bottom Tab Bar (Authentic Douyin App Flat Style) -->
    <nav class="dy-bottom-nav" aria-label="底部导航">
      <button
        v-for="item in navItems"
        :key="item.path"
        type="button"
        class="dy-bottom-tab"
        :class="{ 'is-active': route.path === item.path }"
        @click="navigate(item.path)"
      >
        <AppIcon :name="item.icon" :size="20" :stroke-width="route.path === item.path ? 2.2 : 1.7" />
        <span>{{ item.shortLabel }}</span>
      </button>
    </nav>
  </div>
</template>

<style scoped>
.dy-shell {
  min-height: 100vh;
  display: flex;
  background: var(--dy-bg);
}
.dy-shell.is-task-page {
  height: 100vh;
  height: 100dvh;
  overflow: hidden;
}

/* Fixed Left Sidebar */
.dy-sidebar {
  position: fixed;
  top: 0;
  left: 0;
  bottom: 0;
  z-index: 30;
  width: var(--dy-sidebar-w);
  background: var(--dy-bg);
  border-right: 1px solid var(--dy-line);
  display: flex;
  flex-direction: column;
  padding: 0 12px 16px;
}

.dy-logo {
  height: var(--dy-header-h);
  padding: 0 8px;
  display: flex;
  align-items: center;
  gap: 8px;
  cursor: pointer;
  user-select: none;
  flex-shrink: 0;
}
.dy-logo-mark {
  flex-shrink: 0;
}
.dy-logo-text {
  font-size: 18px;
  font-weight: 700;
  color: #fff;
  letter-spacing: -0.01em;
  white-space: nowrap;
}

.dy-rail-nav {
  display: flex;
  flex-direction: column;
  gap: 2px;
  margin-top: 8px;
}

.dy-rail-item {
  width: 100%;
  height: 44px;
  padding: 0 12px;
  border: none;
  border-radius: 12px;
  background: transparent;
  color: rgba(255, 255, 255, 0.5);
  font-family: inherit;
  font-size: 16px;
  font-weight: 500;
  display: flex;
  align-items: center;
  gap: 12px;
  cursor: pointer;
  text-align: left;
  transition: background 0.15s ease, color 0.15s ease;
}
.dy-rail-item:hover {
  background: rgba(255, 255, 255, 0.05);
  color: rgba(255, 255, 255, 0.9);
}
.dy-rail-item.is-active {
  background: rgba(255, 255, 255, 0.08);
  color: #fff;
  font-weight: 600;
}

.dy-rail-label {
  white-space: nowrap;
  overflow: hidden;
  text-overflow: ellipsis;
}

.dy-rail-divider {
  margin: 14px 8px;
  height: 1px;
  background: var(--dy-line);
}

.dy-rail-footer {
  margin-top: auto;
  padding: 0 10px;
  display: flex;
  flex-direction: column;
  gap: 5px;
}
.dy-rail-status {
  display: flex;
  align-items: center;
  gap: 6px;
  font-size: 12px;
  color: rgba(255, 255, 255, 0.72);
  font-weight: 500;
}
.dy-rail-foot-line {
  font-size: 11px;
  color: var(--dy-text-3);
  white-space: nowrap;
  overflow: hidden;
  text-overflow: ellipsis;
}

/* Right Main Column */
.dy-main-col {
  flex: 1;
  min-width: 0;
  margin-left: var(--dy-sidebar-w);
  display: flex;
  flex-direction: column;
}

/* Fixed 60px Top Header (Douyin Web Global Header) */
.dy-header {
  position: sticky;
  top: 0;
  z-index: 25;
  height: var(--dy-header-h);
  padding: 0 28px;
  background: var(--dy-bg);
  border-bottom: 1px solid var(--dy-line);
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 20px;
  flex-shrink: 0;
}

.dy-header-mobile-logo {
  display: none;
  align-items: center;
  gap: 6px;
  font-size: 16px;
  font-weight: 700;
  color: #fff;
  cursor: pointer;
  flex-shrink: 0;
}

/* Authentic Douyin Search Bar */
.dy-search {
  flex: 1;
  max-width: 440px;
  height: 40px;
  display: flex;
  align-items: center;
  background: rgba(255, 255, 255, 0.08);
  border: 1px solid transparent;
  border-radius: 12px;
  padding: 0 6px 0 14px;
  transition: border-color 0.16s ease, background 0.16s ease;
}
.dy-search:focus-within {
  background: rgba(255, 255, 255, 0.1);
  border-color: rgba(255, 255, 255, 0.24);
}

.dy-search-input {
  flex: 1;
  min-width: 0;
  height: 100%;
  border: none;
  outline: none;
  background: transparent;
  color: #fff;
  font-family: inherit;
  font-size: 14px;
}
.dy-search-input::placeholder {
  color: rgba(255, 255, 255, 0.38);
}

.dy-search-clear {
  width: 24px;
  height: 24px;
  border: none;
  background: transparent;
  color: rgba(255, 255, 255, 0.45);
  display: inline-flex;
  align-items: center;
  justify-content: center;
  cursor: pointer;
  padding: 0;
}
.dy-search-clear:hover {
  color: #fff;
}

.dy-search-sep {
  width: 1px;
  height: 16px;
  background: rgba(255, 255, 255, 0.12);
  margin: 0 8px 0 6px;
}

.dy-search-btn {
  height: 28px;
  padding: 0 8px;
  border: none;
  background: transparent;
  color: rgba(255, 255, 255, 0.9);
  font-family: inherit;
  font-size: 14px;
  font-weight: 500;
  display: inline-flex;
  align-items: center;
  gap: 5px;
  cursor: pointer;
  white-space: nowrap;
}
.dy-search-btn:hover {
  color: #fff;
}

.dy-header-right {
  display: flex;
  align-items: center;
  gap: 14px;
  flex-shrink: 0;
}

.dy-header-status {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  height: 30px;
  padding: 0 12px;
  border-radius: 15px;
  font-size: 12.5px;
  font-weight: 500;
  color: rgba(255, 255, 255, 0.68);
  background: rgba(255, 255, 255, 0.06);
  white-space: nowrap;
}
.dy-header-status.is-running {
  color: var(--dy-green);
}

.dy-header-time {
  font-size: 12px;
  color: var(--dy-text-3);
  white-space: nowrap;
}

/* Main Content */
.dy-content {
  flex: 1;
  min-height: 0;
  padding: 20px 28px 36px;
}
.dy-content.is-task-content {
  overflow-y: auto;
  overflow-x: hidden;
  padding: 20px 28px 20px;
}

.dy-content-inner {
  max-width: 1560px;
  margin: 0 auto;
  width: 100%;
}
.dy-content-inner.is-task-inner {
  height: 100%;
}

.dy-bottom-nav {
  display: none;
}

/* Tablet Compact Rail */
@media (max-width: 960px) and (min-width: 641px) {
  .dy-sidebar {
    width: var(--dy-sidebar-compact-w);
    padding: 0 8px 16px;
    align-items: center;
  }
  .dy-logo {
    padding: 0;
    justify-content: center;
  }
  .dy-logo-text,
  .dy-rail-label,
  .dy-rail-footer {
    display: none;
  }
  .dy-rail-item {
    width: 44px;
    height: 44px;
    padding: 0;
    justify-content: center;
  }
  .dy-main-col {
    margin-left: var(--dy-sidebar-compact-w);
  }
  .dy-header {
    padding: 0 18px;
  }
  .dy-header-time {
    display: none;
  }
  .dy-content,
  .dy-content.is-task-content {
    padding: 16px 18px 28px;
  }
}

@media (max-width: 900px) {
  .dy-shell.is-task-page {
    height: auto;
    overflow: visible;
  }
  .dy-content.is-task-content {
    overflow: visible;
  }
  .dy-content-inner.is-task-inner {
    height: auto;
  }
  .dy-header-time {
    display: none;
  }
}

/* Mobile Layout (Douyin App Style) */
@media (max-width: 640px) {
  .dy-sidebar {
    display: none;
  }
  .dy-main-col {
    margin-left: 0;
  }
  .dy-header {
    height: auto;
    min-height: 52px;
    padding: calc(10px + env(safe-area-inset-top, 0px)) 14px 10px;
    flex-wrap: wrap;
    gap: 10px;
  }
  .dy-header-mobile-logo {
    display: inline-flex;
  }
  .dy-header-right {
    margin-left: auto;
  }
  .dy-search {
    order: 3;
    flex-basis: 100%;
    max-width: none;
    height: 36px;
    border-radius: 8px;
  }
  .dy-content,
  .dy-content.is-task-content {
    padding: 14px 12px calc(var(--dy-bottomnav-h) + env(safe-area-inset-bottom, 0px) + 24px);
  }
  .dy-bottom-nav {
    position: fixed;
    left: 0;
    right: 0;
    bottom: 0;
    z-index: 35;
    height: calc(var(--dy-bottomnav-h) + env(safe-area-inset-bottom, 0px));
    padding: 0 8px env(safe-area-inset-bottom, 0px);
    display: flex;
    align-items: center;
    justify-content: space-around;
    background: #161823;
    border-top: 1px solid var(--dy-line);
  }
  .dy-bottom-tab {
    flex: 1;
    height: 100%;
    border: none;
    background: transparent;
    color: rgba(255, 255, 255, 0.5);
    font-family: inherit;
    font-size: 11px;
    font-weight: 500;
    display: flex;
    flex-direction: column;
    align-items: center;
    justify-content: center;
    gap: 3px;
    cursor: pointer;
  }
  .dy-bottom-tab.is-active {
    color: #fff;
    font-weight: 600;
  }
}
</style>
