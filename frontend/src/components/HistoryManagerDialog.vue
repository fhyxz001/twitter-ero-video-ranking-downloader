<script setup lang="ts">
import { ref, watch } from 'vue'
import { ElMessage } from 'element-plus'
import {
  authorsApi,
  historyApi,
  type AuthorRecord,
  type HistoryItem,
} from '@/api'
import { safeHttpUrl } from '@/utils/format'
import AppIcon from '@/components/AppIcon.vue'

const props = defineProps<{ modelValue: boolean; initialTab: 'follows' | 'history' }>()
const emit = defineEmits<{
  (e: 'update:modelValue', v: boolean): void
  (e: 'changed'): void
}>()

const activeTab = ref<'follows' | 'blocks' | 'history'>('follows')
const follows = ref<AuthorRecord[]>([])
const blocks = ref<AuthorRecord[]>([])
const historyItems = ref<HistoryItem[]>([])
const historyStatus = ref('')
const newHandle = ref('')
const loading = ref(false)

async function loadAll() {
  loading.value = true
  try {
    const [a, h] = await Promise.all([
      authorsApi.list(),
      historyApi.list({ status: historyStatus.value || undefined, page: 1, page_size: 50 }),
    ])
    follows.value = a.follows || []
    blocks.value = a.blocks || []
    historyItems.value = h.items || []
  } catch {
    // handled by interceptor
  } finally {
    loading.value = false
  }
}

async function addAuthor(relation: 'follow' | 'block') {
  const h = newHandle.value.trim().replace(/^@/, '')
  if (!h) return
  try {
    const r = await authorsApi.set(h, relation)
    follows.value = r.follows
    blocks.value = r.blocks
    newHandle.value = ''
    emit('changed')
    ElMessage.success(relation === 'follow' ? `已关注 @${h}` : `已屏蔽 @${h}`)
  } catch {
    // handled
  }
}

async function removeAuthor(handle: string) {
  try {
    const r = await authorsApi.set(handle, 'none')
    follows.value = r.follows
    blocks.value = r.blocks
    emit('changed')
  } catch {
    // handled
  }
}

async function removeHistory(id: string) {
  try {
    await historyApi.remove(id)
    historyItems.value = historyItems.value.filter((i) => i.id !== id)
    emit('changed')
    ElMessage.success('已移除记录（可再次下载）')
  } catch {
    // handled
  }
}

function statusLabel(s: string) {
  if (s === 'downloaded') return '已下载'
  if (s === 'deleted') return '已删除'
  if (s === 'ignored') return '已忽略'
  return s
}

watch(
  () => props.modelValue,
  (open) => {
    if (open) {
      activeTab.value = props.initialTab
      loadAll()
    }
  }
)

watch(historyStatus, () => {
  if (props.modelValue) loadAll()
})
</script>

<template>
  <el-dialog
    :model-value="modelValue"
    title="关注 · 屏蔽 · 下载历史"
    width="min(700px, 94vw)"
    align-center
    @update:model-value="(v: boolean) => emit('update:modelValue', v)"
  >
    <div class="mgr-tabs">
      <button type="button" class="mtab" :class="{ 'is-active': activeTab === 'follows' }" @click="activeTab = 'follows'">
        关注 {{ follows.length }}
      </button>
      <button type="button" class="mtab" :class="{ 'is-active': activeTab === 'blocks' }" @click="activeTab = 'blocks'">
        屏蔽 {{ blocks.length }}
      </button>
      <button type="button" class="mtab" :class="{ 'is-active': activeTab === 'history' }" @click="activeTab = 'history'">
        历史 {{ historyItems.length }}
      </button>
    </div>

    <div v-loading="loading" class="mgr-body">
      <!-- Follows / Blocks -->
      <template v-if="activeTab === 'follows' || activeTab === 'blocks'">
        <div class="add-row">
          <el-input
            v-model="newHandle"
            placeholder="输入 X 作者 handle，如 alice_dev"
            @keyup.enter="addAuthor(activeTab === 'follows' ? 'follow' : 'block')"
          />
          <el-button type="primary" @click="addAuthor(activeTab === 'follows' ? 'follow' : 'block')">
            {{ activeTab === 'follows' ? '添加关注' : '添加屏蔽' }}
          </el-button>
        </div>

        <div v-if="(activeTab === 'follows' ? follows : blocks).length === 0" class="mgr-empty">
          暂无{{ activeTab === 'follows' ? '关注' : '屏蔽' }}作者
        </div>
        <div v-else class="mgr-list">
          <div
            v-for="a in (activeTab === 'follows' ? follows : blocks)"
            :key="a.handle"
            class="mgr-item"
          >
            <a
              :href="`https://x.com/${a.display_handle || a.handle}`"
              target="_blank"
              rel="noopener noreferrer"
              class="mgr-handle"
            >@{{ a.display_handle || a.handle }}</a>
            <span class="mgr-time text-monospace">{{ a.created_at }}</span>
            <el-button size="small" @click="removeAuthor(a.handle)">移除</el-button>
          </div>
        </div>
      </template>

      <!-- History -->
      <template v-else>
        <div class="hist-filters">
          <button
            v-for="opt in [
              { v: '', l: '全部' },
              { v: 'downloaded', l: '已下载' },
              { v: 'deleted', l: '已删除' },
              { v: 'ignored', l: '已忽略' },
            ]"
            :key="opt.v"
            type="button"
            class="hchip"
            :class="{ 'is-active': historyStatus === opt.v }"
            @click="historyStatus = opt.v"
          >{{ opt.l }}</button>
        </div>

        <div v-if="historyItems.length === 0" class="mgr-empty">暂无历史记录</div>
        <div v-else class="mgr-list">
          <div v-for="h in historyItems" :key="h.id" class="mgr-item">
            <span class="hbadge" :class="`is-${h.status}`">{{ statusLabel(h.status) }}</span>
            <div class="hmain">
              <div class="htitle" :title="h.title || h.id">{{ h.title || h.id }}</div>
              <div class="hmeta text-monospace">
                #{{ h.id }}
                <template v-if="h.tweet_account"> · @{{ h.tweet_account }}</template>
                · {{ h.updated_at }}
              </div>
            </div>
            <a
              v-if="safeHttpUrl(h.tweet_url)"
              :href="safeHttpUrl(h.tweet_url)!"
              target="_blank"
              rel="noopener noreferrer"
              class="icon-link"
              title="原帖"
            >
              <AppIcon name="external" :size="13" />
            </a>
            <el-button size="small" @click="removeHistory(h.id)">允许重下</el-button>
          </div>
        </div>
      </template>
    </div>
  </el-dialog>
</template>

<style scoped>
.mgr-tabs {
  display: flex;
  gap: 20px;
  border-bottom: 1px solid var(--dy-line);
  margin-bottom: 14px;
}
.mtab {
  position: relative;
  border: none;
  background: transparent;
  padding: 6px 0 10px;
  color: var(--dy-text-2);
  font-family: inherit;
  font-size: 16px;
  font-weight: 500;
  cursor: pointer;
}
.mtab.is-active {
  color: #fff;
  font-weight: 600;
}
.mtab.is-active::after {
  content: '';
  position: absolute;
  left: 50%;
  transform: translateX(-50%);
  width: 26px;
  border-radius: 2px;
  bottom: -1px;
  height: 3px;
  background: var(--dy-red);
}

.mgr-body {
  min-height: 200px;
  max-height: 58vh;
  overflow-y: auto;
}

.add-row {
  display: flex;
  gap: 8px;
  margin-bottom: 12px;
}

.hist-filters {
  display: flex;
  flex-wrap: wrap;
  gap: 6px;
  margin-bottom: 12px;
}
.hchip {
  height: 30px;
  padding: 0 10px;
  border-radius: 6px;
  border: 1px solid var(--dy-line);
  background: transparent;
  color: var(--dy-text-2);
  font-family: inherit;
  font-size: 12px;
  cursor: pointer;
}
.hchip.is-active {
  background: white;
  color: var(--dy-bg);
}

.mgr-empty {
  padding: 40px 0;
  text-align: center;
  color: var(--dy-text-3);
  font-size: 13px;
}

.mgr-list {
  display: flex;
  flex-direction: column;
  gap: 6px;
}
.mgr-item {
  display: flex;
  align-items: center;
  gap: 12px;
  padding: 10px 12px;
  border-radius: 10px;
  background: rgba(255, 255, 255, 0.04);
  transition: background-color 0.15s ease;
}
.mgr-item:hover {
  background: rgba(255, 255, 255, 0.07);
}
.mgr-handle {
  overflow-wrap: anywhere;
  color: #fff;
  font-weight: 500;
  text-decoration: none;
  flex: 1;
}
.mgr-handle:hover {
  text-decoration: underline;
}
.mgr-time {
  font-size: 11px;
  color: var(--dy-text-3);
}

.hbadge {
  flex-shrink: 0;
  font-size: 11px;
  font-weight: 600;
  padding: 2px 8px;
  border-radius: 999px;
  background: rgba(255, 255, 255, 0.08);
  color: var(--dy-text-2);
}
.hbadge.is-downloaded {
  background: rgba(0, 196, 140, 0.14);
  color: var(--dy-green);
}
.hbadge.is-deleted {
  background: rgba(255, 171, 0, 0.14);
  color: var(--dy-amber);
}
.hbadge.is-ignored {
  background: rgba(254, 44, 85, 0.14);
  color: var(--dy-red);
}
.hmain {
  flex: 1;
  min-width: 0;
}
.htitle {
  font-size: 13px;
  color: var(--dy-text-1);
  white-space: nowrap;
  overflow: hidden;
  text-overflow: ellipsis;
}
.hmeta {
  font-size: 11px;
  color: var(--dy-text-3);
}
.icon-link {
  color: var(--dy-text-2);
  display: inline-flex;
}
.icon-link:hover {
  color: #fff;
}

@media (max-width: 560px) {
  .hchip { padding-inline: 7px; }
  .mgr-item {
    flex-wrap: wrap;
    gap: 8px;
  }
  .mgr-time {
    display: none;
  }
  .hmeta {
    white-space: nowrap;
    overflow: hidden;
    text-overflow: ellipsis;
  }
}
</style>
