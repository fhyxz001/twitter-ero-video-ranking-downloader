<script setup lang="ts">
import { computed, reactive, ref, watch } from 'vue'
import { ElMessage } from 'element-plus'
import { authorsApi, errorText, historyApi, type AuthorRecord, type HistoryItem } from '@/api'
import { useBackLayer } from '@/composables/useBackLayer'
import { useLibraryStore } from '@/stores/library'
import { cleanHandle, safeHttpUrl } from '@/utils/format'
import AppIcon from '@/components/AppIcon.vue'
import StatePanel from '@/components/common/StatePanel.vue'
import UnderlineTabs from '@/components/common/UnderlineTabs.vue'

type Panel = 'follows' | 'history' | null
const PAGE_SIZE = 50

const props = defineProps<{ modelValue: Panel }>()
const emit = defineEmits<{ (e: 'update:modelValue', panel: Panel): void }>()

const library = useLibraryStore()
const activeTab = ref<'follows' | 'blocks' | 'history'>('follows')
const follows = ref<AuthorRecord[]>([])
const blocks = ref<AuthorRecord[]>([])
const authorsReady = ref(false)
const newHandle = ref('')
const adding = ref(false)
const busy = ref<Set<string>>(new Set())

const history = reactive({
  items: [] as HistoryItem[],
  status: '',
  page: 0,
  total: 0,
  loading: false,
  error: '',
})
let historySeq = 0

const open = computed(() => props.modelValue !== null)
const close = () => emit('update:modelValue', null)
useBackLayer(open, close)

const tabs = computed(() => [
  { id: 'follows', label: '关注', count: follows.value.length },
  { id: 'blocks', label: '屏蔽', count: blocks.value.length },
  { id: 'history', label: '历史', count: history.total },
])
const authors = computed(() => (activeTab.value === 'follows' ? follows.value : blocks.value))
const statusOptions = [
  { id: '', label: '全部' },
  { id: 'downloaded', label: '已下载' },
  { id: 'deleted', label: '已删除' },
  { id: 'ignored', label: '已忽略' },
]
const STATUS: Record<string, { label: string; tone: string }> = {
  downloaded: { label: '已下载', tone: 'is-ok' },
  deleted: { label: '已删除', tone: 'is-warn' },
  ignored: { label: '已忽略', tone: 'is-bad' },
}

function setAuthors(r: { follows: AuthorRecord[]; blocks: AuthorRecord[] }) {
  follows.value = r.follows || []
  blocks.value = r.blocks || []
  authorsReady.value = true
}

async function loadAuthors() {
  try {
    setAuthors(await authorsApi.list())
  } catch {
    // 提示已由拦截器给出
  }
}

/** 切换筛选时旧请求可能晚到，用序号丢弃 */
async function loadHistory(reset = false) {
  if (history.loading && !reset) return
  const seq = ++historySeq
  if (reset) Object.assign(history, { items: [], page: 0 })
  history.loading = true
  history.error = ''
  try {
    const page = history.page + 1
    const r = await historyApi.list({ status: history.status || undefined, page, page_size: PAGE_SIZE })
    if (seq !== historySeq) return
    const known = new Set(history.items.map((i) => i.id))
    history.items.push(...(r.items || []).filter((i) => !known.has(i.id)))
    history.page = page
    history.total = r.pagination?.total ?? history.items.length
  } catch (e) {
    if (seq === historySeq) history.error = errorText(e, '历史记录加载失败')
  } finally {
    if (seq === historySeq) history.loading = false
  }
}

function setBusy(id: string, on: boolean) {
  const next = new Set(busy.value)
  if (on) next.add(id)
  else next.delete(id)
  busy.value = next
}

async function addAuthor() {
  const handle = cleanHandle(newHandle.value)
  if (!handle || adding.value) return
  const relation = activeTab.value === 'follows' ? 'follow' : 'block'
  adding.value = true
  try {
    setAuthors(await authorsApi.set(handle, relation))
    newHandle.value = ''
    library.notify({ type: 'author', handle, relation })
    ElMessage.success(relation === 'follow' ? `已关注 @${handle}` : `已屏蔽 @${handle}`)
  } catch {
    // 提示已由拦截器给出
  } finally {
    adding.value = false
  }
}

async function removeAuthor(handle: string) {
  if (busy.value.has(handle)) return
  setBusy(handle, true)
  try {
    setAuthors(await authorsApi.set(handle, 'none'))
    library.notify({ type: 'author', handle, relation: null })
  } catch {
    // 提示已由拦截器给出
  } finally {
    setBusy(handle, false)
  }
}

async function removeHistory(id: string) {
  if (busy.value.has(id)) return
  setBusy(id, true)
  try {
    await historyApi.remove(id)
    history.items = history.items.filter((i) => i.id !== id)
    history.total = Math.max(0, history.total - 1)
    library.notify({ type: 'history', id })
    ElMessage.success('已移除记录，可以重新下载')
  } catch {
    // 提示已由拦截器给出
  } finally {
    setBusy(id, false)
  }
}

watch(
  () => props.modelValue,
  (panel) => {
    if (!panel) return
    activeTab.value = panel
    newHandle.value = ''
    loadAuthors()
    loadHistory(true)
  }
)
watch(() => history.status, () => open.value && loadHistory(true))
</script>

<template>
  <el-dialog
    :model-value="open"
    title="关注与历史"
    width="min(680px, 94vw)"
    align-center
    @update:model-value="(v: boolean) => !v && close()"
  >
    <UnderlineTabs v-model="activeTab" class="tabs" size="md" :items="tabs" label="关注与历史" />

    <div class="body">
      <template v-if="activeTab !== 'history'">
        <form class="add-row" @submit.prevent="addAuthor">
          <el-input v-model="newHandle" maxlength="40" placeholder="输入 X 作者账号，如 alice_dev" aria-label="作者账号" />
          <el-button type="primary" native-type="submit" :loading="adding" :disabled="!newHandle.trim()">
            {{ activeTab === 'follows' ? '关注' : '屏蔽' }}
          </el-button>
        </form>
        <div v-if="!authorsReady" class="ghosts"><div v-for="n in 4" :key="n" class="dy-skeleton" /></div>
        <StatePanel
          v-else-if="!authors.length"
          :icon="activeTab === 'follows' ? 'following' : 'ban'"
          :title="activeTab === 'follows' ? '还没有关注作者' : '没有屏蔽作者'"
          :text="activeTab === 'follows' ? '刷片时点头像上的加号就能关注' : '被屏蔽作者的视频不会出现在远程视频里'"
        />
        <TransitionGroup v-else tag="ul" name="list">
          <li v-for="a in authors" :key="a.handle" class="row">
            <span class="avatar" aria-hidden="true">{{ (a.display_handle || a.handle)[0]?.toUpperCase() }}</span>
            <a :href="`https://x.com/${encodeURIComponent(a.display_handle || a.handle)}`" target="_blank" rel="noopener noreferrer" class="handle">
              @{{ a.display_handle || a.handle }}
            </a>
            <span class="when">{{ a.created_at }}</span>
            <el-button size="small" :loading="busy.has(a.handle)" @click="removeAuthor(a.handle)">
              {{ activeTab === 'follows' ? '取消关注' : '解除' }}
            </el-button>
          </li>
        </TransitionGroup>
      </template>

      <template v-else>
        <div class="filters" role="group" aria-label="历史状态">
          <button v-for="opt in statusOptions" :key="opt.id" type="button" class="chip" :aria-pressed="history.status === opt.id" @click="history.status = opt.id">
            {{ opt.label }}
          </button>
        </div>
        <div v-if="history.loading && !history.items.length" class="ghosts"><div v-for="n in 5" :key="n" class="dy-skeleton" /></div>
        <StatePanel v-else-if="history.error && !history.items.length" icon="alert-circle" title="加载失败" :text="history.error" error>
          <el-button @click="loadHistory(true)">重试</el-button>
        </StatePanel>
        <StatePanel v-else-if="!history.items.length" icon="history" title="还没有记录" />
        <template v-else>
          <TransitionGroup tag="ul" name="list">
            <li v-for="h in history.items" :key="h.id" class="row">
              <span class="badge" :class="STATUS[h.status]?.tone">{{ STATUS[h.status]?.label || h.status }}</span>
              <div class="info">
                <div class="title" :title="h.title || h.id">{{ h.title || h.id }}</div>
                <div class="sub">{{ [h.tweet_account && `@${cleanHandle(h.tweet_account)}`, h.updated_at].filter(Boolean).join(' · ') }}</div>
              </div>
              <a v-if="safeHttpUrl(h.tweet_url)" :href="safeHttpUrl(h.tweet_url)!" target="_blank" rel="noopener noreferrer" class="icon-btn" title="打开原帖" aria-label="打开原帖">
                <AppIcon name="external" :size="16" />
              </a>
              <el-button size="small" :loading="busy.has(h.id)" @click="removeHistory(h.id)">
                {{ h.status === 'ignored' ? '恢复显示' : '允许重下' }}
              </el-button>
            </li>
          </TransitionGroup>
          <div v-if="history.items.length < history.total" class="more">
            <el-button :loading="history.loading" @click="loadHistory()">{{ history.error ? '重试' : '加载更多' }}</el-button>
          </div>
        </template>
      </template>
    </div>
  </el-dialog>
</template>

<style scoped>
.tabs { margin: -6px 0 14px; border-bottom: 1px solid var(--dy-line); }
.body { height: min(56vh, 520px); margin-right: -12px; padding-right: 12px; overflow-x: hidden; overflow-y: auto; overscroll-behavior: contain; }
.add-row { display: flex; gap: 8px; margin-bottom: 12px; }
.filters { display: flex; flex-wrap: wrap; gap: 8px; margin-bottom: 12px; }
.ghosts { display: grid; gap: 10px; }
.ghosts div { height: 54px; border-radius: 12px; }
ul { position: relative; margin: 0; padding: 0; list-style: none; }
.row { display: flex; align-items: center; gap: 12px; padding: 9px 10px; border-radius: 12px; transition: background-color .18s; }
.row:hover { background: var(--dy-fill-subtle); }
.avatar { display: grid; place-items: center; flex-shrink: 0; width: 36px; height: 36px; border-radius: 50%; background: linear-gradient(140deg, #3b3b44, #1e1e23); font-weight: 700; }
.handle { flex: 1; min-width: 0; overflow: hidden; color: #fff; font-weight: 600; text-decoration: none; text-overflow: ellipsis; }
.handle:hover { text-decoration: underline; }
.when { font-size: 12px; color: var(--dy-text-3); font-variant-numeric: tabular-nums; }
.info { flex: 1; min-width: 0; }
.title { overflow: hidden; font-size: 14px; color: #fff; text-overflow: ellipsis; white-space: nowrap; }
.sub { overflow: hidden; font-size: 12px; color: var(--dy-text-3); text-overflow: ellipsis; white-space: nowrap; font-variant-numeric: tabular-nums; }
.more { display: flex; justify-content: center; padding: 14px 0 6px; }
@media (max-width: 640px) {
  .body { height: 62dvh; }
  .when { display: none; }
  .row { gap: 10px; padding-inline: 4px; }
}
</style>
