<script setup lang="ts">
import { computed, ref } from 'vue'
import { ElMessageBox } from 'element-plus'
import type { ArchiveMode } from '@/api'
import { DEFAULT_CRON, MAX_RULES, type SettingsController } from '@/composables/useSettingsForm'
import { useSessionStore } from '@/stores/session'
import { useSourcesStore } from '@/stores/sources'
import { useStatusStore } from '@/stores/status'
import { copyText } from '@/utils/clipboard'
import AppIcon from '@/components/AppIcon.vue'
import SegmentedControl from '@/components/common/SegmentedControl.vue'

const props = defineProps<{ settings: SettingsController }>()
const emit = defineEmits<{ (e: 'password'): void }>()
const expanded = defineModel<boolean>('expanded', { required: true })

const { form, dir, net } = props.settings
const enabledSources = props.settings.enabledSources
const sources = useSourcesStore()
const session = useSessionStore()
const status = useStatusStore()
const docOpen = ref(false)

const cronPresets = [
  { label: '每天 03:00', value: DEFAULT_CRON },
  { label: '每 6 小时', value: '0 */6 * * *' },
  { label: '每 12 小时', value: '0 */12 * * *' },
  { label: '每周日', value: '0 4 * * 0' },
]
const archiveModes: { id: ArchiveMode; label: string }[] = [
  { id: 'flat', label: '平铺' },
  { id: 'date', label: '按日期' },
  { id: 'author', label: '按作者' },
]

const ranges = computed(() => props.settings.rangesOf(form.defaultSource))
const keyStored = computed(() => Boolean(status.config?.open_api_key_set))
const keyWeak = computed(() => Boolean(status.config?.open_api_key_weak) && form.apiKey === null)
const keyState = computed(() => {
  if (keyWeak.value) return '密钥太短，容易被猜到，建议更换'
  if (form.apiKey) return '新密钥，保存后生效'
  if (form.apiKey === '') return keyStored.value ? '保存后关闭' : '未开启'
  return keyStored.value ? '已开启，密钥不再显示' : '未开启'
})
const netText = computed(() => {
  const probe = net.result?.proxy
  if (!probe) return ''
  return probe.ok ? `连通，${probe.elapsed_ms ?? 0} 毫秒` : probe.error || '连接失败'
})
const advancedCount = computed(
  () =>
    Number(Boolean(form.posterRoot.trim())) +
    Number(keyStored.value) +
    Number(!cronPresets.some((p) => p.value === form.cron.trim())) +
    Number(form.archiveMode !== 'flat') +
    Number(Number(form.minDuration) > 0) +
    Number(form.enabledSources.length < sources.all.length) +
    form.rules.length
)
const curlExample = computed(() =>
  [
    `curl -X POST "${window.location.origin}/api/open/download" \\`,
    `  -H "Content-Type: application/json" \\`,
    `  -d '{"url": "https://example.com/a.mp4", "path": "/data/downloads/a.mp4", "key": "<你的密钥>"}'`,
  ].join('\n')
)

function step(delta: number) {
  form.maxDaily = Math.min(200, Math.max(1, (Number(form.maxDaily) || 1) + delta))
}

async function generateKey() {
  if (keyStored.value && !form.apiKey) {
    try {
      await ElMessageBox.confirm('保存后旧密钥立即失效，正在使用它的程序需要更新。', '更换密钥？', {
        confirmButtonText: '更换',
        cancelButtonText: '取消',
      })
    } catch {
      return
    }
  }
  form.apiKey = Array.from(crypto.getRandomValues(new Uint8Array(16)), (b) => b.toString(16).padStart(2, '0')).join('')
}
</script>

<template>
  <section class="panel" aria-label="下载设置">
    <div class="row">
      <label class="name" for="set-root"><AppIcon name="drive" :size="17" />下载目录</label>
      <div class="control">
        <el-input id="set-root" v-model="form.downloadRoot" placeholder="/data/downloads" />
        <span class="dir" :class="`is-${dir.state}`" :title="dir.error || (dir.state === 'ok' ? '目录可用' : '正在检查')">
          <AppIcon :name="dir.state === 'ok' ? 'check-circle' : dir.state === 'bad' ? 'alert-circle' : 'loader'" :size="18" :class="{ spin: dir.state === 'checking' }" />
        </span>
        <p v-if="dir.state === 'bad'" class="note is-bad" role="status">{{ dir.error }}</p>
      </div>
    </div>

    <div class="row">
      <label class="name" for="set-proxy"><AppIcon name="globe" :size="17" />代理</label>
      <div class="control">
        <el-input id="set-proxy" v-model="form.proxy" placeholder="留空直连，例如 http://192.168.1.2:7890" />
        <el-button :loading="net.checking" @click="settings.checkProxy"><AppIcon v-if="!net.checking" name="wifi" :size="15" />测速</el-button>
        <p v-if="netText" class="note" :class="net.result?.proxy.ok ? 'is-ok' : 'is-bad'" role="status">{{ netText }}</p>
      </div>
    </div>

    <div class="row">
      <div class="name"><AppIcon name="flame" :size="17" />下载什么</div>
      <div class="control">
        <SegmentedControl
          v-if="enabledSources.length"
          label="默认数据源"
          :items="enabledSources"
          :model-value="form.defaultSource"
          @update:model-value="settings.setDefaultSource"
        />
        <SegmentedControl v-if="ranges.length" v-model="form.range" label="榜单" :items="ranges" />
        <p v-if="sources.error" class="note is-bad">
          数据源读取失败：{{ sources.error }} <button type="button" class="link" @click="sources.load(true)">重试</button>
        </p>
        <div class="stepper" role="group" aria-label="每次最多下载">
          <button type="button" aria-label="减少" @click="step(-1)">−</button>
          <input v-model.number="form.maxDaily" type="number" inputmode="numeric" min="1" max="200" aria-label="每次最多下载数量" />
          <button type="button" aria-label="增加" @click="step(1)">+</button>
        </div>
      </div>
    </div>

    <div class="row">
      <div class="name"><AppIcon name="clock" :size="17" />定时</div>
      <div class="control">
        <el-switch v-model="form.autoDownload" aria-label="定时下载" />
        <button
          v-for="p in cronPresets"
          :key="p.value"
          type="button"
          class="chip"
          :aria-pressed="form.autoDownload && form.cron.trim() === p.value"
          :disabled="!form.autoDownload"
          @click="form.cron = p.value"
        >{{ p.label }}</button>
      </div>
    </div>

    <button type="button" class="expand" :aria-expanded="expanded" @click="expanded = !expanded">
      <AppIcon name="settings" :size="16" />高级设置<span v-if="advancedCount" class="badge">{{ advancedCount }}</span>
      <AppIcon class="arrow" name="chevron-down" :size="17" />
    </button>

    <div class="dy-collapse" :class="{ 'is-open': expanded }">
      <div class="advanced">
        <div class="row">
          <label class="name" for="set-media"><AppIcon name="folder" :size="17" />媒体目录</label>
          <div class="control"><el-input id="set-media" v-model="form.posterRoot" placeholder="本地视频页的目录，留空则用下载目录" /></div>
        </div>
        <div class="row">
          <label class="name" for="set-cron"><AppIcon name="clock" :size="17" />Cron</label>
          <div class="control"><el-input id="set-cron" v-model="form.cron" class="text-monospace" :placeholder="DEFAULT_CRON" :disabled="!form.autoDownload" /></div>
        </div>
        <div class="row">
          <div class="name"><AppIcon name="layers" :size="17" />归档</div>
          <div class="control">
            <SegmentedControl label="归档方式" :items="archiveModes" :model-value="form.archiveMode" @update:model-value="form.archiveMode = $event as ArchiveMode" />
            <label class="number">跳过短于 <input v-model.number="form.minDuration" type="number" inputmode="numeric" min="0" max="3600" /> 秒的视频</label>
          </div>
        </div>
        <div class="row">
          <div class="name"><AppIcon name="discover" :size="17" />数据源</div>
          <div class="control">
            <button
              v-for="s in sources.all"
              :key="s.id"
              type="button"
              class="chip"
              :aria-pressed="form.enabledSources.includes(s.id)"
              :title="s.note"
              @click="settings.toggleSource(s.id)"
            ><AppIcon v-if="form.enabledSources.includes(s.id)" name="check" :size="13" :stroke-width="3" />{{ s.label }}</button>
          </div>
        </div>
        <div class="row">
          <div class="name"><AppIcon name="bolt" :size="17" />附加规则</div>
          <div class="control is-column">
            <p v-if="!form.rules.length" class="note">定时任务执行时，可以顺便从别的榜单再下载一些</p>
            <TransitionGroup name="list">
              <div v-for="(rule, index) in form.rules" :key="rule.key" class="rule">
                <el-switch v-model="rule.enabled" size="small" :aria-label="`启用规则 ${index + 1}`" />
                <el-select :model-value="rule.source" size="small" aria-label="数据源" @change="settings.setRuleSource(rule, $event)">
                  <el-option v-for="s in enabledSources" :key="s.id" :label="s.label" :value="s.id" />
                </el-select>
                <el-select v-model="rule.range" size="small" aria-label="榜单">
                  <el-option v-for="r in settings.rangesOf(rule.source)" :key="r.id" :label="r.label" :value="r.id" />
                </el-select>
                <label class="number">最多 <input v-model.number="rule.max_downloads" type="number" inputmode="numeric" min="1" max="100" /> 个</label>
                <button type="button" class="icon-btn is-danger" :aria-label="`删除规则 ${index + 1}`" @click="form.rules.splice(index, 1)"><AppIcon name="x" :size="16" /></button>
              </div>
            </TransitionGroup>
            <el-button v-if="form.rules.length < MAX_RULES" size="small" @click="settings.addRule"><AppIcon name="plus" :size="14" />添加规则</el-button>
          </div>
        </div>
        <div class="row">
          <div class="name"><AppIcon name="code" :size="17" />开放接口</div>
          <div class="control">
            <template v-if="form.apiKey">
              <code class="key">{{ form.apiKey }}</code>
              <el-button size="small" @click="copyText(form.apiKey, '密钥已复制')"><AppIcon name="copy" :size="14" />复制</el-button>
              <el-button size="small" @click="form.apiKey = null">取消</el-button>
              <p class="note is-warn">只显示这一次，请先复制再保存</p>
            </template>
            <template v-else>
              <span class="note" :class="{ 'is-warn': keyWeak }">{{ keyState }}</span>
              <el-button size="small" @click="generateKey">{{ keyStored ? '更换密钥' : '生成密钥' }}</el-button>
              <el-button v-if="keyStored && form.apiKey === null" size="small" type="danger" @click="form.apiKey = ''">关闭接口</el-button>
              <el-button v-if="form.apiKey === ''" size="small" @click="form.apiKey = null">撤销</el-button>
              <el-button size="small" @click="docOpen = true">使用示例</el-button>
            </template>
            <div v-if="form.apiKey || (keyStored && form.apiKey === null)" class="open-more">
              <label>还能写入的目录<el-input v-model="form.openDirs" type="textarea" :autosize="{ minRows: 1, maxRows: 5 }" placeholder="每行一个。下载目录和媒体目录本来就能写入，不用填" /></label>
              <label class="is-row"><el-switch v-model="form.openLan" size="small" />允许下载局域网内的地址</label>
            </div>
          </div>
        </div>
        <div class="row">
          <div class="name"><AppIcon name="lock" :size="17" />后台密码</div>
          <div class="control">
            <span class="note">{{ session.passwordSet ? '已设置，打开后台需要登录' : '未设置，局域网内任何人都能打开' }}</span>
            <el-button size="small" @click="emit('password')">{{ session.passwordSet ? '修改密码' : '设置密码' }}</el-button>
          </div>
        </div>
      </div>
    </div>

    <el-dialog v-model="docOpen" title="开放下载接口" width="min(620px, 94vw)" align-center append-to-body>
      <p class="doc-text">其他程序带上密钥调用这个地址，就能让 NAS 下载指定链接。只能写入下载目录、媒体目录和你额外允许的目录，同名文件不会被覆盖。</p>
      <pre class="doc-code text-monospace">{{ curlExample }}</pre>
      <template #footer>
        <div class="dialog-footer">
          <el-button @click="docOpen = false">关闭</el-button>
          <el-button type="primary" @click="copyText(curlExample)"><AppIcon name="copy" :size="14" />复制</el-button>
        </div>
      </template>
    </el-dialog>
  </section>
</template>

<style scoped>
.panel { border-radius: var(--dy-radius-lg); background: var(--dy-surface); overflow: hidden; }
.row { display: flex; gap: 20px; padding: 13px 22px; }
.row + .row { border-top: 1px solid var(--dy-line); }
.name { display: flex; align-items: center; gap: 9px; flex-shrink: 0; width: 104px; min-height: 36px; align-self: flex-start; font-size: 14px; font-weight: 500; color: var(--dy-text-2); }
.control { flex: 1; display: flex; align-items: center; flex-wrap: wrap; gap: 10px; min-width: 0; }
.control > .el-input { flex: 1 1 220px; width: auto; }
.control :deep(.el-button + .el-button) { margin-left: 0; }
.control.is-column { flex-direction: column; align-items: flex-start; position: relative; }

.dir { display: grid; place-items: center; width: 36px; height: 36px; color: var(--dy-text-3); }
.dir.is-ok { color: var(--dy-cyan); }
.dir.is-bad { color: var(--dy-red-ink); }
.note { margin: 0; font-size: 13px; color: var(--dy-text-3); overflow-wrap: anywhere; }
p.note { flex-basis: 100%; }
.is-column p.note { flex-basis: auto; }
.note.is-ok { color: var(--dy-cyan); }
.note.is-bad { color: var(--dy-red-ink); }
.note.is-warn { color: var(--dy-gold); }
.link { padding: 0; border: 0; background: none; color: #fff; font: inherit; text-decoration: underline; cursor: pointer; }

.stepper { display: inline-flex; height: 36px; border-radius: 10px; background: var(--dy-fill-subtle); overflow: hidden; }
.stepper button { width: 36px; border: 0; background: none; color: var(--dy-text-2); font-size: 18px; cursor: pointer; transition: background-color .18s; }
.stepper button:hover { background: var(--dy-fill); color: #fff; }
input[type='number'] { border: 0; outline-offset: -2px; color: #fff; font-family: inherit; font-size: 14px; font-weight: 600; text-align: center; font-variant-numeric: tabular-nums; appearance: textfield; }
input[type='number']::-webkit-inner-spin-button { appearance: none; }
.stepper input { width: 46px; background: none; }
.number { display: inline-flex; align-items: center; gap: 8px; font-size: 13px; color: var(--dy-text-2); white-space: nowrap; }
.number input { width: 56px; height: 32px; border-radius: 8px; background: var(--dy-fill); }

.expand { display: flex; align-items: center; gap: 9px; width: 100%; height: 50px; padding: 0 22px; border: 0; border-top: 1px solid var(--dy-line); background: none; color: var(--dy-text-2); font-family: inherit; font-size: 14px; font-weight: 500; cursor: pointer; transition: color .18s, background-color .18s; }
.expand:hover { color: #fff; background: var(--dy-fill-subtle); }
.arrow { margin-left: auto; transition: transform .34s var(--dy-ease); }
[aria-expanded='true'] .arrow { transform: rotate(180deg); }
.advanced { background: var(--dy-raised); }
.advanced .row:first-child { border-top: 1px solid var(--dy-line); }

.rule { display: flex; align-items: center; flex-wrap: wrap; gap: 10px; }
.rule .el-select { width: 116px; }
.key { padding: 6px 10px; border-radius: 8px; background: var(--dy-fill); font-size: 13px; overflow-wrap: anywhere; user-select: all; }
.open-more { display: grid; gap: 10px; flex-basis: 100%; }
.open-more label { display: grid; gap: 6px; font-size: 13px; color: var(--dy-text-3); }
.open-more .is-row { display: flex; align-items: center; gap: 8px; }
.doc-text { margin: 0 0 12px; font-size: 14px; color: var(--dy-text-2); }
.doc-code { margin: 0; padding: 14px; border-radius: 12px; background: #000; font-size: 13px; line-height: 1.7; overflow-x: auto; }

@media (max-width: 640px) {
  .row { flex-direction: column; gap: 6px; padding: 12px 14px; }
  .name { width: auto; min-height: 26px; }
  .expand { padding: 0 14px; }
  .control > .el-input { flex-basis: 180px; }
  .stepper { height: 40px; }
  .stepper button { width: 44px; }
  .number input { height: 38px; font-size: 16px; }
  .rule { padding: 10px; border-radius: 12px; background: var(--dy-fill-subtle); }
  .rule .el-select { flex: 1 1 100px; width: auto; }
}
</style>
