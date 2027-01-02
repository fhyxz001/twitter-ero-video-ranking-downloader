<script setup lang="ts">
import { computed, onBeforeUnmount, onMounted, reactive, ref } from 'vue'
import { ElMessage, ElMessageBox } from 'element-plus'
import { errorText, phoneApi, type NasServices, type PairedDevice, type Pairing } from '@/api'
import { usePhoneStore } from '@/stores/phone'
import { useSourcesStore } from '@/stores/sources'
import { copyText } from '@/utils/clipboard'
import { fmtUnixAgo } from '@/utils/format'
import { nasCoverUrl, remoteCoverUrls } from '@/utils/media'
import { useStatusStore } from '@/stores/status'
import { isLanAddress, isPhoneBrowser, pairingUri } from '@/utils/pairing'
import AppIcon from '@/components/AppIcon.vue'
import CoverMedia from '@/components/common/CoverMedia.vue'
import QrCode from '@/components/common/QrCode.vue'
import SegmentedControl from '@/components/common/SegmentedControl.vue'
import StatePanel from '@/components/common/StatePanel.vue'

const CODE_LIFETIME = 300

const phone = usePhoneStore()
const sources = useSourcesStore()
const statusStore = useStatusStore()

const loading = ref(true)
const loadError = ref('')
const envToken = ref(false)
const devices = ref<PairedDevice[]>([])
const revoking = ref<Set<string>>(new Set())

// ---- 配对 ----

const pairing = ref<Pairing | null>(null)
const pairingBusy = ref(false)
const secondsLeft = ref(0)
const justPaired = ref('')
const host = ref(window.location.hostname)
/** NAS 与浏览器时钟不一致时，按收到配对码的时刻倒计时 */
let expiresAt = 0
let ticker: number | null = null
let poller: number | null = null

const port = Number(window.location.port) || (window.location.protocol === 'https:' ? 443 : 80)
const tls = window.location.protocol === 'https:'
const hostValid = computed(() => isLanAddress(host.value) || (tls && /^[a-z0-9.-]+\.[a-z]{2,}$/i.test(host.value.trim())))
const uri = computed(() => (pairing.value && hostValid.value ? pairingUri(host.value, port, pairing.value.code, tls) : ''))
const onPhone = isPhoneBrowser()
const clock = computed(() => `${Math.floor(secondsLeft.value / 60)}:${String(secondsLeft.value % 60).padStart(2, '0')}`)

function stopTimers() {
  if (ticker !== null) window.clearInterval(ticker)
  if (poller !== null) window.clearInterval(poller)
  ticker = poller = null
}

function showPairing(next: Pairing | null, lifetime?: number) {
  stopTimers()
  pairing.value = next
  if (!next) return
  const left = lifetime ?? Math.min(CODE_LIFETIME, next.expires_at - Date.now() / 1000)
  expiresAt = performance.now() + left * 1000
  const tick = () => {
    secondsLeft.value = Math.max(0, Math.round((expiresAt - performance.now()) / 1000))
    if (secondsLeft.value === 0) showPairing(null)
  }
  tick()
  if (!pairing.value) return
  ticker = window.setInterval(tick, 1000)
  poller = window.setInterval(checkPaired, 2000)
}

/** 手机配对成功后配对码会失效，设备列表多出一台 */
async function checkPaired() {
  if (document.hidden) return
  const code = pairing.value?.code
  if (!code) return
  try {
    const r = await phoneApi.get(true)
    if (pairing.value?.code !== code) return
    const known = new Set(devices.value.map((d) => d.id))
    const added = (r.devices || []).find((d) => !known.has(d.id))
    devices.value = r.devices || []
    if (added) {
      justPaired.value = added.id
      ElMessage.success(`「${added.name || '手机'}」已连接`)
      showPairing(null)
    } else if (!r.pairing) {
      ElMessage.warning('配对码已失效，可能是输错次数过多，请重新生成')
      showPairing(null)
    }
  } catch {
    // 网络抖动，下次再查
  }
}

async function startPairing() {
  if (pairingBusy.value) return
  pairingBusy.value = true
  justPaired.value = ''
  try {
    const next = await phoneApi.startPairing()
    useServerHost(next.uri)
    showPairing(next, CODE_LIFETIME)
  } catch {
    // 提示已由拦截器给出
  } finally {
    pairingBusy.value = false
  }
}

/** 用 localhost 打开后台时，手机连不上这个地址，改用服务端知道的局域网 IP */
function useServerHost(serverUri: string | null) {
  if (hostValid.value) return
  const fromServer = serverUri?.match(/[?&]h=([^&]+)/)?.[1]
  if (fromServer && isLanAddress(decodeURIComponent(fromServer))) host.value = decodeURIComponent(fromServer)
}

async function stopPairing() {
  showPairing(null)
  try {
    await phoneApi.stopPairing()
  } catch {
    // 提示已由拦截器给出；配对码最迟 5 分钟后自动失效
  }
}

async function revoke(device: PairedDevice) {
  try {
    await ElMessageBox.confirm('这台手机会立即断开，之后需要重新配对才能使用。', `移除「${device.name || '未命名设备'}」？`, {
      confirmButtonText: '移除',
      cancelButtonText: '取消',
    })
  } catch {
    return
  }
  revoking.value = new Set(revoking.value).add(device.id)
  try {
    await phoneApi.revoke(device.id)
    devices.value = devices.value.filter((d) => d.id !== device.id)
    ElMessage.success('已移除')
  } catch {
    // 提示已由拦截器给出
  } finally {
    const left = new Set(revoking.value)
    left.delete(device.id)
    revoking.value = left
  }
}

// ---- 服务信息 ----

const form = reactive({
  name: '',
  concurrency: '2',
  webdav: { on: false, port: 5005, tls: false, base_path: '' },
  smb: { on: false, port: 445, share: '', base_path: '' },
  openlist: { on: false, port: 5244, tls: false, base_path: '/' },
})
const baseline = ref('')
const saving = ref(false)
const dirty = computed(() => Boolean(baseline.value) && JSON.stringify(form) !== baseline.value)
const concurrencyItems = ['1', '2', '3'].map((id) => ({ id, label: `${id} 个` }))

function fillForm(r: { name: string; concurrency: number; services: NasServices | null }) {
  const s = r.services
  form.name = r.name || ''
  form.concurrency = String(Math.min(3, Math.max(1, r.concurrency || 2)))
  Object.assign(form.webdav, { on: Boolean(s?.webdav) }, s?.webdav)
  Object.assign(form.smb, { on: Boolean(s?.smb) }, s?.smb)
  Object.assign(form.openlist, { on: Boolean(s?.openlist) }, s?.openlist)
  baseline.value = JSON.stringify(form)
}

const validPort = (port: number) => Number.isInteger(port) && port >= 1 && port <= 65535

async function save() {
  for (const [key, label] of [['webdav', 'WebDAV'], ['smb', 'SMB'], ['openlist', 'OpenList']] as const) {
    if (form[key].on && !validPort(form[key].port)) return ElMessage.error(`${label} 的端口应在 1 到 65535 之间`)
  }
  if (form.smb.on && !form.smb.share.trim()) return ElMessage.error('请填写 SMB 共享名')
  saving.value = true
  const { webdav, smb, openlist } = form
  const snapshot = JSON.stringify(form)
  try {
    const saved = await phoneApi.save({
      name: form.name.trim(),
      concurrency: Number(form.concurrency),
      services: {
        webdav: webdav.on ? { port: webdav.port, tls: webdav.tls, base_path: webdav.base_path.trim() } : null,
        smb: smb.on ? { port: smb.port, share: smb.share.trim(), base_path: smb.base_path.trim() } : null,
        openlist: openlist.on ? { port: openlist.port, tls: openlist.tls, base_path: openlist.base_path.trim() } : null,
      },
    })
    // 服务端会规整路径写法；保存期间又改过的话保留用户的输入
    if (JSON.stringify(form) === snapshot) fillForm(saved)
    else baseline.value = snapshot
    ElMessage.success('已保存，手机下次连接时自动读取')
  } catch {
    // 提示已由拦截器给出
  } finally {
    saving.value = false
  }
}

// ---- 加载 ----

async function load() {
  loading.value = true
  loadError.value = ''
  try {
    const r = await phoneApi.get(true)
    envToken.value = Boolean(r.env_token)
    devices.value = r.devices || []
    fillForm(r)
    if (r.pairing) {
      useServerHost(r.pairing.uri)
      showPairing(r.pairing)
    }
  } catch (e) {
    loadError.value = errorText(e, '加载失败')
  } finally {
    loading.value = false
  }
  sources.load()
  phone.loadLater().catch(() => {})
}

const platformLabel = (platform: string) => ({ android: 'Android', harmony: '鸿蒙' })[platform] || platform || '手机'

onMounted(load)
onBeforeUnmount(stopTimers)
</script>

<template>
  <div class="page">
    <header class="head">
      <h1>手机连接</h1>
      <p>配对一次，手机就能把视频推送到 NAS，也能直接播放 NAS 里的视频</p>
    </header>

    <StatePanel v-if="loadError" icon="alert-circle" title="加载失败" :text="loadError" error><el-button @click="load">重试</el-button></StatePanel>
    <div v-else-if="loading" class="grid" aria-label="正在加载"><div class="dy-skeleton ghost" /><div class="dy-skeleton ghost" /></div>

    <div v-else class="grid">
      <!-- 配对 -->
      <section class="card pair" aria-label="配对新手机">
        <Transition name="swap" mode="out-in">
          <div v-if="pairing" key="code" class="pair-on" :class="{ 'is-phone': onPhone }">
            <div v-if="uri" class="qr"><QrCode :text="uri" label="配对二维码，用 Xtok 扫描" /></div>
            <div v-else class="qr is-empty"><AppIcon name="qr" :size="44" /><span>填写 NAS 的局域网 IP 后显示二维码</span></div>
            <div class="pair-info">
              <h2>{{ onPhone ? '在 Xtok 里打开，或输入配对码' : '用 Xtok 扫码，或输入配对码' }}</h2>
              <button type="button" class="code" title="点击复制" :aria-label="`配对码 ${pairing.code.split('').join(' ')}，点击复制`" @click="copyText(pairing.code, '配对码已复制')">
                <span v-for="(digit, i) in pairing.code" :key="i" :style="{ '--i': i }">{{ digit }}</span>
              </button>
              <label class="host">手机要连接的地址
                <span><el-input v-model="host" inputmode="decimal" placeholder="192.168.1.10" aria-label="NAS 局域网 IP" :aria-invalid="!hostValid" />:{{ port }}</span>
              </label>
              <p v-if="!hostValid" class="warn">现在是用「{{ host || '空地址' }}」打开的后台，手机连不上。请改成 NAS 的局域网 IP。</p>
              <div class="timer" :class="{ 'is-short': secondsLeft <= 30 }">
                <i><b :style="{ transform: `scaleX(${secondsLeft / CODE_LIFETIME})` }" /></i><span>{{ clock }} 后失效</span>
              </div>
              <div class="pair-actions">
                <a v-if="onPhone && uri" class="open-app" :href="uri">在本机的 Xtok 中打开</a>
                <el-button :loading="pairingBusy" @click="startPairing">换一个</el-button>
                <el-button @click="stopPairing">取消</el-button>
              </div>
            </div>
          </div>
          <div v-else key="idle" class="pair-off">
            <span class="phone-art" aria-hidden="true"><AppIcon name="phone" :size="46" :stroke-width="1.5" /></span>
            <h2>{{ devices.length ? '连接另一台手机' : '连接你的手机' }}</h2>
            <p>手机和 NAS 在同一个局域网，扫码即可，不用填地址和密码</p>
            <el-button type="primary" class="start" :loading="pairingBusy" @click="startPairing"><AppIcon v-if="!pairingBusy" name="qr" :size="17" />生成配对码</el-button>
          </div>
        </Transition>
      </section>

      <div class="stack">
        <!-- 设备 -->
        <section class="card" aria-label="已连接的手机">
          <div class="card-head"><h2>已连接的手机</h2><span class="badge">{{ devices.length }}</span></div>
          <StatePanel v-if="!devices.length" icon="phone" title="还没有手机连接" class="compact" />
          <TransitionGroup v-else tag="ul" name="list">
            <li v-for="device in devices" :key="device.id" class="device" :class="{ 'is-new': device.id === justPaired }">
              <span class="device-icon"><AppIcon name="phone" :size="20" /></span>
              <div>
                <strong>{{ device.name || '未命名设备' }}</strong>
                <span>{{ platformLabel(device.platform) }} · {{ device.last_seen ? `${fmtUnixAgo(device.last_seen)}使用过` : '还没有使用' }}</span>
              </div>
              <el-button size="small" :loading="revoking.has(device.id)" @click="revoke(device)">移除</el-button>
            </li>
          </TransitionGroup>
          <p v-if="envToken" class="foot">环境变量 XTOK_API_TOKEN 也在生效，用它连接的旧版 App 不在此列表中</p>
        </section>

        <!-- 稍后再看 -->
        <section class="card" aria-label="发到手机的视频">
          <div class="card-head"><h2>发到手机的视频</h2><span class="badge">{{ phone.later.length }}</span></div>
          <p class="lead">刷片时点「发到手机」，视频会出现在 App 的稍后再看里。App 需要开启同步。</p>
          <StatePanel v-if="!phone.later.length" icon="send-phone" title="还没有发送过视频" class="compact" />
          <TransitionGroup v-else tag="ul" name="list" class="later">
            <li v-for="item in phone.later" :key="item.video_id">
              <CoverMedia class="later-cover" :cover-urls="item.media_key ? [nasCoverUrl(item.media_key)] : remoteCoverUrls(item.thumbnail, statusStore.hasProxy)" :video-urls="[]" alt="" />
              <div>
                <strong>{{ item.title || item.video_id }}</strong>
                <span>{{ [sources.label(item.source), item.author && `@${item.author}`, fmtUnixAgo(item.updated_at)].filter(Boolean).join(' · ') }}</span>
              </div>
              <button type="button" class="icon-btn" title="从手机移除" :aria-label="`移除 ${item.title || item.video_id}`" @click="phone.removeLater(item.video_id)"><AppIcon name="x" :size="17" /></button>
            </li>
          </TransitionGroup>
        </section>
      </div>

      <!-- 服务 -->
      <section class="card" aria-label="NAS 服务">
        <div class="card-head"><h2>NAS 服务</h2></div>
        <p class="lead">只填这一次。手机配对后自动建立连接，地址都用 NAS 的 IP，账号密码在手机上填。</p>
        <form @submit.prevent="save">
          <label class="field"><span>显示名称</span><el-input v-model="form.name" maxlength="40" placeholder="家里的 NAS" /></label>
          <div class="field"><span>同时下载</span><SegmentedControl v-model="form.concurrency" label="同时下载数量" :items="concurrencyItems" /></div>

          <div v-for="svc in (['webdav', 'openlist'] as const)" :key="svc" class="service" :class="{ 'is-on': form[svc].on }">
            <label class="service-head"><strong>{{ svc === 'webdav' ? 'WebDAV' : 'OpenList' }}</strong><el-switch v-model="form[svc].on" /></label>
            <div class="dy-collapse" :class="{ 'is-open': form[svc].on }"><div class="service-body">
              <label>端口<el-input v-model.number="form[svc].port" type="number" inputmode="numeric" min="1" max="65535" /></label>
              <label class="is-wide">路径<el-input v-model="form[svc].base_path" :placeholder="svc === 'webdav' ? '/video' : '/'" /></label>
              <label class="is-switch">HTTPS<el-switch v-model="form[svc].tls" /></label>
            </div></div>
          </div>
          <div class="service" :class="{ 'is-on': form.smb.on }">
            <label class="service-head"><strong>SMB</strong><el-switch v-model="form.smb.on" /></label>
            <div class="dy-collapse" :class="{ 'is-open': form.smb.on }"><div class="service-body">
              <label>端口<el-input v-model.number="form.smb.port" type="number" inputmode="numeric" min="1" max="65535" /></label>
              <label>共享名<el-input v-model="form.smb.share" placeholder="video" /></label>
              <label>子目录<el-input v-model="form.smb.base_path" placeholder="可不填" /></label>
            </div></div>
          </div>
          <el-button type="primary" native-type="submit" class="save" :loading="saving" :disabled="!dirty">{{ dirty ? '保存' : '已保存' }}</el-button>
        </form>
      </section>
    </div>
  </div>
</template>

<style scoped>
.page { max-width: 1240px; margin: 0 auto; }
.head { padding: 4px 0 16px; }
h1 { margin: 0; font-size: 24px; font-weight: 700; line-height: 32px; }
.head p { margin: 4px 0 0; font-size: 14px; color: var(--dy-text-2); }
h2 { margin: 0; font-size: 17px; font-weight: 700; }
.grid { display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 14px; align-items: start; }
.stack { display: grid; gap: inherit; min-width: 0; }
.ghost { height: 320px; border-radius: 14px; }
.card { min-width: 0; padding: 20px 22px; border-radius: var(--dy-radius-lg); background: var(--dy-surface); animation: dy-rise .46s var(--dy-ease) both; }
.stack .card { animation-delay: .05s; }
.stack + .card, .stack .card + .card { animation-delay: .1s; }
.card-head { display: flex; align-items: center; gap: 8px; margin-bottom: 8px; }
.lead, .foot { margin: 0 0 14px; font-size: 13px; line-height: 1.7; color: var(--dy-text-3); }
.foot { margin: 12px 0 0; }
.compact { padding: 26px 12px 18px; }
ul { position: relative; margin: 0 -8px; padding: 0; list-style: none; }

.pair { grid-column: 1 / -1; min-height: 264px; display: grid; align-items: center; background: radial-gradient(60% 120% at 12% 0, rgba(37, 244, 238, .09), transparent 70%), radial-gradient(60% 130% at 92% 100%, rgba(254, 44, 85, .13), transparent 70%), var(--dy-surface); }
.pair-off { display: grid; justify-items: center; gap: 8px; text-align: center; }
.pair-off p { margin: 0 0 12px; max-width: 440px; text-wrap: balance; font-size: 14px; color: var(--dy-text-2); }
.phone-art { margin-bottom: 4px; color: #fff; filter: drop-shadow(-2.5px 0 var(--dy-cyan)) drop-shadow(2.5px 0 var(--dy-red)); }
.start { height: 44px !important; padding-inline: 26px !important; font-size: 16px; }
.pair-on { display: flex; align-items: center; justify-content: center; gap: 40px; }
.qr { flex-shrink: 0; width: 224px; }
.qr.is-empty { display: grid; place-content: center; justify-items: center; gap: 10px; height: 224px; padding: 24px; border: 1px dashed var(--dy-line-strong); border-radius: 14px; color: var(--dy-text-3); font-size: 13px; text-align: center; }
.pair-info { display: grid; gap: 12px; width: min(360px, 100%); }
.code { display: flex; gap: 8px; padding: 0; border: 0; border-radius: 12px; background: none; color: #fff; font-family: inherit; cursor: pointer; }
.code span { display: grid; place-items: center; flex: 1; height: 58px; border-radius: 12px; background: var(--dy-surface-high); font-size: 30px; font-weight: 800; font-variant-numeric: tabular-nums; animation: dy-rise .42s var(--dy-ease) both; animation-delay: calc(var(--i) * 45ms); }
.code:hover span { background: #303036; }
.host { display: grid; gap: 6px; font-size: 13px; color: var(--dy-text-2); }
.host > span { display: flex; align-items: center; gap: 8px; color: #fff; font-variant-numeric: tabular-nums; }
.warn { margin: 0; font-size: 13px; line-height: 1.6; color: var(--dy-gold); }
.timer { display: flex; align-items: center; gap: 12px; font-size: 13px; color: var(--dy-text-2); font-variant-numeric: tabular-nums; }
.timer i { flex: 1; height: 3px; border-radius: 2px; background: var(--dy-fill-strong); overflow: hidden; }
.timer b { display: block; height: 100%; background: var(--dy-cyan); transform-origin: left; transition: transform 1s linear; }
.timer.is-short { color: var(--dy-red-ink); }
.timer.is-short b { background: var(--dy-red); }
.pair-actions { display: flex; flex-wrap: wrap; gap: 8px; }
.pair-actions .el-button + .el-button { margin-left: 0; }
.open-app { display: grid; place-items: center; flex-basis: 100%; height: 46px; border-radius: 12px; background: var(--dy-red-solid); color: #fff; font-size: 16px; font-weight: 700; text-decoration: none; }
.swap-enter-active { transition: opacity .28s ease, transform .4s var(--dy-ease); }
.swap-leave-active { transition: opacity .14s ease; }
.swap-enter-from { opacity: 0; transform: scale(.94); }
.swap-leave-to { opacity: 0; }

.device { display: flex; align-items: center; gap: 12px; padding: 10px 8px; border-radius: 12px; }
.device:hover { background: var(--dy-fill-subtle); }
.device.is-new { animation: glow 2.4s ease; }
@keyframes glow { 0%, 60% { background: rgba(37, 244, 238, .16); } }
.device-icon { display: grid; place-items: center; flex-shrink: 0; width: 42px; height: 42px; border-radius: 12px; background: var(--dy-surface-high); }
.device div, .later div:last-of-type { flex: 1; min-width: 0; display: grid; }
li strong { overflow: hidden; font-size: 14px; font-weight: 600; text-overflow: ellipsis; white-space: nowrap; }
li span { overflow: hidden; font-size: 12px; color: var(--dy-text-3); text-overflow: ellipsis; white-space: nowrap; }

form { display: grid; gap: 12px; }
.field { display: flex; align-items: center; gap: 14px; font-size: 14px; color: var(--dy-text-2); }
.field > span { flex-shrink: 0; width: 66px; }
.service { border-radius: 12px; background: var(--dy-fill-subtle); transition: background-color .2s; }
.service-head { display: flex; align-items: center; justify-content: space-between; height: 48px; padding: 0 14px; cursor: pointer; }
.service-head strong { font-size: 14px; color: var(--dy-text-2); transition: color .2s; }
.is-on .service-head strong { color: #fff; }
.service-body { display: grid; grid-template-columns: 96px 1fr auto; gap: 12px; padding: 0 14px; }
.service-body::after { content: ''; grid-column: 1 / -1; height: 2px; }
.service-body label { display: grid; gap: 5px; font-size: 12px; color: var(--dy-text-3); }
.service-body .is-switch { justify-items: center; }
.service:last-of-type .service-body { grid-template-columns: 96px 1fr 1fr; }
.save { justify-self: start; min-width: 108px; }

.later { max-height: 420px; overflow-y: auto; }
.later li { display: flex; align-items: center; gap: 12px; padding: 8px; border-radius: 12px; }
.later li:hover { background: var(--dy-fill-subtle); }
.later-cover { flex-shrink: 0; width: 46px; height: 60px; border-radius: 8px; cursor: default; }

@media (max-width: 860px) { .grid { grid-template-columns: minmax(0, 1fr); } }
@media (max-width: 640px) {
  .page { padding-top: 4px; }
  h1 { font-size: 22px; }
  .head { padding-inline: 2px; }
  .grid { gap: 10px; }
  .card { padding: 18px 14px; }
  .pair-on { flex-direction: column; gap: 20px; }
  /* 手机自己扫不了自己的屏幕，二维码往后放 */
  .is-phone .qr { order: 1; }
  .qr { width: min(224px, 62vw); }
  .code span { height: 54px; }
  .service-body { grid-template-columns: 84px 1fr auto; }
  .service:last-of-type .service-body { grid-template-columns: 84px 1fr; }
  .save { justify-self: stretch; }
}
</style>
