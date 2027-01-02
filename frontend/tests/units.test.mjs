// npm test：借 Vite 加载 TypeScript 和 @ 别名，不需要额外的测试框架
import assert from 'node:assert/strict'
import { after, before, test } from 'node:test'
import { fileURLToPath } from 'node:url'
import { createServer } from 'vite'

let server
const load = (path) => server.ssrLoadModule(path)

before(async () => {
  server = await createServer({
    configFile: false,
    root: fileURLToPath(new URL('..', import.meta.url)),
    resolve: { alias: { '@': fileURLToPath(new URL('../src', import.meta.url)) } },
    server: { middlewareMode: true, hmr: false, ws: false },
    optimizeDeps: { noDiscovery: true },
    appType: 'custom',
    logLevel: 'error',
  })
})
after(() => server.close())

test('二维码地址只接受手机能连到的局域网 IP', async () => {
  const { isLanAddress, pairingUri } = await load('/src/utils/pairing.ts')
  for (const ip of ['192.168.1.10', '10.0.0.8', '172.16.0.1', '172.31.255.1', '169.254.3.4', ' 192.168.1.10 ']) {
    assert.equal(isLanAddress(ip), true, ip)
  }
  for (const host of ['', 'localhost', '127.0.0.1', '8.8.8.8', '172.32.0.1', '192.168.1', '192.168.1.256', '192.168.1.10.evil.com', 'nas.example.com']) {
    assert.equal(isLanAddress(host), false, host)
  }
  assert.equal(pairingUri(' 192.168.1.10 ', 2617, '012345', false), 'xtok://pair?h=192.168.1.10&p=2617&c=012345&tls=0')
})

test('视频地址：NAS 文件优先，代理决定直连和中转的顺序', async () => {
  const { remoteVideoUrls, remoteCoverUrls } = await load('/src/utils/media.ts')
  const url = 'https://video.twimg.com/a.mp4?tag=1'
  const relay = `/api/waterfall/proxy-video?url=${encodeURIComponent(url)}`
  assert.deepEqual(remoteVideoUrls({ url }, true), [relay, url])
  assert.deepEqual(remoteVideoUrls({ url }, false), [url, relay])
  assert.deepEqual(remoteVideoUrls({ url, media_key: 'abc' }, true)[0], '/api/admin/media/file/abc')
  assert.deepEqual(remoteVideoUrls({ url: '' }, true), [])
  assert.deepEqual(remoteCoverUrls(null, false), [])
})

test('下载状态：进行中的任务优先于历史，清除记录后仍算已下载', async () => {
  const { downloadStateOf } = await load('/src/utils/media.ts')
  const kind = (...args) => downloadStateOf(...args).kind
  assert.equal(kind({}, undefined, false, false), 'none')
  assert.equal(kind({}, undefined, false, true), 'pending')
  assert.equal(kind({ downloaded: true }, { status: 'running', progress: 0.5 }, false, false), 'running')
  assert.equal(kind({}, undefined, true, false), 'done')
  assert.equal(kind({}, { status: 'failed' }, false, false), 'failed')
  assert.equal(downloadStateOf({ deleted_before: true }, undefined, false, false).label, '重新下载')
  assert.equal(downloadStateOf({}, { status: 'running', progress: 0.999 }, false, false).label, '99%')
})

test('瀑布流：追加内容时已有卡片不换列，换榜单后重新排', async () => {
  const { ref, nextTick } = await import('vue')
  const { useMasonry } = await load('/src/composables/useMasonry.ts')
  const make = (from, count) => Array.from({ length: count }, (_, i) => ({ id: `v${from + i}` }))
  const items = ref(make(0, 10))
  const { columns, setRatio } = useMasonry(() => items.value, () => 3)
  const columnOf = () => new Map(columns.value.flatMap((col, c) => col.map((i) => [i.id, c])))

  assert.equal(columns.value.flat().length, 10)
  const before = columnOf()
  setRatio('v0', 1.6)
  items.value = [...items.value, ...make(10, 8)]
  await nextTick()
  for (const [id, col] of before) assert.equal(columnOf().get(id), col, id)

  // 忽略一条：其余原地不动
  const kept = columnOf()
  items.value = items.value.filter((i) => i.id !== 'v4')
  await nextTick()
  assert.equal(columnOf().has('v4'), false)
  for (const [id, col] of columnOf()) assert.equal(kept.get(id), col, id)

  items.value = make(100, 6)
  await nextTick()
  assert.deepEqual(columns.value.map((c) => c.length), [2, 2, 2])
})

test('外链只放行 http(s)，播放时间格式正确', async () => {
  const { safeHttpUrl, fmtClock, fmtDuration, cleanHandle } = await load('/src/utils/format.ts')
  assert.equal(safeHttpUrl('javascript:alert(1)'), null)
  assert.equal(safeHttpUrl('data:text/html,x'), null)
  assert.equal(safeHttpUrl('https://x.com/a'), 'https://x.com/a')
  assert.equal(fmtClock(0), '00:00')
  assert.equal(fmtClock(NaN), '00:00')
  assert.equal(fmtClock(3725), '1:02:05')
  assert.equal(fmtDuration(0), '')
  assert.equal(cleanHandle(' @alice '), 'alice')
})
