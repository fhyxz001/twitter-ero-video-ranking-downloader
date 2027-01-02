import { createApp } from 'vue'
import { createPinia } from 'pinia'
import { ElLoading } from 'element-plus'
import 'element-plus/theme-chalk/base.css'
import 'element-plus/theme-chalk/dark/css-vars.css'
import 'element-plus/es/components/loading/style/css'
import 'element-plus/es/components/message/style/css'
import 'element-plus/es/components/message-box/style/css'
import { setAccessHandlers } from '@/api'
import { useSessionStore } from '@/stores/session'
import App from './App.vue'
import router from './router'
import './styles/index.css'

// 服务端升级后旧页面会请求已经不存在的分包；刷新一次拿新版本，仍失败则不再循环
window.addEventListener('vite:preloadError', (event) => {
  const key = 'dy_reloaded_at'
  if (Date.now() - Number(sessionStorage.getItem(key) || 0) < 30000) return
  event.preventDefault()
  sessionStorage.setItem(key, String(Date.now()))
  location.reload()
})

const app = createApp(App)
app.use(createPinia())

setAccessHandlers({
  unauthorized() {
    useSessionStore().expire()
    const { path, fullPath } = router.currentRoute.value
    if (path !== '/login') router.replace({ path: '/login', query: { next: fullPath } })
  },
  blocked(message) {
    useSessionStore().blocked = message
  },
})

app.use(router)
// 组件样式由 unplugin-vue-components 按需引入；这里只注册指令
app.use(ElLoading)
// 等登录状态确认后再挂载，避免先闪一下后台再跳到登录页
router.isReady().finally(() => app.mount('#app'))
