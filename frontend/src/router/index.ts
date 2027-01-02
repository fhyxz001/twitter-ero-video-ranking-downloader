import { createRouter, createWebHistory, type RouteRecordRaw } from 'vue-router'
import { useSessionStore } from '@/stores/session'

declare module 'vue-router' {
  interface RouteMeta {
    title: string
    /** 不带侧栏和顶栏的页面 */
    bare?: boolean
  }
}

const routes: RouteRecordRaw[] = [
  { path: '/', name: 'home', meta: { title: '下载任务' }, component: () => import('@/views/HomeView.vue') },
  { path: '/poster', name: 'poster', meta: { title: '本地视频' }, component: () => import('@/views/PosterView.vue') },
  { path: '/waterfall', name: 'waterfall', meta: { title: '远程视频' }, component: () => import('@/views/WaterfallView.vue') },
  { path: '/phone', name: 'phone', meta: { title: '手机连接' }, component: () => import('@/views/PhoneView.vue') },
  { path: '/login', name: 'login', meta: { title: '登录', bare: true }, component: () => import('@/views/LoginView.vue') },
  { path: '/:rest(.*)*', redirect: '/' },
]

const router = createRouter({
  history: createWebHistory(),
  routes,
  scrollBehavior(to, from, saved) {
    // 同一页面内改参数、关闭弹层时不动滚动位置
    return to.path === from.path ? false : saved || { top: 0 }
  },
})

/** 只接受站内路径，避免登录后被带到别的网站 */
export function safeNext(value: unknown): string {
  return typeof value === 'string' && /^\/(?![/\\])/.test(value) ? value : '/'
}

router.beforeEach(async (to) => {
  const session = useSessionStore()
  await session.check()
  if (to.path === '/login') return session.authenticated ? safeNext(to.query.next) : true
  return session.authenticated || { path: '/login', query: { next: to.fullPath } }
})

router.afterEach((to) => {
  document.title = `${to.meta.title} · 视频下载器`
})

export default router
