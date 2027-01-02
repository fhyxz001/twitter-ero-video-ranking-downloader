import { ref } from 'vue'
import { defineStore } from 'pinia'
import { ElMessage } from 'element-plus'
import { phoneApi, type LaterItem, type PhoneItem } from '@/api'

/** 网页与手机共享的两份清单：稍后再看（发到手机）和点赞。 */
export const usePhoneStore = defineStore('phone', () => {
  const later = ref<LaterItem[]>([])
  const laterIds = ref<Set<string>>(new Set())
  const likedIds = ref<Set<string>>(new Set())
  const busy = new Set<string>()
  let loaded = false

  function setLater(items: LaterItem[]) {
    later.value = items
    laterIds.value = new Set(items.map((i) => i.video_id))
  }

  async function loadLater() {
    const r = await phoneApi.later()
    setLater(r.items || [])
  }

  /** 列表页进入时取一次即可；清单只影响按钮状态，失败不打扰用户 */
  async function ensureLoaded() {
    if (loaded) return
    loaded = true
    const results = await Promise.allSettled([
      loadLater(),
      phoneApi.likes().then((r) => {
        likedIds.value = new Set(r.ids || [])
      }),
    ])
    if (results.some((r) => r.status === 'rejected')) loaded = false
  }

  function toggleId(target: typeof likedIds, id: string, on: boolean) {
    const next = new Set(target.value)
    if (on) next.add(id)
    else next.delete(id)
    target.value = next
  }

  /** 先改界面再请求，失败时还原；同一视频的请求不并发 */
  async function setLiked(id: string, body: PhoneItem, liked: boolean) {
    const key = `like:${id}`
    if (busy.has(key) || likedIds.value.has(id) === liked) return
    busy.add(key)
    toggleId(likedIds, id, liked)
    try {
      await (liked ? phoneApi.like(body) : phoneApi.unlike(id))
    } catch {
      toggleId(likedIds, id, !liked)
    } finally {
      busy.delete(key)
    }
  }

  async function sendToPhone(id: string, body: PhoneItem) {
    const key = `later:${id}`
    if (busy.has(key)) return
    busy.add(key)
    try {
      await phoneApi.sendLater(body)
      toggleId(laterIds, id, true)
      ElMessage.success('已加入手机的「稍后再看」')
    } catch {
      // 提示已由拦截器给出
    } finally {
      busy.delete(key)
    }
  }

  async function removeLater(id: string) {
    const key = `later:${id}`
    if (busy.has(key)) return
    busy.add(key)
    try {
      await phoneApi.removeLater(id)
      setLater(later.value.filter((i) => i.video_id !== id))
      toggleId(laterIds, id, false)
    } catch {
      // 提示已由拦截器给出
    } finally {
      busy.delete(key)
    }
  }

  return { later, laterIds, likedIds, loadLater, ensureLoaded, setLiked, sendToPhone, removeLater }
})
