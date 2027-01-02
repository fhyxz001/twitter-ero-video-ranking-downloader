import { ref } from 'vue'
import { defineStore } from 'pinia'
import { sessionApi } from '@/api'

export const useSessionStore = defineStore('session', () => {
  const passwordSet = ref(false)
  const authenticated = ref(true)
  const checked = ref(false)
  /** 非空时整页显示这段说明：没设密码又用了服务端不认识的域名 */
  const blocked = ref('')
  let pending: Promise<void> | null = null

  function check(force = false): Promise<void> {
    if (checked.value && !force) return Promise.resolve()
    pending ??= sessionApi
      .get()
      .then((r) => {
        passwordSet.value = Boolean(r.password_set)
        authenticated.value = !r.password_set || Boolean(r.authenticated)
        checked.value = true
      })
      .catch(() => {
        // 服务暂时不可达：先放行，页面自身会显示加载失败并允许重试
      })
      .finally(() => {
        pending = null
      })
    return pending
  }

  async function login(password: string) {
    await sessionApi.login(password)
    passwordSet.value = true
    authenticated.value = true
    checked.value = true
  }

  async function logout() {
    await sessionApi.logout()
    authenticated.value = false
  }

  async function setPassword(current: string, next: string) {
    await sessionApi.setPassword(current, next)
    passwordSet.value = Boolean(next)
    authenticated.value = true
  }

  /** 任意接口返回 401：登录已过期，或别处设置了密码 */
  function expire() {
    passwordSet.value = true
    authenticated.value = false
    checked.value = true
  }

  return { passwordSet, authenticated, checked, blocked, check, login, logout, setPassword, expire }
})
