import axios, { type AxiosError } from 'axios'
import { ElMessage } from 'element-plus'

declare module 'axios' {
  interface AxiosRequestConfig {
    /** 由调用方自己展示错误（轮询、静默刷新），不弹全局提示 */
    silent?: boolean
  }
}

// 服务端凭这个头确认请求来自本站页面：跨站脚本带不上它
const http = axios.create({ timeout: 30000, headers: { 'X-Requested-With': 'XMLHttpRequest' } })

interface AccessHandlers {
  /** 登录已失效 */
  unauthorized: () => void
  /** 服务端不接受用当前域名打开后台 */
  blocked: (message: string) => void
}

let access: AccessHandlers | null = null

/** 访问受限时的处理由入口注册，避免 api 层反向依赖路由和 store */
export function setAccessHandlers(handlers: AccessHandlers) {
  access = handlers
}

/** 从各种失败里取出能直接给用户看的中文说明 */
export function errorText(error: unknown, fallback = '网络错误，请稍后重试'): string {
  const e = error as AxiosError<{ error?: unknown; detail?: unknown }> | undefined
  const data = e?.response?.data
  for (const text of [data?.error, data?.detail]) {
    if (typeof text === 'string' && text) return text
  }
  if (e?.code === 'ECONNABORTED') return '请求超时，请稍后重试'
  if (e?.response) return `请求失败（${e.response.status}）`
  if (e?.code === 'ERR_NETWORK') return '连不上服务器，请检查网络'
  return fallback
}

http.interceptors.response.use(
  (response) => response,
  (error: AxiosError<{ code?: string }>) => {
    if (axios.isCancel(error)) return Promise.reject(error)
    // 只认 code：登录密码错误也是 401，不能当成登录失效
    const code = error.response?.data?.code
    if (code === 'auth_required' && access) {
      access.unauthorized()
    } else if (code === 'host_not_allowed' && access) {
      access.blocked(errorText(error))
    } else if (!error.config?.silent) {
      ElMessage.error({ message: errorText(error), grouping: true })
    }
    return Promise.reject(error)
  }
)

export default http
