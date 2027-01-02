// 隐私模式或禁用站点数据时 localStorage 会直接抛错，偏好读写不应影响页面使用。
export function readPref(key: string, fallback = ''): string {
  try {
    return localStorage.getItem(key) ?? fallback
  } catch {
    return fallback
  }
}

export function writePref(key: string, value: string) {
  try {
    localStorage.setItem(key, value)
  } catch {
    // 无法持久化时仅本次生效
  }
}
