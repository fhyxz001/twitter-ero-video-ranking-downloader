/** 与 App 的 isLanHost 一致，但不含 127.x：那是手机自己。HTTPS 才允许域名，由调用方判断 */
export function isLanAddress(host: string): boolean {
  const m = host.trim().match(/^(\d{1,3})\.(\d{1,3})\.(\d{1,3})\.(\d{1,3})$/)
  if (!m) return false
  const [a, b, c, d] = m.slice(1).map(Number)
  if ([a, b, c, d].some((n) => n > 255)) return false
  return (
    a === 10 ||
    (a === 172 && b >= 16 && b <= 31) ||
    (a === 192 && b === 168) ||
    (a === 169 && b === 254)
  )
}

export function pairingUri(host: string, port: number, code: string, tls: boolean): string {
  const query = new URLSearchParams({ h: host.trim(), p: String(port), c: code, tls: tls ? '1' : '0' })
  return `xtok://pair?${query}`
}

export function isPhoneBrowser(): boolean {
  return /Android|HarmonyOS|OpenHarmony/i.test(navigator.userAgent)
}
