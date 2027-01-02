import { ElMessage } from 'element-plus'

/** 局域网 HTTP 页面没有 navigator.clipboard，需要退回选区复制。 */
export async function copyText(text: string, okMessage = '已复制') {
  if (!text) return false
  let ok = false
  try {
    await navigator.clipboard.writeText(text)
    ok = true
  } catch {
    const ta = document.createElement('textarea')
    ta.value = text
    ta.readOnly = true
    ta.style.cssText = 'position:fixed;top:0;opacity:0'
    // 放进当前弹层，否则弹层的焦点陷阱会把焦点抢走，选区失效
    const host = document.activeElement?.closest('dialog, [role="dialog"]') ?? document.body
    host.appendChild(ta)
    ta.select()
    try {
      ok = document.execCommand('copy')
    } catch {
      ok = false
    }
    ta.remove()
  }
  if (ok) ElMessage.success(okMessage)
  else ElMessage.warning('浏览器不允许复制，请手动选中')
  return ok
}
