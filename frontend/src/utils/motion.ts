/** 与 App 端 AppEaseOut 相同的缓动 */
export const EASE_OUT = 'cubic-bezier(0.22, 1, 0.36, 1)'

export function prefersReducedMotion(): boolean {
  return window.matchMedia('(prefers-reduced-motion: reduce)').matches
}

export interface Box {
  left: number
  top: number
  width: number
  height: number
}

/** 等比放进容器并居中（object-fit: contain 的结果） */
export function containBox(ratio: number, frame: Box): Box {
  const width = Math.min(frame.width, frame.height * ratio)
  const height = width / ratio
  return {
    left: frame.left + (frame.width - width) / 2,
    top: frame.top + (frame.height - height) / 2,
    width,
    height,
  }
}

function boxStyle(box: Box): Keyframe {
  return {
    left: `${box.left}px`,
    top: `${box.top}px`,
    width: `${box.width}px`,
    height: `${box.height}px`,
  }
}

/**
 * 卡片封面与播放器之间的共享元素过渡：一张临时图片从 from 变形到 to。
 * 尺寸用 left/top/width/height 而不是 scale，这样裁切比例不同也不会拉伸画面。
 */
export async function morphImage(
  src: string,
  from: Box & { radius: number },
  to: Box & { radius: number },
  options: { duration?: number; zIndex?: number } = {}
) {
  const ghost = document.createElement('img')
  ghost.src = src
  ghost.alt = ''
  ghost.referrerPolicy = 'no-referrer'
  ghost.setAttribute('aria-hidden', 'true')
  ghost.style.cssText = `position:fixed;object-fit:cover;pointer-events:none;will-change:left,top,width,height;z-index:${options.zIndex ?? 2600}`
  document.body.appendChild(ghost)
  try {
    await ghost.animate(
      [
        { ...boxStyle(from), borderRadius: `${from.radius}px` },
        { ...boxStyle(to), borderRadius: `${to.radius}px` },
      ],
      { duration: options.duration ?? 320, easing: EASE_OUT, fill: 'both' }
    ).finished
  } catch {
    // 动画被取消时直接收尾
  } finally {
    ghost.remove()
  }
}

/** 提交下载后封面飞向队列按钮，告诉用户任务去了哪里 */
export function flyToQueue(source: Element | null | undefined) {
  if (!source || prefersReducedMotion()) return
  const target = Array.from(document.querySelectorAll('[data-queue-target]')).find(
    (el) => el.getBoundingClientRect().width > 0
  )
  const img = source.querySelector('img')
  if (!target || !img?.currentSrc) return
  const a = img.getBoundingClientRect()
  const b = target.getBoundingClientRect()
  if (!a.width || !a.height) return

  const ghost = img.cloneNode() as HTMLImageElement
  ghost.removeAttribute('class')
  ghost.style.cssText = `position:fixed;left:${a.left}px;top:${a.top}px;width:${a.width}px;height:${a.height}px;object-fit:cover;border-radius:10px;pointer-events:none;z-index:2700;will-change:transform,opacity`
  document.body.appendChild(ghost)
  const dx = b.left + b.width / 2 - (a.left + a.width / 2)
  const dy = b.top + b.height / 2 - (a.top + a.height / 2)
  const end = Math.max(0.06, 22 / a.width)
  ghost
    .animate(
      [
        { transform: 'translate(0, 0) scale(1)', opacity: 0.95 },
        { transform: `translate(${dx * 0.3}px, ${dy * 0.55 - 30}px) scale(${(1 + end) / 2.4})`, opacity: 0.9, offset: 0.5 },
        { transform: `translate(${dx}px, ${dy}px) scale(${end})`, opacity: 0.2 },
      ],
      { duration: 560, easing: 'cubic-bezier(0.4, 0, 0.3, 1)' }
    )
    .finished.catch(() => {})
    .finally(() => {
      ghost.remove()
      target.animate([{ transform: 'scale(1)' }, { transform: 'scale(1.18)' }, { transform: 'scale(1)' }], {
        duration: 260,
        easing: EASE_OUT,
      })
    })
}
