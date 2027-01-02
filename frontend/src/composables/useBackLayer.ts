import { onBeforeUnmount, watch, type Ref } from 'vue'

/**
 * 弹层打开时压入一条同地址的历史记录，手机返回键就会关闭弹层而不是离开页面。
 * 用界面关闭时再把这条记录退掉；history.back() 是异步的，期间的操作排队执行。
 */
interface Layer {
  close: () => void
}

const layers: Layer[] = []
const queued: (() => void)[] = []
let retracting = 0

window.addEventListener('popstate', () => {
  if (retracting > 0) {
    retracting -= 1
    if (retracting === 0) queued.splice(0).forEach((run) => run())
    return
  }
  layers.pop()?.close()
})

/** 等弹层的历史记录退干净之后再执行，例如关闭弹层后跳转页面 */
export function afterLayersSettled(run: () => void) {
  if (retracting > 0) queued.push(run)
  else run()
}

export function useBackLayer(open: Ref<boolean> | (() => boolean), close: () => void) {
  let layer: Layer | null = null

  watch(
    open,
    (isOpen) => {
      if (isOpen && !layer) {
        const own: Layer = {
          close: () => {
            layer = null
            close()
          },
        }
        layer = own
        layers.push(own)
        afterLayersSettled(() => {
          if (layers.includes(own)) history.pushState({ ...history.state }, '')
        })
      } else if (!isOpen && layer) {
        drop()
        retracting += 1
        history.back()
      }
    },
    { flush: 'sync' }
  )

  function drop() {
    const index = layer ? layers.indexOf(layer) : -1
    if (index >= 0) layers.splice(index, 1)
    layer = null
  }

  // 页面已经跳走时不能再后退，只清掉登记
  onBeforeUnmount(drop)
}
