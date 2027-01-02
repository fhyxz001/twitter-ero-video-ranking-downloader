import { computed, ref, watch } from 'vue'
import { defineStore } from 'pinia'
import { ElMessage } from 'element-plus'
import { errorText, queueApi, type QueueResult, type QueueTask, type TaskStatus, type VideoObject } from '@/api'

const MAX_BATCH = 100
const ACTIVE_DELAY = 1500
const IDLE_DELAY = 12000

export const isActiveStatus = (status: TaskStatus) => status === 'pending' || status === 'running'

/** 手机、网页和定时任务共用的持久下载队列。 */
export const useQueueStore = defineStore('queue', () => {
  const tasks = ref<QueueTask[]>([])
  const ready = ref(false)
  const running = ref(true)
  const error = ref('')
  const panelOpen = ref(false)
  const busyIds = ref<Set<string>>(new Set())
  /** 已提交、服务端尚未确认的视频，用来立即给出反馈 */
  const submitting = ref<Set<string>>(new Set())
  /** 本次打开网页期间完成的视频；清除任务记录后卡片仍要显示已下载 */
  const completed = ref<Set<string>>(new Set())

  const byId = computed(() => new Map(tasks.value.map((t) => [t.id, t])))
  const activeTasks = computed(() => tasks.value.filter((t) => isActiveStatus(t.status)))
  const failedCount = computed(() => tasks.value.filter((t) => t.status === 'failed').length)
  const finishedCount = computed(() => tasks.value.length - activeTasks.value.length)

  /** 队列按钮上的总进度：大小未知的任务按 0 计，宁可保守也不倒退 */
  const overallProgress = computed(() => {
    const active = activeTasks.value
    if (!active.length) return null
    return active.reduce((sum, t) => sum + (t.progress ?? 0), 0) / active.length
  })
  const totalSpeed = computed(() => activeTasks.value.reduce((sum, t) => sum + (t.speed ?? 0), 0))

  let timer: number | null = null
  let polling = false
  let pending: Promise<void> | null = null
  // 本地操作之后，仍在途中的旧响应不能覆盖新状态
  let revision = 0

  function apply(next: QueueTask[]) {
    const before = byId.value
    const finished = next.filter((t) => {
      const old = before.get(t.id)
      return t.status === 'success' && old !== undefined && isActiveStatus(old.status)
    })
    tasks.value = next
    if (finished.length) completed.value = new Set([...completed.value, ...finished.map((t) => t.id)])
  }

  function upsert(task: QueueTask) {
    const exists = byId.value.has(task.id)
    apply(exists ? tasks.value.map((t) => (t.id === task.id ? task : t)) : [task, ...tasks.value])
  }

  async function fetchTasks(): Promise<void> {
    const seq = revision
    try {
      const r = await queueApi.list()
      if (seq !== revision) return fetchTasks()
      running.value = r.running
      error.value = r.error || ''
      apply(r.tasks || [])
      ready.value = true
    } catch (e) {
      error.value = errorText(e, '无法读取下载队列')
    }
  }

  function refresh(): Promise<void> {
    pending ??= fetchTasks().finally(() => {
      pending = null
    })
    return pending
  }

  function schedule() {
    if (timer !== null) window.clearTimeout(timer)
    timer = null
    if (!polling || document.hidden) return
    const delay = activeTasks.value.length > 0 ? ACTIVE_DELAY : panelOpen.value ? ACTIVE_DELAY * 2 : IDLE_DELAY
    timer = window.setTimeout(async () => {
      await refresh()
      schedule()
    }, delay)
  }

  function onVisibility() {
    if (!polling) return
    if (!document.hidden) refresh().then(schedule)
    else schedule()
  }

  function startPolling() {
    if (polling) return
    polling = true
    document.addEventListener('visibilitychange', onVisibility)
    refresh().then(schedule)
  }

  function stopPolling() {
    polling = false
    document.removeEventListener('visibilitychange', onVisibility)
    schedule()
  }

  watch(panelOpen, (open) => {
    if (open && polling) refresh().then(schedule)
  })

  /** 提交一条或多条，返回逐条结果；失败的条目保留给调用方处理 */
  async function submit(items: VideoObject[], force = false): Promise<QueueResult[]> {
    const fresh = items.filter((i) => !submitting.value.has(i.video_id))
    if (!fresh.length) return []
    const ids = fresh.map((i) => i.video_id)
    submitting.value = new Set([...submitting.value, ...ids])
    const results: QueueResult[] = []
    try {
      for (let i = 0; i < fresh.length; i += MAX_BATCH) {
        const r = await queueApi.submit(fresh.slice(i, i + MAX_BATCH), force)
        revision += 1
        results.push(...(r.results || []))
        for (const one of r.results || []) {
          if (!one.ok || !one.task) continue
          upsert(one.task)
          if (one.task.status === 'success') completed.value = new Set(completed.value).add(one.video_id)
        }
      }
    } finally {
      const left = new Set(submitting.value)
      for (const id of ids) left.delete(id)
      submitting.value = left
      schedule()
    }
    return results
  }

  /** 同一任务的操作串行化，避免连点重复提交 */
  async function act(id: string, run: () => Promise<{ task?: QueueTask } | unknown>, done: () => void) {
    if (busyIds.value.has(id)) return
    busyIds.value = new Set(busyIds.value).add(id)
    try {
      const r = (await run()) as { task?: QueueTask }
      revision += 1
      if (r?.task) upsert(r.task)
      else done()
    } catch {
      // 提示已由拦截器给出；状态可能已变化，重新拉取
      revision += 1
      await refresh()
    } finally {
      const left = new Set(busyIds.value)
      left.delete(id)
      busyIds.value = left
      schedule()
    }
  }

  /** 视频文件被删除后，不再显示为已下载 */
  function forget(id: string) {
    const next = new Set(completed.value)
    if (next.delete(id)) completed.value = next
  }

  const patch = (id: string, change: Partial<QueueTask>) => {
    tasks.value = tasks.value.map((t) => (t.id === id ? { ...t, ...change } : t))
  }
  const cancel = (id: string) =>
    act(id, () => queueApi.cancel(id), () => patch(id, { status: 'canceled', speed: null }))
  const retry = (id: string) =>
    act(id, () => queueApi.retry(id), () => patch(id, { status: 'pending', error: '', received: 0, progress: null }))
  const remove = (id: string) =>
    act(id, () => queueApi.remove(id), () => {
      tasks.value = tasks.value.filter((t) => t.id !== id)
    })

  async function clearFinished() {
    try {
      await queueApi.clear()
      revision += 1
      tasks.value = tasks.value.filter((t) => isActiveStatus(t.status))
      ElMessage.success('已清除结束的任务')
    } catch {
      // 提示已由拦截器给出
    }
  }

  return {
    tasks,
    ready,
    running,
    error,
    panelOpen,
    busyIds,
    submitting,
    completed,
    forget,
    byId,
    activeTasks,
    failedCount,
    finishedCount,
    overallProgress,
    totalSpeed,
    refresh,
    startPolling,
    stopPolling,
    submit,
    cancel,
    retry,
    remove,
    clearFinished,
  }
})
