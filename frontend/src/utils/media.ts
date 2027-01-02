import type { PhoneItem, PosterItem, QueueTask, VideoObject, WaterfallItem } from '@/api'
import { cleanHandle } from '@/utils/format'

export type DownloadKind = 'none' | 'pending' | 'running' | 'done' | 'failed'

export interface DownloadState {
  kind: DownloadKind
  /** 0–1；大小未知时为 null */
  progress: number | null
  label: string
}

const proxied = (kind: 'video' | 'image', url: string) =>
  `/api/waterfall/proxy-${kind}?url=${encodeURIComponent(url)}`

/** 去重并保持顺序：播放器和封面依次尝试这些地址 */
function candidates(...urls: (string | null | undefined)[]): string[] {
  return [...new Set(urls.filter((u): u is string => Boolean(u)))]
}

export const nasVideoUrl = (key: string) => `/api/admin/media/file/${encodeURIComponent(key)}`
export const nasCoverUrl = (key: string) => `/api/admin/media/cover/${encodeURIComponent(key)}`

/** NAS 已有就放 NAS 的文件；否则设置了代理优先走 NAS 中转，没设置就直连。失败时换下一条路 */
export function remoteVideoUrls(item: WaterfallItem, viaProxy: boolean, taskUrl?: string | null): string[] {
  const nasUrl = item.media_key ? nasVideoUrl(item.media_key) : taskUrl
  const url = (item.preview_url || item.url || '').trim()
  if (!/^https:\/\//i.test(url)) return candidates(nasUrl, url)
  const relay = proxied('video', url)
  return viaProxy ? candidates(nasUrl, relay, url) : candidates(nasUrl, url, relay)
}

export function remoteCoverUrls(url: string | null | undefined, viaProxy: boolean): string[] {
  const clean = (url || '').trim()
  if (!/^https:\/\//i.test(clean)) return candidates(clean)
  const relay = proxied('image', clean)
  return viaProxy ? candidates(relay, clean) : candidates(clean, relay)
}

export function toVideoObject(item: WaterfallItem, fallbackSource: string): VideoObject {
  const handle = cleanHandle(item.tweet_account)
  return {
    source: item.source || fallbackSource,
    video_id: item.id,
    title: item.title || '',
    url: item.url,
    clip_id: item.source_clip_id ?? null,
    thumbnail: item.thumbnail || '',
    author: handle,
    author_url: item.author_url || '',
    source_url: item.tweet_url || '',
    url_cd: item.url_cd || '',
    duration: item.duration ?? null,
    posted_at: item.posted_at || '',
  }
}

/** 本地文件在点赞、发到手机时使用的标识；旧服务端没有 media_key 时返回 null */
export function posterPhoneRef(item: PosterItem): { id: string; body: PhoneItem } | null {
  if (!item.media_key) return null
  return { id: item.video_id || item.stem, body: { media_key: item.media_key } }
}

export function downloadStateOf(
  item: { downloaded?: boolean; deleted_before?: boolean },
  task: QueueTask | undefined,
  /** 本次打开网页期间刚下载完，列表数据还没更新 */
  completed: boolean,
  submitting: boolean
): DownloadState {
  if (submitting) return { kind: 'pending', progress: null, label: '提交中' }
  if (task?.status === 'pending') return { kind: 'pending', progress: null, label: '排队中' }
  if (task?.status === 'running') {
    const progress = task.progress ?? null
    return { kind: 'running', progress, label: progress === null ? '下载中' : `${Math.floor(progress * 100)}%` }
  }
  if (item.downloaded || completed) {
    return { kind: 'done', progress: 1, label: '已下载' }
  }
  if (task?.status === 'failed') return { kind: 'failed', progress: null, label: '重试' }
  return { kind: 'none', progress: null, label: item.deleted_before ? '重新下载' : '下载' }
}
