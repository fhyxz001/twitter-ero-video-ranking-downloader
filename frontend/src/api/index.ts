import http from './http'

export { errorText, setAccessHandlers } from './http'

// ===== Constants =====

export const ROOT_FOLDER_TOKEN = '__root__'

// ===== Config / Status =====

export interface SourceOption {
  id: string
  label: string
}

export interface SourceRange extends SourceOption {
  group: 'rank' | 'discover'
  sortable: boolean
  /** 能否用于定时任务；随机榜为 false */
  schedulable: boolean
}

/** 数据源能力。榜单、排序、分类都由服务端给出，界面不写死 */
export interface SourceInfo extends SourceOption {
  enabled: boolean
  note: string
  ranges: SourceRange[]
  sorts: SourceOption[]
  categories: SourceOption[]
}
export interface ExtraRule {
  source?: string
  range: string
  max_downloads: number
  enabled: boolean
}

export type ArchiveMode = 'flat' | 'date' | 'author'

export interface AppConfig {
  download_root: string
  poster_root: string
  proxy: string
  auto_download_enabled: boolean
  schedule_cron: string
  max_daily_downloads: number
  ranking_range: string
  waterfall_per_page: number
  archive_mode: ArchiveMode
  min_duration_seconds: number
  default_source: string
  enabled_sources: string[]
  extra_rules: ExtraRule[]
  /** 服务端只告知是否已设置，不返回明文 */
  open_api_key_set?: boolean
  /** 正在用少于 16 位的旧密钥 */
  open_api_key_weak?: boolean
  /** 开放下载接口额外允许写入的目录 */
  open_download_dirs?: string[]
  /** 是否允许开放下载接口下载内网地址 */
  open_download_allow_lan?: boolean
}

export interface SaveConfigPayload {
  download_root: string
  poster_root: string
  proxy: string
  auto_download_enabled: boolean
  schedule_cron: string
  max_daily_downloads: number
  ranking_range: string
  archive_mode: ArchiveMode
  min_duration_seconds: number
  default_source?: string
  enabled_sources?: string[]
  extra_rules: ExtraRule[]
  /** 缺省表示不修改，空字符串表示关闭开放接口 */
  open_api_key?: string
  open_download_dirs?: string[]
  open_download_allow_lan?: boolean
}

export interface DownloadProgress {
  total: number
  done: number
  success: number
  skipped: number
  failed: number
  current: string
}

export interface RuntimeState {
  is_running: boolean
  last_run_time: string | null
  last_result: string
  progress?: DownloadProgress
}

export interface StatusResponse {
  ok: boolean
  state: RuntimeState
  next_run_time?: string | null
  logs: string[]
  config: AppConfig
  /** 配置文件损坏或有无效项时的说明 */
  config_error?: string | null
}

export interface ProbeResult {
  ok: boolean
  status: number | null
  elapsed_ms: number | null
  items: number | null
  error: string | null
}

export interface CheckProxyResponse {
  ok: boolean
  mode?: 'proxy' | 'direct'
  source?: string
  proxy: ProbeResult
}

export const api = {
  getStatus: (silent = false) => http.get<StatusResponse>('/status', { silent }).then((r) => r.data),
  runNow: () => http.post<{ ok: boolean; started?: boolean; message?: string }>('/run-now').then((r) => r.data),
  saveConfig: (payload: SaveConfigPayload) =>
    http.post<{ ok: boolean; error?: string }>('/save', payload).then((r) => r.data),
  checkDir: (path: string) =>
    http
      .get<{ ok: boolean; error?: string }>('/api/check-dir', { params: { path }, silent: true })
      .then((r) => r.data),
  checkProxy: (proxy: string, source?: string) =>
    http.post<CheckProxyResponse>('/api/check-proxy', { proxy, source: source || '' }).then((r) => r.data),
  saveWaterfallSettings: (per_page: number) =>
    http
      .post<{ ok: boolean; config?: { per_page: number }; error?: string }>('/api/waterfall/settings', {
        per_page,
      })
      .then((r) => r.data),
}

// ===== Poster =====

export interface PosterFolder {
  folder: string
  count: number
}

export interface PosterItem {
  stem: string
  video: string
  thumb: string | null
  size: number
  mtime?: number
  folder: string
  thumbnail_url: string | null
  video_url: string
  tweet_url?: string | null
  tweet_account?: string | null
  author_url?: string | null
  url_cd?: string | null
  meta_title?: string | null
  duration?: number | null
  posted_at?: string | null
  comment_count?: number | null
  media_key?: string | null
  video_id?: string | null
  source?: string | null
}

export type PosterSort =
  | 'time_desc'
  | 'time_asc'
  | 'name_desc'
  | 'name_asc'
  | 'size_desc'
  | 'size_asc'

export interface PosterPagination {
  page: number
  page_size: number
  total: number
  has_next: boolean
}

export interface PosterResponse {
  ok: boolean
  folder: string | null
  folders: PosterFolder[]
  items: PosterItem[]
  pagination: PosterPagination
}

export const posterApi = {
  list: (
    params: { folder?: string; q?: string; page?: number; page_size?: number; sort?: PosterSort } = {}
  ) =>
    http
      .get<PosterResponse>('/api/poster', {
        params: {
          folder: params.folder || undefined,
          q: params.q?.trim() || undefined,
          page: params.page ?? 1,
          page_size: params.page_size ?? 20,
          sort: params.sort ?? 'time_desc',
        },
      })
      .then((r) => r.data),
  /** videos 是带扩展名的文件名；同目录可能有同名不同格式的视频 */
  delete: (folder: string, videos: string[]) =>
    http.post<{ ok: boolean; deleted: string[]; kept?: string[] }>('/api/poster/delete', { folder, videos }).then((r) => r.data),
  replaceCover: (folder: string, stem: string, file: File) => {
    const fd = new FormData()
    fd.append('folder', folder)
    fd.append('stem', stem)
    fd.append('file', file)
    return http
      .post<{ ok: boolean; thumb?: string; error?: string }>('/api/poster/replace-cover', fd)
      .then((r) => r.data)
  },
}

// ===== Waterfall =====

export type AuthorRelation = 'follow' | 'block' | null

export interface WaterfallItem {
  id: string
  url: string
  preview_url: string
  thumbnail: string
  title: string
  pv: number | null
  favorite_count: number | null
  duration?: number | null
  posted_at?: string | null
  comment_count?: number | null
  tweet_url: string | null
  tweet_account?: string | null
  author_url?: string | null
  url_cd?: string | null
  source?: string
  source_clip_id?: string | null
  likes_estimated?: boolean
  downloaded?: boolean
  deleted_before?: boolean
  ignored?: boolean
  author_relation?: AuthorRelation
  /** NAS 已有这个视频时非空 */
  media_key?: string | null
}

export interface SourceLinksResponse {
  ok: boolean
  tweet_url: string
  tweet_account: string
  author_url: string
  error?: string
}

export interface SourcesListResponse {
  ok: boolean
  default_source: string
  sources: SourceInfo[]
}

export interface WaterfallResponse {
  ok: boolean
  source?: string
  sources?: SourceInfo[]
  items: WaterfallItem[]
  config: { per_page: number }
  pagination: { page: number; per_page: number; has_next: boolean }
}

export const waterfallApi = {
  sources: () => http.get<SourcesListResponse>('/api/sources', { silent: true }).then((r) => r.data),
  list: (params: {
    page?: number
    range?: string
    category?: string
    sort?: string
    source?: string
    seed?: string
    /** 跳过服务端 15 分钟的列表缓存 */
    refresh?: boolean
  }) =>
    http
      .get<WaterfallResponse>('/api/waterfall', {
        params: {
          page: params.page ?? 1,
          range: params.range || undefined,
          category: params.category || undefined,
          sort: params.sort || undefined,
          source: params.source || undefined,
          seed: params.seed || undefined,
          refresh: params.refresh || undefined,
        },
        // 列表自己显示错误和重试
        silent: true,
      })
      .then((r) => r.data),
  getSource: (url_cd: string, source = 'pektino', clip_id = '') =>
    http
      .get<SourceLinksResponse>('/api/waterfall/source', {
        params: { url_cd, source, clip_id },
      })
      .then((r) => r.data),
}

// ===== History & Authors =====

export interface AuthorRecord {
  handle: string
  display_handle: string
  relation: 'follow' | 'block'
  note: string
  created_at: string
}

export interface HistoryItem {
  id: string
  status: 'downloaded' | 'deleted' | 'ignored'
  title: string
  tweet_url: string
  tweet_account: string
  author_url: string
  url_cd: string
  file_path: string
  duration: number | null
  pv: number | null
  favorite: number | null
  posted_at: string
  created_at: string
  updated_at: string
}

export interface HistoryStats {
  downloaded: number
  deleted: number
  ignored: number
  followed_authors: number
  blocked_authors: number
}

export const historyApi = {
  stats: () => http.get<{ ok: boolean; stats: HistoryStats }>('/api/history/stats').then((r) => r.data),
  list: (params: { status?: string; page?: number; page_size?: number } = {}) =>
    http
      .get<{ ok: boolean; items: HistoryItem[]; pagination: { page: number; page_size: number; total: number } }>(
        '/api/history',
        { params }
      )
      .then((r) => r.data),
  remove: (video_id: string) =>
    http.delete<{ ok: boolean; removed: boolean }>(`/api/history/${encodeURIComponent(video_id)}`).then((r) => r.data),
  setIgnored: (payload: {
    id: string
    ignored: boolean
    title?: string
    tweet_url?: string | null
    tweet_account?: string | null
    author_url?: string | null
    url_cd?: string | null
    duration?: number | null
    pv?: number | null
    favorite?: number | null
    posted_at?: string | null
  }) => http.post<{ ok: boolean; ignored: boolean }>('/api/history/ignore', payload).then((r) => r.data),
}

export const authorsApi = {
  list: () =>
    http.get<{ ok: boolean; follows: AuthorRecord[]; blocks: AuthorRecord[] }>('/api/authors').then((r) => r.data),
  set: (handle: string, relation: 'follow' | 'block' | 'none', note = '') =>
    http
      .post<{ ok: boolean; author: AuthorRecord | null; follows: AuthorRecord[]; blocks: AuthorRecord[] }>(
        '/api/authors',
        { handle, relation, note }
      )
      .then((r) => r.data),
}

// ===== 下载队列 =====

/** XTOK_API.md 第 3 节的视频对象；request_id 由服务端生成 */
export interface VideoObject {
  source: string
  video_id: string
  title: string
  url: string
  clip_id?: string | null
  thumbnail?: string
  author?: string
  author_url?: string
  source_url?: string
  url_cd?: string
  duration?: number | null
  posted_at?: string
}

export type TaskStatus = 'pending' | 'running' | 'success' | 'failed' | 'canceled'

export interface QueueTask {
  id: string
  title: string
  source: string
  author: string
  status: TaskStatus
  error: string
  playable: boolean
  received: number
  total: number | null
  progress: number | null
  speed: number | null
  size: number | null
  created_at: number
  updated_at: number
  media_key: string | null
  cover_url: string | null
  stream_url: string | null
  /** 任务来自手机、网页还是定时任务 */
  origin?: 'app' | 'web' | 'schedule'
}

export interface QueueResponse {
  ok: boolean
  enabled?: boolean
  running: boolean
  error?: string
  tasks: QueueTask[]
  counts?: Partial<Record<TaskStatus, number>>
}

export interface QueueResult {
  video_id: string
  ok: boolean
  task?: QueueTask | null
  error?: string | null
  /** downloaded / deleted / ignored / blocked 可以带 force 再提交一次 */
  code?: string | null
}

const taskPath = (id: string) => `/api/admin/xtok/tasks/${encodeURIComponent(id)}`

export const queueApi = {
  list: () => http.get<QueueResponse>('/api/xtok-tasks', { silent: true }).then((r) => r.data),
  submit: (items: VideoObject[], force = false) =>
    http
      .post<{ ok: boolean; results: QueueResult[]; error?: string }>('/api/admin/queue', { items, force })
      .then((r) => r.data),
  cancel: (id: string) => http.post<{ ok: boolean; task?: QueueTask }>(`${taskPath(id)}/cancel`).then((r) => r.data),
  retry: (id: string) => http.post<{ ok: boolean; task?: QueueTask }>(`${taskPath(id)}/retry`).then((r) => r.data),
  remove: (id: string) => http.delete<{ ok: boolean }>(taskPath(id)).then((r) => r.data),
  clear: () => http.post<{ ok: boolean; removed?: number }>('/api/admin/xtok/tasks/clear').then((r) => r.data),
}

// ===== 手机连接 =====

export interface ServicePort {
  port: number
  tls: boolean
  base_path: string
}

export interface SmbService {
  port: number
  share: string
  base_path: string
}

export interface NasServices {
  webdav: ServicePort | null
  smb: SmbService | null
  openlist: ServicePort | null
}

export interface Pairing {
  code: string
  expires_at: number
  /** 服务端判断不出手机能连的地址时为 null */
  uri: string | null
}

export interface PairedDevice {
  id: string
  name: string
  platform: string
  created_at: number
  last_seen: number | null
}

export interface XtokSettings {
  name: string
  env_token: boolean
  services: NasServices
  concurrency: number
  pairing: Pairing | null
  devices: PairedDevice[]
}

/** 收藏到手机的条目：远程视频给完整对象，NAS 上的文件只给 media_key */
export type PhoneItem = { item: VideoObject } | { media_key: string }

export type LaterItem = VideoObject & { updated_at: number; media_key?: string | null }

export const phoneApi = {
  get: (silent = false) =>
    http.get<{ ok: boolean } & XtokSettings>('/api/admin/xtok', { silent }).then((r) => r.data),
  save: (payload: Pick<XtokSettings, 'name' | 'services' | 'concurrency'>) =>
    http.post<{ ok: boolean } & XtokSettings>('/api/admin/xtok', payload).then((r) => r.data),
  startPairing: () =>
    http.post<{ ok: boolean; pairing: Pairing }>('/api/admin/xtok/pairing').then((r) => r.data.pairing),
  stopPairing: () => http.delete<{ ok: boolean }>('/api/admin/xtok/pairing').then((r) => r.data),
  revoke: (id: string) =>
    http.delete<{ ok: boolean }>(`/api/admin/xtok/devices/${encodeURIComponent(id)}`).then((r) => r.data),

  later: () => http.get<{ ok: boolean; items: LaterItem[] }>('/api/admin/later', { silent: true }).then((r) => r.data),
  sendLater: (body: PhoneItem) => http.post<{ ok: boolean }>('/api/admin/later', body).then((r) => r.data),
  removeLater: (id: string) =>
    http.delete<{ ok: boolean }>(`/api/admin/later/${encodeURIComponent(id)}`).then((r) => r.data),

  likes: () => http.get<{ ok: boolean; ids: string[] }>('/api/admin/likes', { silent: true }).then((r) => r.data),
  like: (body: PhoneItem) => http.post<{ ok: boolean }>('/api/admin/likes', body).then((r) => r.data),
  unlike: (id: string) =>
    http.delete<{ ok: boolean }>(`/api/admin/likes/${encodeURIComponent(id)}`).then((r) => r.data),
}

// ===== 后台密码 =====

export const sessionApi = {
  get: () =>
    http
      .get<{ ok: boolean; password_set: boolean; authenticated: boolean }>('/api/admin/session', { silent: true })
      .then((r) => r.data),
  login: (password: string) => http.post<{ ok: boolean }>('/api/admin/login', { password }, { silent: true }).then((r) => r.data),
  logout: () => http.post<{ ok: boolean }>('/api/admin/logout').then((r) => r.data),
  setPassword: (current: string, next: string) =>
    http.post<{ ok: boolean }>('/api/admin/password', { current, new: next }, { silent: true }).then((r) => r.data),
}
