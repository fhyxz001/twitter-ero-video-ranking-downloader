import axios from 'axios'
import { ElMessage } from 'element-plus'

const http = axios.create({
  timeout: 30000,
})

http.interceptors.response.use(
  (response) => response,
  (error) => {
    const msg = error?.response?.data?.error || error?.message || '网络错误'
    ElMessage.error(msg)
    return Promise.reject(error)
  }
)

export default http

// ===== Constants =====

export const ROOT_FOLDER_TOKEN = '__root__'

// ===== Config / Status =====

export type SourceId =
  | 'pektino'
  | 'twiidol'
  | 'twiclip'

export interface SourceInfo {
  id: SourceId
  label: string
  enabled: boolean
  ranges: string[]
  supports_category: boolean
  supports_sort: string[]
  range_labels?: Record<string, string>
  note: string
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
  open_api_key: string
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
  open_api_key: string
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
  getStatus: () => http.get<StatusResponse>('/status').then((r) => r.data),
  runNow: () => http.post<{ ok: boolean; message?: string }>('/run-now').then((r) => r.data),
  saveConfig: (payload: SaveConfigPayload) =>
    http.post<{ ok: boolean; error?: string }>('/save', payload).then((r) => r.data),
  saveQuickConfig: (payload: { download_root: string }) =>
    http.post<{ ok: boolean; config?: AppConfig; error?: string }>('/save-quick', payload).then((r) => r.data),
  checkDir: (path: string) =>
    http.get<{ ok: boolean; error?: string }>('/api/check-dir', { params: { path } }).then((r) => r.data),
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
  delete: (folder: string, stems: string[]) =>
    http.post<{ ok: boolean; deleted: string[] }>('/api/poster/delete', { folder, stems }).then((r) => r.data),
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

export interface CategoryItem {
  slug: string
  label: string
}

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
  categories?: CategoryItem[]
  config: { per_page: number }
  pagination: { page: number; per_page: number; has_next: boolean }
}

export const waterfallApi = {
  sources: () => http.get<SourcesListResponse>('/api/sources').then((r) => r.data),
  list: (params: {
    page?: number
    range?: string
    category?: string
    sort?: string
    source?: string
    seed?: string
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
        },
      })
      .then((r) => r.data),
  getSource: (url_cd: string, source = 'pektino', clip_id = '') =>
    http
      .get<SourceLinksResponse>('/api/waterfall/source', {
        params: { url_cd, source, clip_id },
      })
      .then((r) => r.data),
  download: (items: WaterfallItem[], force = false) =>
    http
      .post<{ ok: boolean; success: number; skipped: number; failed: number; error?: string }>(
        '/api/waterfall/download',
        { items, force }
      )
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

// ===== Xtok Tasks (Read-only) =====

export interface XtokTask {
  id: string
  title: string
  status: 'pending' | 'running' | 'success' | 'failed'
  error: string
  playable: boolean
}

export interface XtokTasksResponse {
  ok: boolean
  enabled: boolean
  running: boolean
  error?: string
  tasks: XtokTask[]
}

export const xtokTasksApi = {
  list: () => http.get<XtokTasksResponse>('/api/xtok-tasks').then((r) => r.data),
}
