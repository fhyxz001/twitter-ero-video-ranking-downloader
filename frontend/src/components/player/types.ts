import type { AuthorRelation, PhoneItem } from '@/api'
import type { DownloadState } from '@/utils/media'

export interface FeedItem {
  id: string
  title: string
  videoUrls: string[]
  posterUrls: string[]
  /** 没有作者时显示的来源，例如本地目录名 */
  origin: string
  pv?: number | null
  favoriteCount?: number | null
  likesEstimated?: boolean
  commentCount?: number | null
  duration?: number | null
  postedAt?: string | null
  tweetUrl?: string | null
  tweetAccount?: string | null
  authorUrl?: string | null
  authorRelation?: AuthorRelation
  /** 原帖链接需要向数据源查询 */
  canResolve?: boolean
  resolving?: boolean
  /** 点赞与「发到手机」使用的标识；为 null 时不显示这两个按钮 */
  phone: { id: string; body: PhoneItem } | null
  /** 只有远程视频才有 */
  download?: DownloadState
}

export type SlideAction = 'like' | 'follow' | 'download' | 'send' | 'resolve' | 'more' | 'next' | 'fullscreen'
