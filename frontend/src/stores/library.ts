import { ref } from 'vue'
import { defineStore } from 'pinia'
import type { AuthorRelation } from '@/api'

export type LibraryChange =
  | { type: 'author'; handle: string; relation: AuthorRelation }
  | { type: 'history'; id: string }
  | { type: 'deleted'; id: string }

// Shared by the desktop shortcuts, mobile tabs and page-level history buttons.
export const useLibraryStore = defineStore('library', () => {
  const panel = ref<'follows' | 'history' | null>(null)
  const change = ref<LibraryChange | null>(null)

  /** 通知页面就地更新，不必整页重载、丢掉滚动位置 */
  function notify(next: LibraryChange) {
    change.value = next
  }

  return { panel, change, notify }
})
