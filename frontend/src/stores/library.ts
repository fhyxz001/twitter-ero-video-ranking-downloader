import { ref } from 'vue'
import { defineStore } from 'pinia'

// Shared by the desktop shortcuts, mobile tabs and page-level history buttons.
export const useLibraryStore = defineStore('library', () => {
  const panel = ref<'follows' | 'history' | null>(null)
  const revision = ref(0)
  return { panel, revision }
})
