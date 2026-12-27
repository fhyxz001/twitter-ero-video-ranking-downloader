import { defineStore } from 'pinia'
import { ref } from 'vue'

export const useSearchStore = defineStore('search', () => {
  const keyword = ref('')

  function clear() {
    keyword.value = ''
  }

  return { keyword, clear }
})
