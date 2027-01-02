import { onScopeDispose, readonly, ref } from 'vue'

export function useMediaQuery(query: string) {
  const list = window.matchMedia(query)
  const matches = ref(list.matches)
  const update = () => {
    matches.value = list.matches
  }
  list.addEventListener('change', update)
  onScopeDispose(() => list.removeEventListener('change', update))
  return readonly(matches)
}

/** 与样式表中的手机断点一致 */
export const useIsPhone = () => useMediaQuery('(max-width: 640px)')
