<script setup lang="ts">
export type IconName =
  | 'tasks'
  | 'library'
  | 'discover'
  | 'following'
  | 'share'
  | 'more'
  | 'sliders'
  | 'folder'
  | 'flame'
  | 'play'
  | 'play-fill'
  | 'refresh'
  | 'save'
  | 'trash'
  | 'image'
  | 'check'
  | 'chevron-up'
  | 'chevron-down'
  | 'chevron-left'
  | 'chevron-right'
  | 'copy'
  | 'settings'
  | 'download'
  | 'eye'
  | 'eye-off'
  | 'heart'
  | 'heart-outline'
  | 'search'
  | 'wifi'
  | 'code'
  | 'camera'
  | 'ban'
  | 'message'
  | 'history'
  | 'maximize'
  | 'repeat'
  | 'volume'
  | 'volume-mute'
  | 'plus'
  | 'external'
  | 'globe'
  | 'key'
  | 'clock'
  | 'drive'
  | 'bolt'
  | 'crown'
  | 'trophy'
  | 'film'
  | 'terminal'
  | 'upload'
  | 'x'
  | 'check-circle'
  | 'alert-circle'
  | 'loader'
  | 'layers'
  | 'hash'
  | 'calendar'
  | 'sparkle'
  | 'phone'
  | 'send-phone'
  | 'pause'
  | 'lock'
  | 'pip'
  | 'minimize'
  | 'qr'
  | 'logout'
  | 'skip-next'

withDefaults(
  defineProps<{
    name: IconName
    size?: number | string
    strokeWidth?: number
    filled?: boolean
  }>(),
  {
    size: 18,
    strokeWidth: 1.9,
  }
)
</script>

<template>
  <svg
    class="app-icon"
    :width="size"
    :height="size"
    viewBox="0 0 24 24"
    fill="none"
    stroke="currentColor"
    :stroke-width="strokeWidth"
    stroke-linecap="round"
    stroke-linejoin="round"
    aria-hidden="true"
  >
    <template v-if="name === 'tasks'">
      <rect x="3" y="3" width="18" height="18" rx="5" :fill="filled ? 'currentColor' : 'none'" />
      <path d="M12 6.8v7.1m-3-2.8 3 3 3-3M8.5 17.2h7" :stroke="filled ? 'var(--dy-bg)' : 'currentColor'" />
    </template>

    <template v-else-if="name === 'library'">
      <path d="M7 3h10" />
      <rect x="2.5" y="6.5" width="19" height="14.5" rx="4" :fill="filled ? 'currentColor' : 'none'" />
      <path d="M10 11.2q0-1 1-.5l4 2.5q.85.55 0 1.1l-4 2.5q-1 .5-1-.5Z" stroke="none" :fill="filled ? 'var(--dy-bg)' : 'currentColor'" />
    </template>

    <template v-else-if="name === 'discover'">
      <circle cx="12" cy="12" r="9.5" :fill="filled ? 'currentColor' : 'none'" />
      <path d="m7.1 16.9 2.5-7.3 7.3-2.5-2.5 7.3Z" :fill="filled ? 'var(--dy-bg)' : 'currentColor'" stroke="none" />
      <circle cx="12" cy="12" r="1.3" :fill="filled ? 'currentColor' : 'var(--dy-bg)'" stroke="none" />
    </template>

    <template v-else-if="name === 'following'">
      <circle cx="9" cy="7.5" r="4" />
      <path d="M2 19.5c0-3.5 3.1-5.5 7-5.5s7 2 7 5.5q0 1-1 1H3q-1 0-1-1ZM16 4a3.7 3.7 0 0 1 0 7.2m2 3c2.6.8 4 2.6 4 5.3" />
    </template>

    <template v-else-if="name === 'more'">
      <g stroke="none" fill="currentColor">
        <circle cx="5" cy="12" r="2" />
        <circle cx="12" cy="12" r="2" />
        <circle cx="19" cy="12" r="2" />
      </g>
    </template>

    <template v-else-if="name === 'share'">
      <path d="M13.4 4.2c0-1.1 1.1-1.5 1.9-.8l7.1 6.9c.7.7.6 1.4-.1 2.1l-7 6.3c-.8.7-1.9.3-1.9-.8v-3.4c-5.3 0-8.4 1.5-11.2 5.7-.4.6-1.1.4-1.1-.3C1.4 11.7 6 7.3 13.4 7Z" fill="currentColor" stroke="none" />
    </template>

    <template v-else-if="name === 'sliders'">
      <path d="M3 7h4m5 0h9M3 17h10m5 0h3" />
      <circle cx="9.5" cy="7" r="2.5" />
      <circle cx="15.5" cy="17" r="2.5" />
    </template>

    <template v-else-if="name === 'folder'">
      <path d="M3 7a2 2 0 0 1 2-2h4l2 2h8a2 2 0 0 1 2 2v8a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2z" />
    </template>

    <template v-else-if="name === 'flame'">
      <path d="M8.5 14.5A2.5 2.5 0 0 0 11 12c0-1.38-.5-2-1-3-1.072-2.143-.224-4.054 2-6 .5 2.5 2 4.9 4 6.5 2 1.6 3 3.5 3 5.5a7 7 0 1 1-14 0c0-1.153.433-2.294 1-3a2.5 2.5 0 0 0 2.5 2.5z" />
    </template>

    <template v-else-if="name === 'play'">
      <path d="M5.5 5.2q0-2.4 2.1-1.2l12 6.8q2 1.2 0 2.4L7.6 20q-2.1 1.2-2.1-1.2Z" />
    </template>

    <template v-else-if="name === 'play-fill'">
      <path d="M4.5 5.2c0-2 1.6-2.9 3.3-1.9l12.1 6.8c1.7.9 1.7 2.9 0 3.8L7.8 20.7c-1.7 1-3.3.1-3.3-1.9Z" fill="currentColor" stroke="none" />
    </template>

    <template v-else-if="name === 'refresh'">
      <path d="M20 9a8.5 8.5 0 1 0 .1 5.9M20.5 4v5.5H15" />
    </template>

    <template v-else-if="name === 'save'">
      <path d="M19 21H5a2 2 0 0 1-2-2V5a2 2 0 0 1 2-2h11l5 5v11a2 2 0 0 1-2 2z" />
      <polyline points="17 21 17 13 7 13 7 21" />
      <polyline points="7 3 7 8 15 8" />
    </template>

    <template v-else-if="name === 'trash'">
      <polyline points="3 6 5 6 21 6" />
      <path d="M19 6l-1 14a2 2 0 0 1-2 2H8a2 2 0 0 1-2-2L5 6" />
      <path d="M10 11v6" />
      <path d="M14 11v6" />
      <path d="M9 6V4a1 1 0 0 1 1-1h4a1 1 0 0 1 1 1v2" />
    </template>

    <template v-else-if="name === 'image'">
      <rect x="3" y="3" width="18" height="18" rx="3" />
      <circle cx="8.5" cy="8.5" r="1.5" />
      <polyline points="21 15 16 10 5 21" />
    </template>

    <template v-else-if="name === 'check'">
      <polyline points="20 6 9 17 4 12" />
    </template>

    <template v-else-if="name === 'chevron-up'">
      <polyline points="18 15 12 9 6 15" />
    </template>

    <template v-else-if="name === 'chevron-down'">
      <polyline points="6 9 12 15 18 9" />
    </template>

    <template v-else-if="name === 'chevron-left'">
      <polyline points="15 18 9 12 15 6" />
    </template>

    <template v-else-if="name === 'chevron-right'">
      <polyline points="9 18 15 12 9 6" />
    </template>

    <template v-else-if="name === 'copy'">
      <rect x="9" y="9" width="13" height="13" rx="2" />
      <path d="M5 15H4a2 2 0 0 1-2-2V4a2 2 0 0 1 2-2h9a2 2 0 0 1 2 2v1" />
    </template>

    <template v-else-if="name === 'settings'">
      <circle cx="12" cy="12" r="3" />
      <path d="M19.4 15a1.65 1.65 0 0 0 .33 1.82l.06.06a2 2 0 1 1-2.83 2.83l-.06-.06a1.65 1.65 0 0 0-1.82-.33 1.65 1.65 0 0 0-1 1.51V21a2 2 0 1 1-4 0v-.09A1.65 1.65 0 0 0 9 19.4a1.65 1.65 0 0 0-1.82.33l-.06.06a2 2 0 1 1-2.83-2.83l.06-.06A1.65 1.65 0 0 0 4.68 15a1.65 1.65 0 0 0-1.51-1H3a2 2 0 1 1 0-4h.09A1.65 1.65 0 0 0 4.6 9a1.65 1.65 0 0 0-.33-1.82l-.06-.06a2 2 0 1 1 2.83-2.83l.06.06A1.65 1.65 0 0 0 9 4.68a1.65 1.65 0 0 0 1-1.51V3a2 2 0 1 1 4 0v.09a1.65 1.65 0 0 0 1 1.51 1.65 1.65 0 0 0 1.82-.33l.06-.06a2 2 0 1 1 2.83 2.83l-.06.06A1.65 1.65 0 0 0 19.4 9a1.65 1.65 0 0 0 1.51 1H21a2 2 0 1 1 0 4h-.09a1.65 1.65 0 0 0-1.51 1z" />
    </template>

    <template v-else-if="name === 'download'">
      <path d="M12 2.8v11.7M7.5 10.4l4.5 4.5 4.5-4.5M3 14.5v2.7q0 3.3 3.3 3.3h11.4q3.3 0 3.3-3.3v-2.7" :stroke-width="filled ? 2.7 : strokeWidth" />
    </template>

    <template v-else-if="name === 'eye-off'">
      <path d="M9.9 5.2A9.6 9.6 0 0 1 12 5c6.5 0 10 7 10 7a17 17 0 0 1-3 3.8M6.3 6.6A16.6 16.6 0 0 0 2 12s3.5 7 10 7a9.7 9.7 0 0 0 5-1.4M10 10a3 3 0 0 0 4.1 4.2M3 3l18 18" />
    </template>

    <template v-else-if="name === 'eye'">
      <path d="M2 12s3.5-7 10-7 10 7 10 7-3.5 7-10 7-10-7-10-7z" />
      <circle cx="12" cy="12" r="3" />
    </template>

    <template v-else-if="name === 'heart'">
      <path d="M12 5.3C8.6.8 1.4 2.7 1.4 8.9c0 4.7 5 9.1 9.4 12a2.1 2.1 0 0 0 2.4 0c4.4-2.9 9.4-7.3 9.4-12C22.6 2.7 15.4.8 12 5.3Z" fill="currentColor" stroke="none" />
    </template>

    <template v-else-if="name === 'heart-outline'">
      <path d="M12 6C8.5 1.4 2.3 3.6 2.3 9c0 4.4 4.5 8.5 8.8 11.4.6.4 1.2.4 1.8 0 4.3-2.9 8.8-7 8.8-11.4C21.7 3.6 15.5 1.4 12 6Z" />
    </template>

    <template v-else-if="name === 'search'">
      <circle cx="10.6" cy="10.6" r="8.1" />
      <path d="m16.7 16.7 5 5" />
    </template>

    <template v-else-if="name === 'wifi'">
      <path d="M5 12.55a11 11 0 0 1 14.08 0" />
      <path d="M1.42 9a16 16 0 0 1 21.16 0" />
      <path d="M8.53 16.11a6 6 0 0 1 6.95 0" />
      <line x1="12" y1="20" x2="12.01" y2="20" />
    </template>

    <template v-else-if="name === 'code'">
      <polyline points="16 18 22 12 16 6" />
      <polyline points="8 6 2 12 8 18" />
    </template>

    <template v-else-if="name === 'camera'">
      <path d="M23 19a2 2 0 0 1-2 2H3a2 2 0 0 1-2-2V8a2 2 0 0 1 2-2h4l2-3h6l2 3h4a2 2 0 0 1 2 2z" />
      <circle cx="12" cy="13" r="4" />
    </template>

    <template v-else-if="name === 'ban'">
      <circle cx="12" cy="12" r="9" />
      <line x1="5.7" y1="5.7" x2="18.3" y2="18.3" />
    </template>

    <template v-else-if="name === 'message'">
      <path
        d="M12 2.5C5.9 2.5 1.6 6.5 1.6 11.4c0 3.1 1.7 5.6 4.4 7.2l-.8 2.6q-.3 1.1.9.8l5-1.8h1c6 0 10.3-3.8 10.3-8.8S18.1 2.5 12 2.5ZM6.2 11.5a1.3 1.3 0 1 0 2.6 0 1.3 1.3 0 1 0-2.6 0m4.5 0a1.3 1.3 0 1 0 2.6 0 1.3 1.3 0 1 0-2.6 0m4.5 0a1.3 1.3 0 1 0 2.6 0 1.3 1.3 0 1 0-2.6 0"
        fill="currentColor" fill-rule="evenodd" stroke="none"
      />
    </template>

    <template v-else-if="name === 'history'">
      <path d="M3.3 9a9 9 0 1 1-.1 5.6M3 4.4V9h4.6M12 7.1v5.2l3.4 2.1" />
    </template>

    <template v-else-if="name === 'maximize'">
      <path d="M3 9V5q0-2 2-2h4m6 0h4q2 0 2 2v4m0 6v4q0 2-2 2h-4m-6 0H5q-2 0-2-2v-4" />
    </template>

    <template v-else-if="name === 'repeat'">
      <polyline points="17 1 21 5 17 9" />
      <path d="M3 11V9a4 4 0 0 1 4-4h14" />
      <polyline points="7 23 3 19 7 15" />
      <path d="M21 13v2a4 4 0 0 1-4 4H3" />
    </template>

    <template v-else-if="name === 'volume'">
      <polygon points="11 5 6 9 2 9 2 15 6 15 11 19 11 5" />
      <path d="M15.54 8.46a5 5 0 0 1 0 7.07" />
      <path d="M19.07 4.93a10 10 0 0 1 0 14.14" />
    </template>

    <template v-else-if="name === 'volume-mute'">
      <polygon points="11 5 6 9 2 9 2 15 6 15 11 19 11 5" />
      <line x1="23" y1="9" x2="17" y2="15" />
      <line x1="17" y1="9" x2="23" y2="15" />
    </template>

    <template v-else-if="name === 'plus'">
      <line x1="12" y1="5" x2="12" y2="19" />
      <line x1="5" y1="12" x2="19" y2="12" />
    </template>

    <template v-else-if="name === 'external'">
      <path d="M18 13v6a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2V8a2 2 0 0 1 2-2h6" />
      <polyline points="15 3 21 3 21 9" />
      <line x1="10" y1="14" x2="21" y2="3" />
    </template>

    <template v-else-if="name === 'globe'">
      <circle cx="12" cy="12" r="10" />
      <line x1="2" y1="12" x2="22" y2="12" />
      <path d="M12 2a15.3 15.3 0 0 1 4 10 15.3 15.3 0 0 1-4 10 15.3 15.3 0 0 1-4-10 15.3 15.3 0 0 1 4-10z" />
    </template>

    <template v-else-if="name === 'key'">
      <path d="M21 2l-2 2m-7.61 7.61a5.5 5.5 0 1 1-7.778 7.778 5.5 5.5 0 0 1 7.777-7.777zm0 0L15.5 7.5m0 0l3 3L22 7l-3-3m-3.5 3.5L19 4" />
    </template>

    <template v-else-if="name === 'clock'">
      <circle cx="12" cy="12" r="9" />
      <polyline points="12 7 12 12 15.5 14" />
    </template>

    <template v-else-if="name === 'drive'">
      <path d="M22 12H2" />
      <path d="M5.45 5.11L2 12v6a2 2 0 0 0 2 2h16a2 2 0 0 0 2-2v-6l-3.45-6.89A2 2 0 0 0 16.76 4H7.24a2 2 0 0 0-1.79 1.11z" />
      <line x1="6" y1="16" x2="6.01" y2="16" />
      <line x1="10" y1="16" x2="10.01" y2="16" />
    </template>

    <template v-else-if="name === 'bolt'">
      <polygon points="13 2 3 14 12 14 11 22 21 10 12 10 13 2" />
    </template>

    <template v-else-if="name === 'crown'">
      <path d="M2 18L4 7l5 4 3-6 3 6 5-4 2 11z" />
      <line x1="4" y1="21" x2="20" y2="21" />
    </template>

    <template v-else-if="name === 'trophy'">
      <path d="M6 9H4.5a2.5 2.5 0 0 1 0-5H6" />
      <path d="M18 9h1.5a2.5 2.5 0 0 0 0-5H18" />
      <path d="M4 22h16" />
      <path d="M10 14.66V17c0 .55-.47.98-.97 1.21C7.85 18.75 7 20.24 7 22" />
      <path d="M14 14.66V17c0 .55.47.98.97 1.21C16.15 18.75 17 20.24 17 22" />
      <path d="M18 2H6v7a6 6 0 0 0 12 0V2z" />
    </template>

    <template v-else-if="name === 'film'">
      <rect x="2" y="2" width="20" height="20" rx="2.5" />
      <line x1="7" y1="2" x2="7" y2="22" />
      <line x1="17" y1="2" x2="17" y2="22" />
      <line x1="2" y1="12" x2="22" y2="12" />
      <line x1="2" y1="7" x2="7" y2="7" />
      <line x1="2" y1="17" x2="7" y2="17" />
      <line x1="17" y1="17" x2="22" y2="17" />
      <line x1="17" y1="7" x2="22" y2="7" />
    </template>

    <template v-else-if="name === 'terminal'">
      <polyline points="4 17 10 11 4 5" />
      <line x1="12" y1="19" x2="20" y2="19" />
    </template>

    <template v-else-if="name === 'upload'">
      <path d="M21 15v4a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2v-4" />
      <polyline points="17 8 12 3 7 8" />
      <line x1="12" y1="3" x2="12" y2="15" />
    </template>

    <template v-else-if="name === 'x'">
      <line x1="18" y1="6" x2="6" y2="18" />
      <line x1="6" y1="6" x2="18" y2="18" />
    </template>

    <template v-else-if="name === 'check-circle'">
      <circle cx="12" cy="12" r="9" />
      <polyline points="9 12 11 14 15 10" />
    </template>

    <template v-else-if="name === 'alert-circle'">
      <circle cx="12" cy="12" r="9" />
      <line x1="12" y1="8" x2="12" y2="12" />
      <line x1="12" y1="16" x2="12.01" y2="16" />
    </template>

    <template v-else-if="name === 'loader'">
      <path d="M21 12a9 9 0 1 1-6.219-8.56" />
    </template>

    <template v-else-if="name === 'layers'">
      <polygon points="12 2 2 7 12 12 22 7 12 2" />
      <polyline points="2 17 12 22 22 17" />
      <polyline points="2 12 12 17 22 12" />
    </template>

    <template v-else-if="name === 'hash'">
      <line x1="4" y1="9" x2="20" y2="9" />
      <line x1="4" y1="15" x2="20" y2="15" />
      <line x1="10" y1="3" x2="8" y2="21" />
      <line x1="16" y1="3" x2="14" y2="21" />
    </template>

    <template v-else-if="name === 'calendar'">
      <rect x="3" y="4" width="18" height="18" rx="2" />
      <line x1="16" y1="2" x2="16" y2="6" />
      <line x1="8" y1="2" x2="8" y2="6" />
      <line x1="3" y1="10" x2="21" y2="10" />
    </template>

    <template v-else-if="name === 'sparkle'">
      <path d="M12 3l1.9 5.8L20 10.7l-5.8 1.9L12 18.5l-2.2-5.9L4 10.7l5.8-1.9z" />
    </template>

    <template v-else-if="name === 'phone'">
      <rect x="6" y="2" width="12" height="20" rx="3.2" :fill="filled ? 'currentColor' : 'none'" />
      <path d="M10.6 18.4h2.8" :stroke="filled ? 'var(--dy-bg)' : 'currentColor'" />
    </template>

    <template v-else-if="name === 'send-phone'">
      <path d="M17 10.4V5.2Q17 2 13.8 2H7.2Q4 2 4 5.2v13.6Q4 22 7.2 22h6.6q3.2 0 3.2-3.2v-1.4M9.2 18.4h2.6" />
      <path d="M9.5 13.9H21m-3.1-3.3 3.3 3.3-3.3 3.3" />
    </template>

    <template v-else-if="name === 'pause'">
      <rect x="5.5" y="4" width="4.6" height="16" rx="1.4" fill="currentColor" stroke="none" />
      <rect x="13.9" y="4" width="4.6" height="16" rx="1.4" fill="currentColor" stroke="none" />
    </template>

    <template v-else-if="name === 'lock'">
      <rect x="4" y="10.5" width="16" height="11" rx="3" />
      <path d="M7.8 10.5V7.2a4.2 4.2 0 0 1 8.4 0v3.3M12 15v2.4" />
    </template>

    <template v-else-if="name === 'pip'">
      <path d="M21 10.5V7q0-3-3-3H6Q3 4 3 7v9q0 3 3 3h4" />
      <rect x="12.5" y="13" width="9" height="7" rx="1.8" fill="currentColor" stroke="none" />
    </template>

    <template v-else-if="name === 'minimize'">
      <path d="M9 3v4q0 2-2 2H3m18 0h-4q-2 0-2-2V3m0 18v-4q0-2 2-2h4M3 15h4q2 0 2 2v4" />
    </template>

    <template v-else-if="name === 'qr'">
      <rect x="3" y="3" width="7" height="7" rx="1.6" />
      <rect x="14" y="3" width="7" height="7" rx="1.6" />
      <rect x="3" y="14" width="7" height="7" rx="1.6" />
      <path d="M14 14h3v3m4-3v.01M14 21v-.01M17.5 21H21v-3.5" />
    </template>

    <template v-else-if="name === 'logout'">
      <path d="M14 4H7Q4 4 4 7v10q0 3 3 3h7M10 12h11m-3.5-3.5L21 12l-3.5 3.5" />
    </template>

    <template v-else-if="name === 'skip-next'">
      <path d="M4.5 5.6c0-1.6 1.5-2.3 2.8-1.4l8.9 6.2c1.1.8 1.1 2.4 0 3.2l-8.9 6.2c-1.3.9-2.8.2-2.8-1.4Z" fill="currentColor" stroke="none" />
      <path d="M20 4.5v15" stroke-width="2.4" />
    </template>
  </svg>
</template>

<style scoped>
.app-icon {
  display: inline-block;
  flex-shrink: 0;
  vertical-align: middle;
}
</style>
