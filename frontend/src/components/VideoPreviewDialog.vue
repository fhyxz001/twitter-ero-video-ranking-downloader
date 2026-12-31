<script setup lang="ts">
import { computed, onBeforeUnmount, ref, watch } from 'vue'
import { ElMessage } from 'element-plus'
import type { AuthorRelation } from '@/api'
import { fmtCount, fmtDuration, fmtRelativeTime, safeHttpUrl } from '@/utils/format'
import AppIcon from '@/components/AppIcon.vue'
import ModernVideoPlayer from '@/components/ModernVideoPlayer.vue'

const PREF_MUTE = 'dy_player_muted'
const PREF_RATE = 'dy_player_rate'
const PREF_LOOP = 'dy_player_loop'
const SPEEDS = [1, 1.25, 1.5, 2]

const props = defineProps<{
  modelValue: boolean
  title: string
  meta?: string
  videoUrl: string
  posterUrl?: string
  positionLabel?: string
  hasPrev?: boolean
  hasNext?: boolean
  pv?: number | null
  favoriteCount?: number | null
  commentCount?: number | null
  duration?: number | null
  postedAt?: string | null
  tweetUrl?: string | null
  tweetAccount?: string | null
  authorUrl?: string | null
  authorRelation?: AuthorRelation
  urlCd?: string | null
  sourceClipId?: string | null
  resolvingSource?: boolean
  showDownload?: boolean
  downloaded?: boolean
  downloading?: boolean
  showCaptureCover?: boolean
  capturingCover?: boolean
  showIgnore?: boolean
  showAuthorActions?: boolean
}>()

const emit = defineEmits<{
  (e: 'update:modelValue', v: boolean): void
  (e: 'prev'): void
  (e: 'next'): void
  (e: 'download'): void
  (e: 'resolve-source'): void
  (e: 'capture-cover', file: File): void
  (e: 'set-author', relation: 'follow' | 'block' | 'none'): void
  (e: 'ignore'): void
}>()

const playerRef = ref<InstanceType<typeof ModernVideoPlayer> | null>(null)
const videoError = ref('')
const isMuted = ref(localStorage.getItem(PREF_MUTE) === '1')
const isLoop = ref(localStorage.getItem(PREF_LOOP) !== '0')
const playbackRate = ref(Number(localStorage.getItem(PREF_RATE)) || 1)

const safeTweetUrl = computed(() => safeHttpUrl(props.tweetUrl))
const safeAuthorUrl = computed(() => safeHttpUrl(props.authorUrl))
const durationLabel = computed(() => fmtDuration(props.duration))
const relativeTimeLabel = computed(() => fmtRelativeTime(props.postedAt))

function toggleMute() {
  isMuted.value = !isMuted.value
  localStorage.setItem(PREF_MUTE, isMuted.value ? '1' : '0')
}

function toggleLoop() {
  isLoop.value = !isLoop.value
  localStorage.setItem(PREF_LOOP, isLoop.value ? '1' : '0')
}

function cycleSpeed() {
  const idx = SPEEDS.indexOf(playbackRate.value)
  playbackRate.value = SPEEDS[(idx + 1) % SPEEDS.length]
  localStorage.setItem(PREF_RATE, String(playbackRate.value))
}

function onVolumeChange(muted: boolean) {
  isMuted.value = muted
  localStorage.setItem(PREF_MUTE, muted ? '1' : '0')
}

function onRateChange(rate: number) {
  playbackRate.value = rate
  localStorage.setItem(PREF_RATE, String(rate))
}

function captureCurrentFrame() {
  const el = playerRef.value?.getVideoEl()
  if (!el || !el.videoWidth || !el.videoHeight) {
    ElMessage.warning('视频画面尚未加载，请稍后重试')
    return
  }
  try {
    const canvas = document.createElement('canvas')
    canvas.width = el.videoWidth
    canvas.height = el.videoHeight
    const ctx = canvas.getContext('2d')
    if (!ctx) {
      ElMessage.error('无法初始化画布')
      return
    }
    ctx.drawImage(el, 0, 0, canvas.width, canvas.height)
    canvas.toBlob(
      (blob) => {
        if (!blob) {
          ElMessage.error('截帧失败（可能是跨域视频限制）')
          return
        }
        const file = new File([blob], `cover-${Date.now()}.jpg`, { type: 'image/jpeg' })
        emit('capture-cover', file)
      },
      'image/jpeg',
      0.9
    )
  } catch {
    ElMessage.error('截帧失败：浏览器禁止读取跨域视频帧')
  }
}

function handleKeydown(event: KeyboardEvent) {
  if (!props.modelValue) return
  const tag = (event.target as HTMLElement | null)?.tagName
  if (tag === 'INPUT' || tag === 'TEXTAREA' || tag === 'SELECT') return

  if ((event.key === 'ArrowUp' || event.key === 'ArrowLeft') && props.hasPrev) {
    event.preventDefault()
    emit('prev')
  } else if ((event.key === 'ArrowDown' || event.key === 'ArrowRight') && props.hasNext) {
    event.preventDefault()
    emit('next')
  } else if (event.key.toLowerCase() === 'm') {
    toggleMute()
  }
}

function onPlayerError(message: string) {
  videoError.value = message || (props.videoUrl ? '视频加载失败，请检查网络/代理或点击“原帖”查看' : '未获取到视频播放地址')
}

watch(
  () => props.modelValue,
  (open) => {
    if (open) {
      videoError.value = props.videoUrl ? '' : '未获取到视频播放地址'
      window.addEventListener('keydown', handleKeydown)
    } else {
      window.removeEventListener('keydown', handleKeydown)
      videoError.value = ''
      playerRef.value?.pause()
    }
  }
)

watch(
  () => props.videoUrl,
  (url) => {
    if (props.modelValue) {
      videoError.value = url ? '' : '未获取到视频播放地址'
    }
  }
)

onBeforeUnmount(() => {
  window.removeEventListener('keydown', handleKeydown)
})

function close() {
  emit('update:modelValue', false)
}
</script>

<template>
  <el-dialog
    :model-value="modelValue"
    :title="title"
    width="min(980px, 95vw)"
    align-center
    @update:model-value="(v: boolean) => emit('update:modelValue', v)"
    @close="close"
  >
    <div v-if="meta || durationLabel || relativeTimeLabel || positionLabel" class="preview-subbar">
      <div class="preview-meta-group">
        <span v-if="meta" class="preview-meta">{{ meta }}</span>
        <span v-if="durationLabel" class="preview-chip text-monospace">{{ durationLabel }}</span>
        <span v-if="relativeTimeLabel" class="preview-meta">{{ relativeTimeLabel }}</span>
      </div>
      <span v-if="positionLabel" class="preview-pos text-monospace">{{ positionLabel }}</span>
    </div>

    <div class="video-stage">
      <ModernVideoPlayer
        v-if="modelValue && videoUrl"
        ref="playerRef"
        :src="videoUrl"
        :poster="posterUrl"
        :muted="isMuted"
        :loop="isLoop"
        :playback-rate="playbackRate"
        :autoplay="true"
        preload="metadata"
        @volume-change="onVolumeChange"
        @rate-change="onRateChange"
        @canplay="videoError = ''"
        @error="onPlayerError"
      />
      <div v-if="videoError" class="video-error">
        <AppIcon name="alert-circle" :size="20" />
        <span>{{ videoError }}</span>
      </div>
    </div>

    <div class="preview-toolbar">
      <div class="preview-stats">
        <span v-if="favoriteCount != null" class="pstat">
          <AppIcon name="heart" :size="17" />
          <span>{{ fmtCount(favoriteCount) }}</span>
        </span>
        <span v-if="pv != null" class="pstat">
          <AppIcon name="play-fill" :size="16" />
          <span>{{ fmtCount(pv) }}</span>
        </span>
        <span v-if="commentCount != null && commentCount > 0" class="pstat">
          <AppIcon name="message" :size="16" />
          <span>{{ fmtCount(commentCount) }}</span>
        </span>
        <div class="player-prefs">
          <button type="button" class="pref-btn" :class="{ 'is-active': !isMuted }" :title="isMuted ? '取消静音 (M)' : '静音 (M)'" @click="toggleMute">
            <AppIcon :name="isMuted ? 'volume-mute' : 'volume'" :size="13" />
          </button>
          <button type="button" class="pref-btn text-monospace" :class="{ 'is-active': playbackRate > 1 }" title="切换倍速" @click="cycleSpeed">
            {{ playbackRate }}x
          </button>
          <button type="button" class="pref-btn" :class="{ 'is-active': isLoop }" :title="isLoop ? '循环播放已开启' : '循环播放已关闭'" @click="toggleLoop">
            <AppIcon name="repeat" :size="13" />
          </button>
        </div>
        <span v-if="hasPrev || hasNext" class="pstat-hint">↑ / ↓ 切换</span>
      </div>

      <div class="preview-actions">
        <el-button v-if="hasPrev !== undefined || hasNext !== undefined" size="small" :disabled="!hasPrev" @click="emit('prev')">
          <AppIcon name="chevron-up" :size="14" />
          上一条
        </el-button>
        <el-button v-if="hasPrev !== undefined || hasNext !== undefined" size="small" :disabled="!hasNext" @click="emit('next')">
          <AppIcon name="chevron-down" :size="14" />
          下一条
        </el-button>

        <template v-if="showAuthorActions && tweetAccount">
          <el-button
            size="small"
            :type="authorRelation === 'follow' ? 'primary' : 'default'"
            @click="emit('set-author', authorRelation === 'follow' ? 'none' : 'follow')"
          >
            <AppIcon :name="authorRelation === 'follow' ? 'user-check' : 'user-plus'" :size="13" />
            {{ authorRelation === 'follow' ? '已关注' : '关注' }}
          </el-button>
          <el-button
            size="small"
            :type="authorRelation === 'block' ? 'danger' : 'default'"
            :title="authorRelation === 'block' ? '取消屏蔽该作者' : '屏蔽该作者'"
            @click="emit('set-author', authorRelation === 'block' ? 'none' : 'block')"
          >
            <AppIcon name="ban" :size="13" />
          </el-button>
        </template>

        <el-button v-if="showIgnore" size="small" title="不感兴趣（忽略并隐藏）" @click="emit('ignore')">
          <AppIcon name="x" :size="13" />
          忽略
        </el-button>

        <el-button v-if="showCaptureCover" size="small" :loading="capturingCover" @click="captureCurrentFrame">
          <AppIcon v-if="!capturingCover" name="camera" :size="13" />
          截帧作封面
        </el-button>

        <a v-if="safeAuthorUrl" :href="safeAuthorUrl" target="_blank" rel="noopener noreferrer" class="preview-ext-link" title="打开 X 作者主页">
          <span>@{{ tweetAccount || '作者' }}</span>
        </a>
        <a v-if="safeTweetUrl" :href="safeTweetUrl" target="_blank" rel="noopener noreferrer" class="preview-ext-link" title="打开 X 原帖">
          <AppIcon name="share" :size="15" />
          <span>原帖</span>
        </a>
        <el-button v-else-if="urlCd || sourceClipId" size="small" :loading="resolvingSource" @click="emit('resolve-source')">
          获取原帖
        </el-button>

        <el-button
          v-if="showDownload"
          size="small"
          :type="downloaded ? 'default' : 'primary'"
          :disabled="downloaded || downloading"
          :loading="downloading"
          @click="emit('download')"
        >
          <AppIcon v-if="downloaded && !downloading" name="check" :size="13" />
          <AppIcon v-else-if="!downloading" name="download" :size="13" />
          {{ downloaded ? '已下载' : '下载' }}
        </el-button>
      </div>
    </div>
  </el-dialog>
</template>

<style scoped>
.preview-subbar {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 12px;
  margin-bottom: 10px;
}
.preview-meta-group {
  display: flex;
  align-items: center;
  gap: 8px;
  flex-wrap: wrap;
}
.preview-meta {
  overflow-wrap: anywhere;
  font-size: 13px;
  color: var(--dy-text-2);
}
.preview-chip {
  font-size: 11px;
  padding: 1px 6px;
  border-radius: 4px;
  background: rgba(255, 255, 255, 0.08);
  color: rgba(255, 255, 255, 0.85);
}
.preview-pos {
  flex-shrink: 0;
  font-size: 12px;
  color: var(--dy-text-3);
}

.video-stage {
  position: relative;
  border-radius: 8px;
  overflow: hidden;
  background: #000;
  width: 100%;
  height: min(60vh, 540px);
  min-height: 260px;
}
.video-error {
  position: absolute;
  inset: 0;
  z-index: 20;
  display: flex;
  flex-direction: column;
  align-items: center;
  justify-content: center;
  gap: 8px;
  padding: 20px;
  background: rgba(12, 14, 22, 0.9);
  color: var(--dy-text-2);
  font-size: 13px;
  text-align: center;
}

.preview-toolbar {
  margin-top: 12px;
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 10px;
  flex-wrap: wrap;
}
.preview-stats {
  display: flex;
  align-items: center;
  gap: 12px;
  flex-wrap: wrap;
}
.pstat {
  display: inline-flex;
  align-items: center;
  gap: 4px;
  font-size: 12.5px;
  color: var(--dy-text-2);
}
.pstat-hint {
  font-size: 12px;
  color: var(--dy-text-3);
}

.player-prefs {
  display: inline-flex;
  align-items: center;
  gap: 4px;
}
.pref-btn {
  height: 28px;
  min-width: 32px;
  padding: 0 7px;
  border: none;
  border-radius: 5px;
  background: var(--dy-fill);
  color: var(--dy-text-2);
  font-family: inherit;
  font-size: 12px;
  display: inline-flex;
  align-items: center;
  justify-content: center;
  cursor: pointer;
}
.pref-btn:hover {
  background: rgba(255, 255, 255, 0.14);
  color: #fff;
}
.pref-btn.is-active {
  color: #fff;
  background: rgba(255, 255, 255, 0.16);
}

.preview-actions {
  display: flex;
  align-items: center;
  gap: 6px;
  flex-wrap: wrap;
}
.preview-actions :deep(.el-button + .el-button) {
  margin-left: 0;
}

.preview-ext-link {
  display: inline-flex;
  align-items: center;
  gap: 4px;
  height: 28px;
  padding: 0 9px;
  border-radius: 6px;
  background: rgba(255, 255, 255, 0.08);
  color: rgba(255, 255, 255, 0.88);
  font-size: 12px;
  text-decoration: none;
}
.preview-ext-link:hover {
  background: rgba(255, 255, 255, 0.14);
  color: #fff;
}

@media (max-width: 640px) {
  .video-stage {
    height: min(56vh, 420px);
    height: min(56dvh, 420px, 100dvh - 336px);
    min-height: 220px;
  }
  .preview-stats { gap: 8px; }
  .preview-actions { gap: 8px; }
  .preview-actions :deep(.el-button), .preview-ext-link { height: 32px; }
  .pstat-hint {
    display: none;
  }
}
</style>
