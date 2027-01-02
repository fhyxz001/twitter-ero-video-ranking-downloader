<script setup lang="ts">
import { onBeforeUnmount, ref, watch } from 'vue'
import { ElMessage } from 'element-plus'
import { posterApi, type PosterItem } from '@/api'
import AppIcon from '@/components/AppIcon.vue'

const props = defineProps<{
  modelValue: boolean
  item: PosterItem | null
}>()
const emit = defineEmits<{
  (e: 'update:modelValue', v: boolean): void
  (e: 'replaced', thumb: string): void
}>()

const file = ref<File | null>(null)
const previewUrl = ref<string>('')
const saving = ref(false)

function revokePreview() {
  if (previewUrl.value) {
    URL.revokeObjectURL(previewUrl.value)
    previewUrl.value = ''
  }
}

watch(
  () => props.modelValue,
  (open) => {
    if (!open) {
      file.value = null
      saving.value = false
      revokePreview()
    }
  }
)

onBeforeUnmount(revokePreview)

const MAX_SIZE = 20 * 1024 * 1024

function onFileChange(uploadFile: { raw?: File }) {
  if (!uploadFile.raw) return
  // 拖入的文件不受 accept 限制，需要自己检查
  if (!/^image\/(jpeg|png|webp)$/.test(uploadFile.raw.type) || uploadFile.raw.size > MAX_SIZE) {
    ElMessage.warning('请选择 20 MB 以内的 JPG、PNG 或 WebP 图片')
    return
  }
  revokePreview()
  file.value = uploadFile.raw
  previewUrl.value = URL.createObjectURL(uploadFile.raw)
}

async function submit() {
  if (saving.value) return
  if (!props.item || !file.value) {
    ElMessage.warning('请选择图片文件')
    return
  }
  saving.value = true
  try {
    const r = await posterApi.replaceCover(props.item.folder, props.item.stem, file.value)
    if (r.ok && r.thumb) {
      ElMessage.success('封面已替换')
      emit('replaced', r.thumb)
      emit('update:modelValue', false)
    } else {
      ElMessage.error(r.error || '替换失败')
    }
  } catch {
    // 提示已由拦截器给出
  } finally {
    saving.value = false
  }
}

function close() {
  emit('update:modelValue', false)
}
</script>

<template>
  <el-dialog
    :model-value="modelValue"
    title="替换封面"
    width="min(460px, 94vw)"
    align-center
    @update:model-value="(v: boolean) => emit('update:modelValue', v)"
  >
    <div v-if="item" class="cover-target">
      {{ item.folder || '根目录' }} · {{ item.video }}
    </div>

    <div v-if="item && (item.thumbnail_url || previewUrl)" class="compare-grid">
      <div class="compare-box">
        <div class="compare-label">当前封面</div>
        <div class="compare-frame">
          <img v-if="item.thumbnail_url" :src="item.thumbnail_url" alt="当前封面" />
          <div v-else class="compare-empty">无封面</div>
        </div>
      </div>
      <div class="compare-box">
        <div class="compare-label">新封面预览</div>
        <div class="compare-frame">
          <img v-if="previewUrl" :src="previewUrl" alt="新封面预览" />
          <div v-else class="compare-empty">待选择</div>
        </div>
      </div>
    </div>

    <el-upload
      drag
      :auto-upload="false"
      :show-file-list="false"
      accept="image/jpeg,image/png,image/webp"
      :on-change="onFileChange"
      class="cover-uploader"
    >
      <div class="upload-inner">
        <AppIcon name="upload" :size="22" class="upload-icon" />
        <div class="upload-text">拖拽图片到此处，或 <span>点击选择</span></div>
        <div class="upload-hint">JPG、PNG 或 WebP，20 MB 以内</div>
      </div>
    </el-upload>

    <template #footer>
      <div class="dialog-footer">
        <el-button @click="close">取消</el-button>
        <el-button type="primary" :loading="saving" :disabled="!file" @click="submit">
          确认替换
        </el-button>
      </div>
    </template>
  </el-dialog>
</template>

<style scoped>
.cover-target {
  font-size: 12px;
  color: var(--dy-text-2);
  margin-bottom: 12px;
  white-space: nowrap;
  overflow: hidden;
  text-overflow: ellipsis;
}

.compare-grid {
  display: grid;
  grid-template-columns: 1fr 1fr;
  gap: 10px;
  margin-bottom: 14px;
}
.compare-label {
  font-size: 12px;
  color: var(--dy-text-2);
  margin-bottom: 6px;
}
.compare-frame {
  aspect-ratio: 3 / 4;
  max-height: 260px;
  margin: 0 auto;
  border-radius: 12px;
  overflow: hidden;
  background: rgba(255, 255, 255, 0.04);
  border: 1px solid rgba(255, 255, 255, 0.06);
}
.compare-frame img {
  width: 100%;
  height: 100%;
  object-fit: cover;
  display: block;
}
.compare-empty {
  width: 100%;
  height: 100%;
  display: flex;
  align-items: center;
  justify-content: center;
  font-size: 12px;
  color: var(--dy-text-3);
}

.cover-uploader :deep(.el-upload-dragger) {
  padding: 20px 16px;
}
.upload-inner {
  display: flex;
  flex-direction: column;
  align-items: center;
  gap: 6px;
}
.upload-icon {
  color: var(--dy-text-2);
}
.upload-text {
  font-size: 13px;
  color: var(--dy-text-2);
}
.upload-text span {
  color: var(--dy-red);
}
.upload-hint {
  font-size: 11px;
  color: var(--dy-text-3);
}

</style>
