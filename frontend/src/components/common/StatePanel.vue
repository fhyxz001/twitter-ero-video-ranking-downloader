<script setup lang="ts">
import AppIcon, { type IconName } from '@/components/AppIcon.vue'

/** 空状态与加载失败共用的占位；操作按钮放默认插槽 */
defineProps<{ icon: IconName; title: string; text?: string; error?: boolean }>()
</script>

<template>
  <div class="state-panel" :class="{ 'is-error': error }" :role="error ? 'alert' : undefined">
    <span class="state-icon"><AppIcon :name="icon" :size="34" /></span>
    <strong>{{ title }}</strong>
    <p v-if="text">{{ text }}</p>
    <div v-if="$slots.default" class="state-actions"><slot /></div>
  </div>
</template>

<style scoped>
.state-panel {
  display: flex;
  flex-direction: column;
  align-items: center;
  gap: 8px;
  padding: 72px 24px;
  text-align: center;
  animation: dy-rise .42s var(--dy-ease) both;
}
.state-icon {
  display: grid;
  place-items: center;
  width: 76px;
  height: 76px;
  margin-bottom: 8px;
  border-radius: 50%;
  background: var(--dy-surface);
  color: var(--dy-text-3);
}
.is-error .state-icon { color: var(--dy-red-ink); background: var(--dy-red-soft); }
strong { font-size: 16px; font-weight: 600; color: var(--dy-text-1); }
p {
  margin: 0;
  max-width: 420px;
  font-size: 13px;
  line-height: 1.7;
  color: var(--dy-text-3);
  overflow-wrap: anywhere;
}
.state-actions { margin-top: 12px; display: flex; gap: 8px; }
.state-actions :deep(.el-button + .el-button) { margin-left: 0; }
</style>
